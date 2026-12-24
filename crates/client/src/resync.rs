//! Per-handler resync scheduling of a shared informer.
//!
//! Port of the resync bookkeeping in
//! `staging/src/k8s.io/client-go/tools/cache/shared_informer.go`:
//! `determineResyncPeriod` (:635-649), `minimumResyncPeriod` (:650),
//! `AddEventHandlerWithOptions` (:656-690, how a handler's period is clamped
//! and how the informer's `resyncCheckPeriod` moves), `processorListener`
//! `shouldResync` / `determineNextResync` / `setResyncPeriod` (:1090-1115) and
//! `sharedProcessor.shouldResync` / `resyncCheckPeriodChanged` (:911-940).
//!
//! Time is an explicit argument (upstream injects a fake clock), so the
//! schedule is deterministic to test.
//! [`crate::reflector::Reflector::subscribe_with_resync`] drives it.

use std::time::{Duration, Instant};

/// `minimumResyncPeriod`.
pub const MINIMUM_RESYNC_PERIOD: Duration = Duration::from_secs(1);

/// `determineResyncPeriod(desired, check)`: 0 stays 0; a non-zero period is
/// ignored (0) when the informer cannot resync, and raised to the check period
/// when shorter.
pub fn determine_resync_period(desired: Duration, check: Duration) -> Duration {
    if desired.is_zero() {
        return desired;
    }
    if check.is_zero() {
        return Duration::ZERO;
    }
    if desired < check {
        return check;
    }
    desired
}

/// One handler's schedule (`processorListener`'s resync fields).
#[derive(Debug, Clone)]
pub struct ResyncListener {
    requested: Duration,
    period: Duration,
    next_resync: Instant,
}

impl ResyncListener {
    /// `newProcessListener`: `period` is the effective period and the first
    /// resync is due `period` after `now`.
    pub fn new(requested: Duration, period: Duration, now: Instant) -> Self {
        Self {
            requested,
            period,
            next_resync: now + period,
        }
    }

    pub fn requested_period(&self) -> Duration {
        self.requested
    }

    /// The effective period (`resyncPeriod`).
    pub fn period(&self) -> Duration {
        self.period
    }

    /// `shouldResync`: never for a zero period, else once `now` reaches the
    /// next resync.
    pub fn should_resync(&self, now: Instant) -> bool {
        !self.period.is_zero() && now >= self.next_resync
    }

    /// `determineNextResync`.
    pub fn determine_next_resync(&mut self, now: Instant) {
        self.next_resync = now + self.period;
    }

    /// `setResyncPeriod`.
    pub fn set_resync_period(&mut self, period: Duration) {
        self.period = period;
    }
}

/// The informer's handler registry: its `resyncCheckPeriod` plus the listeners
/// (`sharedIndexInformer` + `sharedProcessor`).
#[derive(Debug)]
pub struct ResyncRegistry<ID> {
    resync_check_period: Duration,
    default_handler_period: Duration,
    started: bool,
    listeners: Vec<(ID, ResyncListener)>,
}

impl<ID: PartialEq + Clone> ResyncRegistry<ID> {
    /// `NewSharedIndexInformerWithOptions`: both the check period and the
    /// default handler period start as the informer's resync period.
    pub fn new(resync_period: Duration) -> Self {
        Self {
            resync_check_period: resync_period,
            default_handler_period: resync_period,
            started: false,
            listeners: Vec::new(),
        }
    }

    pub fn resync_check_period(&self) -> Duration {
        self.resync_check_period
    }

    /// The informer started running: later handlers can no longer lower the
    /// check period.
    pub fn mark_started(&mut self) {
        self.started = true;
    }

    /// `AddEventHandlerWithOptions`: `requested` of `None` uses the informer's
    /// default. Returns the handler's effective period.
    pub fn add_handler(&mut self, id: ID, requested: Option<Duration>, now: Instant) -> Duration {
        let mut resync = requested.unwrap_or(self.default_handler_period);
        if !resync.is_zero() {
            if resync < MINIMUM_RESYNC_PERIOD {
                resync = MINIMUM_RESYNC_PERIOD;
            }
            if resync < self.resync_check_period {
                if self.started {
                    // The check period cannot move once running.
                    resync = self.resync_check_period;
                } else {
                    // Lower the check period and re-derive every listener.
                    self.resync_check_period = resync;
                    self.resync_check_period_changed(resync);
                }
            }
        }
        let effective = determine_resync_period(resync, self.resync_check_period);
        self.listeners
            .push((id, ResyncListener::new(resync, effective, now)));
        effective
    }

    /// `resyncCheckPeriodChanged`.
    fn resync_check_period_changed(&mut self, check: Duration) {
        for (_, l) in &mut self.listeners {
            let p = determine_resync_period(l.requested, check);
            l.set_resync_period(p);
        }
    }

    /// `sharedProcessor.removeListener`: the check period stays.
    pub fn remove_handler(&mut self, id: &ID) {
        self.listeners.retain(|(i, _)| i != id);
    }

    pub fn listener(&self, id: &ID) -> Option<&ResyncListener> {
        self.listeners.iter().find(|(i, _)| i == id).map(|(_, l)| l)
    }

    /// `sharedProcessor.shouldResync`: the handlers due at `now`, each moved to
    /// its next resync. An empty result means no resync is needed.
    pub fn should_resync(&mut self, now: Instant) -> Vec<ID> {
        let mut due = Vec::new();
        for (id, l) in &mut self.listeners {
            if l.should_resync(now) {
                l.determine_next_resync(now);
                due.push(id.clone());
            }
        }
        due
    }
}

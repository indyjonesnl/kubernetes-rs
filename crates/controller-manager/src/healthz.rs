//! `/healthz` on the secure port: the leader-election watchdog.
//!
//! Upstream (release-1.35):
//! * `cmd/kube-controller-manager/app/controllermanager.go:204-213` — when
//!   leader election is enabled, the checks are `[electionChecker]`
//!   (`leaderelection.NewLeaderHealthzAdaptor(time.Second * 20)`).
//! * `staging/src/k8s.io/client-go/tools/leaderelection/healthzadaptor.go` —
//!   `HealthzAdaptor` (`Name`, `Check`, `SetLeaderElection`).
//! * `staging/src/k8s.io/client-go/tools/leaderelection/leaderelection.go:506-521`
//!   (`LeaderElector.Check`): fails when the lease is held but the observed
//!   record is older than `leaseDuration + maxTolerableExpiredLease`.
//!
//! Deliberate reduction: the per-controller `NamedPingChecker`/`NamedHealthChecker`
//! checks and the `CoordinatedLeaderElection` informer-sync check are not
//! ported — there is no Rust equivalent for them in this tree.

use kubernetes_rs_common::leaderelection::LeaderElector;
use kubernetes_rs_middleware::healthz::HealthChecker;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// `NewLeaderHealthzAdaptor(time.Second * 20)`
/// (`cmd/kube-controller-manager/app/controllermanager.go:209`).
pub const HEALTHZ_WATCHDOG_TIMEOUT: Duration = Duration::from_secs(20);

/// `leaderelection.HealthzAdaptor` (`staging/src/k8s.io/client-go/tools/leaderelection/healthzadaptor.go`).
///
/// The watchdog is created before the elector exists (the secure port is
/// served before the elector is started by the caller), so it tolerates a nil
/// elector — exactly like the Go adaptor, which returns healthy when `le` is
/// nil. Once [`LeaderElectionWatchdog::set_elector`] is called the check reads
/// the elector on every request.
pub struct LeaderElectionWatchdog {
    timeout: Duration,
    elector: Mutex<Option<Arc<LeaderElector>>>,
}

impl LeaderElectionWatchdog {
    /// `NewLeaderHealthzAdaptor(timeout)` (healthzadaptor.go:73-79).
    pub fn new(timeout: Duration) -> Self {
        Self {
            timeout,
            elector: Mutex::new(None),
        }
    }

    /// The `NewLeaderHealthzAdaptor(time.Second * 20)` default.
    pub fn with_default_timeout() -> Self {
        Self::new(HEALTHZ_WATCHDOG_TIMEOUT)
    }

    /// `SetLeaderElection` (healthzadaptor.go:62-67): tie the watchdog to the
    /// elector. Called once the elector exists; the check reads the elector at
    /// request time, so later calls overwrite the current one.
    pub fn set_elector(&self, elector: Arc<LeaderElector>) {
        *self.elector.lock().unwrap() = Some(elector);
    }

    fn elector(&self) -> Option<Arc<LeaderElector>> {
        self.elector.lock().unwrap().clone()
    }
}

impl HealthChecker for LeaderElectionWatchdog {
    /// `HealthzAdaptor.Name` — the health check name is `"leaderElection"`.
    fn name(&self) -> &str {
        "leaderElection"
    }

    /// `HealthzAdaptor.Check` → `LeaderElector.Check` (healthzadaptor.go:45-56,
    /// leaderelection.go:506-521): fails only when this client owns the lease
    /// and the observed record is older than `leaseDuration + timeout`.
    fn check(&self) -> Result<(), String> {
        let Some(elector) = self.elector() else {
            // The Go adaptor returns healthy when `le` is nil.
            return Ok(());
        };
        if !elector.is_leader() {
            // Currently not the leader: the lease is not renewed by us, so
            // there is nothing to fail against (hot standby).
            return Ok(());
        }
        let now = (elector.clock)();
        let lease = elector.config.lease_duration;
        let observed = elector.observed.lock().unwrap();
        let elapsed = now.signed_duration_since(observed.time);
        let allowed = chrono::TimeDelta::from_std(lease + self.timeout).unwrap_or_default();
        if elapsed > allowed {
            return Err(format!(
                "failed election to renew leadership on lease {}",
                elector.config.name
            ));
        }
        Ok(())
    }
}

impl Default for LeaderElectionWatchdog {
    fn default() -> Self {
        Self::with_default_timeout()
    }
}

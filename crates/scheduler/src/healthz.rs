//! Scheduler healthz wiring: `/healthz`, `/livez`, `/readyz`.
//!
//! Port of `cmd/kube-scheduler/app/server.go:183-204` and
//! `cmd/kube-scheduler/app/options/options.go:373-374` (release-1.35): the
//! `leaderElection` watchdog on `/healthz` + `/readyz` (enabled only with
//! leader election), the shutdown check and the `sched-handler-sync` check on
//! `/readyz`, and the ping handler that serves `/healthz` and `/livez` when no
//! checks are installed.
//!
//! Deviations, each tracked by the PR description:
//! * No coordinated leader-election informer-sync check
//!   (`NewInformerSyncHealthz(waitForSync)` behind `CoordinatedLeaderElection`).
//! * The `sched-handler-sync` check flips off a `handlers_synced` flag set by
//!   the caller rather than awaiting `sched.WaitForHandlersSync` — the
//!   scheduling loop has no equivalent sync primitive, so the flag is set
//!   immediately before the scheduler runs, approximating "all handlers ran".
//! * SLI metrics (`slis.SLIMetricsWithReset`) are not installed.

use kubernetes_rs_common::leaderelection::LeaderElector;
use kubernetes_rs_middleware::healthz::{self, HealthChecker};
use kubernetes_rs_middleware::lifecycle::LifecycleSignal;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// `NewLeaderHealthzAdaptor(time.Second * 20)`
/// (cmd/kube-scheduler/app/options/options.go:373).
pub const HEALTHZ_WATCHDOG_TIMEOUT: Duration = Duration::from_secs(20);

/// `HealthzAdaptor` (staging/src/k8s.io/client-go/tools/leaderelection/healthzadaptor.go:32-67):
/// the `/healthz` check that fails the endpoint when we hold the lease but
/// have not renewed it within the timeout.
///
/// The adaptor is created *before* the elector exists (upstream wires it in
/// `makeLeaderElectionConfig` and ties it to the elector with
/// `SetLeaderElection` in `RunOrDie`), so it is nil-safe: until
/// [`LeaderElectionWatchdog::set_elector`] is called it reports `Ok(())`.
pub struct LeaderElectionWatchdog {
    timeout: Duration,
    elector: Mutex<Option<Arc<LeaderElector>>>,
}

impl LeaderElectionWatchdog {
    pub fn new(timeout: Duration) -> Self {
        Self {
            timeout,
            elector: Mutex::new(None),
        }
    }

    /// `SetLeaderElection` (healthzadaptor.go:55-59).
    pub fn set_elector(&self, elector: Arc<LeaderElector>) {
        *self.elector.lock().unwrap() = Some(elector);
    }
}

impl HealthChecker for LeaderElectionWatchdog {
    fn name(&self) -> &str {
        "leaderElection"
    }

    fn check(&self) -> Result<(), String> {
        let elector = self.elector.lock().unwrap();
        match elector.as_ref() {
            Some(elector) => elector.check(self.timeout),
            None => Ok(()),
        }
    }
}

/// The checks for `/healthz` and `/readyz`, ready for the serve path. The
/// paths are reported to `/statusz` via [`healthz_paths`] instead.
pub struct HealthzMaterial {
    /// Checks for `/healthz` (empty → the ping handler is installed).
    pub checks: Vec<Arc<dyn HealthChecker>>,
    /// Checks for `/readyz` (never empty: always at least shutdown +
    /// sched-handler-sync).
    pub readyz_checks: Vec<Arc<dyn HealthChecker>>,
}

/// `build_healthz`: `checks` = watchdog if enabled; `readyzChecks` =
/// watchdog (if enabled) + shutdown + `sched-handler-sync`
/// (cmd/kube-scheduler/app/server.go:183-204).
pub fn build_healthz(
    watchdog: Option<Arc<LeaderElectionWatchdog>>,
    shutdown_signal: LifecycleSignal,
    handlers_synced: Arc<AtomicBool>,
) -> HealthzMaterial {
    let checks: Vec<Arc<dyn HealthChecker>> = watchdog
        .iter()
        .cloned()
        .map(|w| w as Arc<dyn HealthChecker>)
        .collect();

    let mut readyz_checks: Vec<Arc<dyn HealthChecker>> = watchdog
        .clone()
        .into_iter()
        .map(|w| w as Arc<dyn HealthChecker>)
        .collect();
    readyz_checks.push(Arc::new(healthz::shutdown_healthz(shutdown_signal)));
    readyz_checks.push(Arc::new(healthz::named_check(
        "sched-handler-sync",
        move || {
            if handlers_synced.load(Ordering::SeqCst) {
                Ok(())
            } else {
                Err("handlers are not fully synchronized".to_string())
            }
        },
    )));

    HealthzMaterial {
        checks,
        readyz_checks,
    }
}

/// Top-level paths the server serves for health, reported at `/statusz`
/// (aggregated by first segment by `statusz::aggregate_paths`, so listing the
/// roots is equivalent to upstream's `pathRecorderMux.ListedPaths()` for
/// these). `/metrics` is added by the caller.
pub fn healthz_paths() -> Vec<String> {
    vec![
        "/healthz".to_string(),
        "/livez".to_string(),
        "/readyz".to_string(),
    ]
}

//! Controllers shared between the kube-apiserver and the controller-manager.
//!
//! Upstream runs the aggregator's APIService availability controller and the
//! ClusterRole aggregation controller inside kube-apiserver (post-start hooks),
//! and the controller-manager hosts the rest. They live in this small crate so
//! the api-server does not have to depend on (and recompile with) the whole
//! controller-manager. `kubernetes-rs-controller-manager` re-exports these
//! modules at their original `controllers::*` paths.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

pub mod apiservice;
mod apiservice_metrics;
pub mod clusterrole_aggregation;
pub mod controller_selection;
pub mod known_controllers;
pub mod parallelizer;
pub mod worker_pool;

/// `MinResyncPeriod`, the floor of the informers' resync
/// (`staging/src/k8s.io/controller-manager/config/v1alpha1/defaults.go:31-33`:
/// 12h).
pub const INFORMER_RESYNC_PERIOD: std::time::Duration = std::time::Duration::from_secs(12 * 3600);

/// `--min-resync-period` and `--controller-start-interval`
/// (`staging/src/k8s.io/controller-manager/options/generic.go:60,64`), in
/// nanoseconds. One per process, as the controller manager has one
/// `ComponentConfig.Generic`.
static MIN_RESYNC_PERIOD: AtomicU64 = AtomicU64::new(INFORMER_RESYNC_PERIOD.as_nanos() as u64);
static CONTROLLER_START_INTERVAL: AtomicU64 = AtomicU64::new(0);

fn store(to: &AtomicU64, d: Duration) {
    to.store(
        u64::try_from(d.as_nanos()).unwrap_or(u64::MAX),
        Ordering::Relaxed,
    );
}

/// Set `MinResyncPeriod`, before the controllers start.
pub fn set_min_resync_period(d: Duration) {
    store(&MIN_RESYNC_PERIOD, d);
}

/// Set `ControllerStartInterval`, before the controllers start.
pub fn set_controller_start_interval(d: Duration) {
    store(&CONTROLLER_START_INTERVAL, d);
}

/// Port of `ResyncPeriod` (`cmd/kube-controller-manager/app/controllermanager.go:176-181`):
/// `MinResyncPeriod * (rand.Float64() + 1)`, so controllers do not resync in
/// lock-step. Drawn once per informer start, as upstream calls the returned
/// function once per informer.
pub fn resync_period() -> Duration {
    use rand::Rng;
    let min = Duration::from_nanos(MIN_RESYNC_PERIOD.load(Ordering::Relaxed));
    min.mul_f64(rand::rng().random::<f64>() + 1.0)
}

/// The shortest period a handler resyncs at (`minimumResyncPeriod`,
/// `staging/src/k8s.io/client-go/tools/cache/shared_informer.go:650`).
const MINIMUM_RESYNC_PERIOD: Duration = Duration::from_secs(1);

/// The resync timer of a controller that keeps its own watch. As a shared
/// informer's handler (`AddEventHandlerWithOptions`,
/// `shared_informer.go:665-670`): a zero period never resyncs, and a shorter
/// one than [`MINIMUM_RESYNC_PERIOD`] is raised to it.
pub struct ResyncTicker(Option<tokio::time::Interval>);

impl ResyncTicker {
    /// The first tick is one period from now.
    pub fn new(period: Duration) -> Self {
        Self((!period.is_zero()).then(|| {
            let period = period.max(MINIMUM_RESYNC_PERIOD);
            tokio::time::interval_at(tokio::time::Instant::now() + period, period)
        }))
    }

    /// Wait for the next resync. Cancel safe.
    pub async fn tick(&mut self) {
        match &mut self.0 {
            Some(interval) => {
                interval.tick().await;
            }
            None => std::future::pending().await,
        }
    }
}

/// How long a controller waits before it runs:
/// `wait.Jitter(ControllerStartInterval, controllerStartJitterMaxFactor)` with
/// a factor of 1.0 (`controllermanager.go:700`).
pub fn controller_start_delay() -> Duration {
    use rand::Rng;
    let interval = Duration::from_nanos(CONTROLLER_START_INTERVAL.load(Ordering::Relaxed));
    interval.mul_f64(rand::rng().random::<f64>() + 1.0)
}

/// Controllers that are constructed but not running yet. Upstream's
/// `BuildControllers` constructs every controller before `RunControllers`
/// starts any (`cmd/kube-controller-manager/app/controllermanager.go:255-269,
/// 564-705`), so nothing runs, and no start delay begins, before
/// [`BuiltControllers::run`]. Dropping the set, as on a constructor error, runs
/// nothing.
#[derive(Default)]
#[must_use]
pub struct BuiltControllers(Vec<Pin<Box<dyn Future<Output = ()> + Send>>>);

impl BuiltControllers {
    /// Add a controller that waits [`controller_start_delay`] once run.
    pub fn add(&mut self, controller: impl Future<Output = ()> + Send + 'static) {
        self.add_undelayed(async move {
            tokio::time::sleep(controller_start_delay()).await;
            controller.await
        });
    }

    /// Add a task that applies [`controller_start_delay`] itself (one that
    /// first waits for leadership).
    pub fn add_undelayed(&mut self, task: impl Future<Output = ()> + Send + 'static) {
        self.0.push(Box::pin(task));
    }

    /// Run every controller, one task each.
    pub fn run(self) -> Vec<tokio::task::JoinHandle<()>> {
        self.0.into_iter().map(tokio::spawn).collect()
    }
}

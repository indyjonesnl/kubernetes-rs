//! `--min-resync-period` and `--controller-start-interval`
//! (`cmd/kube-controller-manager/app/controllermanager.go:176-181,700`).
//! One test: both values are process globals.

use kubernetes_rs_controller_core::{
    controller_start_delay, resync_period, set_controller_start_interval, set_min_resync_period,
    BuiltControllers, ResyncTicker,
};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

#[tokio::test(start_paused = true)]
async fn resync_period_and_start_delay_follow_the_flags() {
    let hour = Duration::from_secs(3600);
    assert_eq!(controller_start_delay(), Duration::ZERO);

    set_min_resync_period(hour);
    let period = resync_period();
    assert!(period >= hour && period < 2 * hour, "{period:?}");
    // Zero is no resync.
    set_min_resync_period(Duration::ZERO);
    assert_eq!(resync_period(), Duration::ZERO);
    let mut off = ResyncTicker::new(resync_period());
    assert!(tokio::time::timeout(10_000 * hour, off.tick())
        .await
        .is_err());

    // `minimumResyncPeriod`: 1s.
    let started = tokio::time::Instant::now();
    ResyncTicker::new(Duration::from_millis(1)).tick().await;
    assert!(started.elapsed() >= Duration::from_secs(1));

    set_controller_start_interval(hour);
    let delay = controller_start_delay();
    assert!(delay >= hour && delay < 2 * hour, "{delay:?}");
    // Nothing runs, and no delay starts, while controllers are still being
    // built, however long that takes (`BuildControllers`, then
    // `RunControllers`).
    let ran = Arc::new(AtomicBool::new(false));
    let (at, mut ran_at) = tokio::sync::mpsc::channel(1);
    let mut built = BuiltControllers::default();
    built.add({
        let ran = ran.clone();
        async move {
            ran.store(true, Ordering::SeqCst);
            at.send(tokio::time::Instant::now()).await.unwrap();
        }
    });
    tokio::time::sleep(10 * hour).await;
    assert!(!ran.load(Ordering::SeqCst));
    let started = tokio::time::Instant::now();
    let handles = built.run();
    let waited = ran_at.recv().await.unwrap() - started;
    assert!(waited >= hour && waited <= 2 * hour, "{waited:?}");
    assert_eq!(handles.len(), 1);
}

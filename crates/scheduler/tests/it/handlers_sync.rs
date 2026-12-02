//! `sched-handler-sync` readiness: the flag behind `/readyz` flips only once
//! `Scheduler::start_informers` has returned, the port of
//! cmd/kube-scheduler/app/server.go:271-289 (`WaitForHandlersSync` then
//! `close(handlerSyncReadyCh)`).

use kubernetes_rs_scheduler::resource_events::wait_for_handlers_sync;
use kubernetes_rs_scheduler::scheduler::Scheduler;
use kubernetes_rs_storage::memory::MemoryStorage;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

#[tokio::test]
async fn handlers_synced_only_after_start_informers() {
    let flag = Arc::new(AtomicBool::new(false));
    let scheduler = Arc::new(
        Scheduler::new_with_name(
            Arc::new(MemoryStorage::new()),
            1,
            "default-scheduler".to_string(),
        )
        .with_handlers_synced(flag.clone()),
    );
    // Constructing (and, upstream, merely `New`-ing) the scheduler does not
    // make it ready.
    assert!(!flag.load(Ordering::SeqCst));

    tokio::time::timeout(Duration::from_secs(10), scheduler.start_informers())
        .await
        .expect("start_informers returns once the handlers synced");
    assert!(flag.load(Ordering::SeqCst));

    // Idempotent: `run` calls it again and gets the same queue.
    tokio::time::timeout(Duration::from_secs(1), scheduler.start_informers())
        .await
        .expect("second call is a no-op");
}

#[tokio::test]
async fn wait_for_handlers_sync_blocks_until_every_handler_has_synced() {
    let a = Arc::new(AtomicBool::new(true));
    let b = Arc::new(AtomicBool::new(false));
    let handlers = vec![a, b.clone()];

    let pending = tokio::time::timeout(
        Duration::from_millis(250),
        wait_for_handlers_sync(&handlers),
    )
    .await;
    assert!(pending.is_err(), "must wait while one handler is unsynced");

    b.store(true, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(2), wait_for_handlers_sync(&handlers))
        .await
        .expect("returns once all handlers synced");
}

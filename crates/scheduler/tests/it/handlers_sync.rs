//! `sched-handler-sync` readiness: the flag behind `/readyz` flips only once
//! `Scheduler::start_informers` has returned, the port of
//! cmd/kube-scheduler/app/server.go:271-289 (`WaitForHandlersSync` then
//! `close(handlerSyncReadyCh)`).

use kubernetes_rs_common::signal::ShutdownContext;
use kubernetes_rs_scheduler::cli::start_informers_or_cancel;
use kubernetes_rs_scheduler::data_plane::ApiBackend;
use kubernetes_rs_scheduler::informer_startup::Phase;
use kubernetes_rs_scheduler::profile::{Map, Profile};
use kubernetes_rs_scheduler::resource_events::wait_for_handlers_sync;
use kubernetes_rs_scheduler::scheduler::Scheduler;
use kubernetes_rs_scheduler::{run_with_api, SchedulerConfig};
use kubernetes_rs_storage::memory::MemoryStorage;
use kubernetes_rs_storage::StorageBackend;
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

/// Pod and node handlers are registered handlers like any other: the
/// informer delivers the initial list as adds before `HasSynced`, so a pod
/// already in the store is in the queue when `start_informers` returns
/// (`registeredHandlers`, eventhandlers.go:723; server.go:284-289).
#[tokio::test]
async fn initial_pods_are_queued_before_handlers_report_synced() {
    use kubernetes_rs_common::resources::{Node, Pod};
    use kubernetes_rs_storage::Storage;

    let storage = Arc::new(MemoryStorage::new());
    let pod: Pod = serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p", "namespace": "default", "uid": "p-uid"},
        "spec": {"containers": [{"name": "main", "image": "busybox"}]},
        "status": {"phase": "Pending"}
    }))
    .unwrap();
    let node: Node = serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Node",
        "metadata": {"name": "n", "uid": "n-uid"},
        "status": {}
    }))
    .unwrap();
    storage
        .create("/registry/pods/default/p", &pod)
        .await
        .unwrap();
    storage.create("/registry/nodes/n", &node).await.unwrap();

    let flag = Arc::new(AtomicBool::new(false));
    let scheduler = Arc::new(
        Scheduler::new_with_name(storage, 3600, "default-scheduler".to_string())
            .with_handlers_synced(flag.clone()),
    );
    let queue = tokio::time::timeout(Duration::from_secs(10), scheduler.start_informers())
        .await
        .expect("start_informers returns");

    assert!(flag.load(Ordering::SeqCst));
    let (pending, _) = queue.pending_pods();
    assert_eq!(pending.len(), 1, "initial pod delivered as an add");
    assert_eq!(pending[0].metadata.name, "p");
}

/// `WaitForCacheSync(ctx.Done())` and `WaitForHandlersSync(ctx)`
/// (server.go:278-286): a shutdown while the initial lists cannot complete
/// ends the start-up, at either call site, with the informers on the same
/// context.
#[tokio::test]
async fn informer_start_up_is_abandoned_when_cancelled_during_sync() {
    for (phase, delay, leader_election) in [
        (Phase::BeforeElection, false, false),
        (Phase::OnStartedLeading, true, true),
    ] {
        // Nothing listens on port 1: no list ever succeeds.
        let client =
            kubernetes_rs_client::http::ApiClient::new("http://127.0.0.1:1", true, None).unwrap();
        let ctx = ShutdownContext::new();
        let flag = Arc::new(AtomicBool::new(false));
        let profiles = Map::new_map(vec![Profile::named("default-scheduler")]).unwrap();
        let scheduler: Arc<Scheduler<StorageBackend>> = Arc::new(
            Scheduler::new_api_with_profiles(ApiBackend::new(Arc::new(client)), 3600, profiles)
                .with_informer_stop(ctx.clone())
                .with_handlers_synced(flag.clone()),
        );
        let started = tokio::spawn({
            let (scheduler, ctx) = (Arc::clone(&scheduler), ctx.clone());
            async move {
                start_informers_or_cancel(&scheduler, &ctx, phase, delay, leader_election).await
            }
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!started.is_finished(), "nothing to sync from");

        ctx.cancel();
        let synced = tokio::time::timeout(Duration::from_secs(5), started)
            .await
            .expect("start-up returns on cancel")
            .unwrap();
        assert!(!synced);
        assert!(!flag.load(Ordering::SeqCst));
    }
}

/// The embedded scheduler's `sched.Run(ctx)` (server.go:307) ends with its
/// context, also while the initial lists cannot complete.
#[tokio::test]
async fn run_with_api_returns_when_cancelled() {
    // Nothing listens on port 1.
    let client =
        kubernetes_rs_client::http::ApiClient::new("http://127.0.0.1:1", true, None).unwrap();
    let config = SchedulerConfig {
        interval: 3600,
        profiles: Map::new_map(vec![Profile::named("default-scheduler")]).unwrap(),
    };
    let ctx = ShutdownContext::new();
    let running = tokio::spawn(run_with_api(Arc::new(client), config, ctx.clone()));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!running.is_finished());

    ctx.cancel();
    tokio::time::timeout(Duration::from_secs(5), running)
        .await
        .expect("run_with_api returns on cancel")
        .unwrap()
        .unwrap();
}

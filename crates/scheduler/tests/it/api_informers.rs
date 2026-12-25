//! API-mode `Scheduler::start_informers`: the initial pod and node delivery,
//! and pod changes that arrive while the informers are still syncing
//! (`WaitForHandlersSync`, pkg/scheduler/eventhandlers.go;
//! `startInformersAndWaitForSync`, cmd/kube-scheduler/app/server.go:271-289).
//!
//! The node list is held back, so the caches cannot sync before the test lets
//! them. A pod watch event is sent only once the initial pod list is in the
//! pod informer's store, and the node list is released only once that store
//! has applied the event. `start_informers` reads the store after both
//! informers synced, so what it delivers includes the event.

use axum::body::Body;
use axum::extract::State;
use axum::http::Uri;
use axum::response::{IntoResponse, Response};
use futures::StreamExt;
use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_scheduler::data_plane::ApiBackend;
use kubernetes_rs_scheduler::scheduler::Scheduler;
use kubernetes_rs_storage::StorageBackend;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

struct Server {
    nodes_released: watch::Receiver<bool>,
    /// The event a pod watch delivers once the test releases it.
    pod_event: Option<Value>,
    pod_event_released: watch::Receiver<bool>,
}

fn pod(rv: &str, labels: Value) -> Value {
    json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p", "namespace": "default", "uid": "p-uid",
            "resourceVersion": rv, "labels": labels,
            "managedFields": [{"manager": "kubectl", "operation": "Apply",
                "apiVersion": "v1", "fieldsType": "FieldsV1", "fieldsV1": {"f:spec": {}}}]},
        "spec": {"containers": [{"name": "main", "image": "busybox"}]},
        "status": {"phase": "Pending"}
    })
}

async fn serve(State(s): State<Arc<Server>>, uri: Uri) -> Response {
    let path = uri.path();
    // A server with the `WatchList` gate off (ValidateListOptions): the
    // informers fall back to list + watch.
    if uri.query().is_some_and(|q| q.contains("sendInitialEvents")) {
        return axum::http::StatusCode::UNPROCESSABLE_ENTITY.into_response();
    }
    if uri.query().is_some_and(|q| q.contains("watch=")) {
        let first = (path == "/api/v1/pods")
            .then(|| s.pod_event.clone())
            .flatten();
        let released = s.pod_event_released.clone();
        let events = futures::stream::iter(first)
            .then(move |e| {
                let mut released = released.clone();
                async move {
                    let _ = released.wait_for(|r| *r).await;
                    Ok::<_, std::io::Error>(format!("{e}\n"))
                }
            })
            .chain(futures::stream::pending());
        return Body::from_stream(events).into_response();
    }
    let items = match path {
        "/api/v1/pods" => vec![pod("1", json!({"v": "old"}))],
        "/api/v1/nodes" => {
            let mut released = s.nodes_released.clone();
            let _ = released.wait_for(|r| *r).await;
            vec![json!({"apiVersion": "v1", "kind": "Node",
                "metadata": {"name": "n", "uid": "n-uid", "resourceVersion": "1"},
                "status": {}})]
        }
        _ => Vec::new(),
    };
    axum::Json(json!({"kind": "List", "apiVersion": "v1",
        "metadata": {"resourceVersion": "1"}, "items": items}))
    .into_response()
}

/// Wait until the pod informer's store satisfies `done`.
async fn wait_for_pods(scheduler: &Scheduler<StorageBackend>, done: fn(&[Pod]) -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !done(&scheduler.data.list_pods(None).await.unwrap()) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the pod informer's store");
}

/// Run `start_informers` against a server whose pod watch sends `pod_event`
/// while the node list is held. `applied` recognizes the pod informer's store
/// after that event. Returns the queued pods.
async fn start_with(pod_event: Option<Value>, applied: fn(&[Pod]) -> bool) -> Vec<Pod> {
    let (release, nodes_released) = watch::channel(false);
    let (release_pod_event, pod_event_released) = watch::channel(false);
    let app = axum::Router::new()
        .fallback(serve)
        .with_state(Arc::new(Server {
            nodes_released,
            pod_event,
            pod_event_released,
        }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await });

    let client = Arc::new(kubernetes_rs_client::http::ApiClient::new(&url, true, None).unwrap());
    let flag = Arc::new(AtomicBool::new(false));
    let scheduler: Arc<Scheduler<StorageBackend>> = Arc::new(
        Scheduler::new_api_with_profiles(
            ApiBackend::new(client),
            3600,
            kubernetes_rs_scheduler::profile::Map::new_map(vec![
                kubernetes_rs_scheduler::profile::Profile::named("default-scheduler"),
            ])
            .unwrap(),
        )
        .with_handlers_synced(flag.clone()),
    );
    let started = {
        let scheduler = Arc::clone(&scheduler);
        tokio::spawn(async move { scheduler.start_informers().await })
    };
    // The initial list first, then the watch event, both while the node list
    // is still held.
    wait_for_pods(&scheduler, |pods| pods.len() == 1).await;
    release_pod_event.send_replace(true);
    wait_for_pods(&scheduler, applied).await;
    assert!(!flag.load(Ordering::SeqCst), "synced before the node list");
    assert!(!started.is_finished());

    release.send_replace(true);
    let queue = tokio::time::timeout(Duration::from_secs(10), started)
        .await
        .expect("start_informers returns")
        .unwrap();
    assert!(flag.load(Ordering::SeqCst));
    assert!(scheduler.cache.dump().contains_key("n"), "node delivered");
    queue.pending_pods().0
}

#[tokio::test]
async fn initial_pod_and_node_are_delivered_before_handlers_report_synced() {
    let pending = start_with(None, |pods| pods.len() == 1).await;
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].metadata.name, "p");
}

#[tokio::test]
async fn an_update_during_initial_sync_is_queued_once_with_the_new_object() {
    let pending = start_with(
        Some(json!({"type": "MODIFIED", "object": pod("2", json!({"v": "new"}))})),
        |pods| {
            pods.iter()
                .any(|p| p.metadata.labels.as_ref().is_some_and(|l| l["v"] == "new"))
        },
    )
    .await;
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].metadata.labels.as_ref().unwrap()["v"], "new");
}

#[tokio::test]
async fn a_pod_deleted_during_initial_sync_is_not_queued() {
    let pending = start_with(
        Some(json!({"type": "DELETED", "object": pod("2", json!({}))})),
        |pods| pods.is_empty(),
    )
    .await;
    assert!(pending.is_empty(), "{pending:?}");
}

/// `newPodInformer`'s transform (pkg/scheduler/scheduler.go:660-668): the pod
/// informer keeps no managedFields, from the list or from the watch.
#[tokio::test]
async fn the_pod_informer_drops_managed_fields() {
    let pending = start_with(None, |pods| {
        pods.iter().all(|p| p.metadata.managed_fields.is_none())
    })
    .await;
    assert!(pending[0].metadata.managed_fields.is_none());

    let pending = start_with(
        Some(json!({"type": "MODIFIED", "object": pod("2", json!({"v": "new"}))})),
        |pods| {
            pods.iter()
                .any(|p| p.metadata.labels.as_ref().is_some_and(|l| l["v"] == "new"))
        },
    )
    .await;
    assert!(pending[0].metadata.managed_fields.is_none());
}

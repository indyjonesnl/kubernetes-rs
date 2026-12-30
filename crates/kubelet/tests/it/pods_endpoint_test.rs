//! Regression tests for the kubelet `/pods` endpoint.
//!
//! Upstream conformance test `[sig-node] Pods Extended Delete Grace Period
//! should be submitted and removed` polls
//! `GET /api/v1/nodes/<node>/proxy/pods` via the api-server's node proxy and
//! expects to see `metadata.deletionTimestamp` populated on a pod within
//! 3× its grace period. The api-server forwards that to the kubelet's
//! `/pods` endpoint (`pkg/kubelet/server/server.go#getPods` in upstream).
//!
//! `/pods` answers the pod manager's pods. `pods_for_node` lists the store for
//! the routes that still read it (`/run` and friends, the CRI-less summary).

use axum::{body::Body, http::Request};
use chrono::{TimeZone, Utc};
use http_body_util::BodyExt;
use kubernetes_rs_common::resources::{Pod, PodSpec};
use kubernetes_rs_common::types::{ObjectMeta, Phase, TypeMeta};
use kubernetes_rs_kubelet::kubelet::Kubelet;
use kubernetes_rs_kubelet::server::{pods_for_node, read_only_router, ServerState};
use kubernetes_rs_kubelet::static_pods::{make_mirror_pod, pod_full_name};
use kubernetes_rs_storage::{build_key, Storage, StorageBackend};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use tower::ServiceExt;

fn pod_on_node(name: &str, node: &str) -> Pod {
    Pod {
        type_meta: TypeMeta {
            kind: "Pod".to_string(),
            api_version: "v1".to_string(),
        },
        metadata: ObjectMeta {
            name: name.to_string(),
            namespace: Some("default".to_string()),
            ..Default::default()
        },
        spec: Some(PodSpec {
            node_name: Some(node.to_string()),
            ..Default::default()
        }),
        status: None,
    }
}

async fn seed(storage: &StorageBackend, pod: &Pod) {
    let key = build_key(
        "pods",
        pod.metadata.namespace.as_deref(),
        &pod.metadata.name,
    );
    storage.create(&key, pod).await.expect("seed pod");
}

#[tokio::test]
async fn returns_podlist_typemeta() {
    let storage = Arc::new(StorageBackend::new_memory());
    let list = pods_for_node(&storage, "node-1").await.expect("list");
    assert_eq!(list.kind, "PodList");
    assert_eq!(list.api_version, "v1");
    assert!(list.items.is_empty());
}

#[tokio::test]
async fn only_returns_pods_bound_to_this_node() {
    let storage = Arc::new(StorageBackend::new_memory());
    seed(&storage, &pod_on_node("on-me", "node-1")).await;
    seed(&storage, &pod_on_node("other-node", "node-2")).await;
    let unbound = Pod {
        spec: Some(PodSpec {
            node_name: None,
            ..Default::default()
        }),
        ..pod_on_node("unscheduled", "")
    };
    seed(&storage, &unbound).await;

    let list = pods_for_node(&storage, "node-1").await.expect("list");
    let names: Vec<&str> = list
        .items
        .iter()
        .map(|p| p.metadata.name.as_str())
        .collect();
    assert_eq!(names, vec!["on-me"]);
}

#[tokio::test]
async fn reflects_deletion_timestamp_set_in_storage() {
    let storage = Arc::new(StorageBackend::new_memory());
    let mut pod = pod_on_node("terminating", "node-1");
    pod.metadata.deletion_timestamp = Some(Utc.with_ymd_and_hms(2026, 5, 19, 12, 0, 0).unwrap());
    seed(&storage, &pod).await;

    let list = pods_for_node(&storage, "node-1").await.expect("list");
    assert_eq!(list.items.len(), 1);
    assert!(
        list.items[0].metadata.deletion_timestamp.is_some(),
        "deletionTimestamp from storage must be visible in /pods response"
    );
}

/// A kubelet on a memory store, and the answer of its `GET /pods`.
async fn kubelet_on(node: &str) -> Arc<Kubelet> {
    let dir = std::env::temp_dir().join(format!("kubelet-pods-endpoint-{}", std::process::id()));
    Arc::new(
        Kubelet::new(
            node.into(),
            Arc::new(StorageBackend::new_memory()),
            10,
            dir.display().to_string(),
            "10.96.0.10".into(),
            "cluster.local".into(),
            "bridge".into(),
            String::new(),
        )
        .await
        .expect("kubelet"),
    )
}

async fn get_pods_route(kubelet: &Arc<Kubelet>) -> Vec<Pod> {
    let app = read_only_router(ServerState {
        node_name: "node-1".into(),
        storage: kubelet.storage.clone(),
        kubelet: Some(kubelet.clone()),
    });
    let resp = app
        .oneshot(Request::builder().uri("/pods").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let list: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(list["kind"], "PodList");
    assert_eq!(list["apiVersion"], "v1");
    serde_json::from_value(list["items"].clone()).expect("pods")
}

/// `getPods` (server.go:858-867) answers `host.GetPods()`, the pod manager's
/// pods: what the config sources delivered, not what the store holds now.
#[tokio::test]
#[serial_test::serial]
async fn lists_the_pod_managers_pods() {
    let k = kubelet_on("node-1").await;
    let mut held = pod_on_node("held", "node-1");
    held.metadata.uid = "uid-held".into();
    k.pod_cache
        .handle_pod_update(held, &*k.pod_certificate_manager);
    seed(&k.storage, &pod_on_node("not-delivered", "node-1")).await;

    let names: Vec<String> = get_pods_route(&k)
        .await
        .into_iter()
        .map(|p| p.metadata.name)
        .collect();
    assert_eq!(names, ["held"]);
}

fn static_pod() -> Pod {
    let mut pod = pod_on_node("web-node-1", "node-1");
    pod.metadata.uid = "static-uid".into();
    pod.metadata.annotations = Some([("kubernetes.io/config.hash".into(), "h".into())].into());
    pod
}

/// A kubelet that holds `pod` as a static pod.
fn deliver_static(k: &Kubelet, pod: &Pod) {
    k.static_pods
        .lock()
        .unwrap()
        .insert(pod_full_name(pod), pod.clone());
    k.pod_cache
        .handle_pod_update(pod.clone(), &*k.pod_certificate_manager);
}

fn phase_of(pod: &Pod) -> Option<Phase> {
    pod.status.as_ref().and_then(|s| s.phase.clone())
}

/// `GetPods` (kubelet_getters.go:226-242) asks the status manager by the static
/// pod's UID: the status is there with no mirror pod at all.
#[tokio::test]
#[serial_test::serial]
async fn a_static_pod_without_a_mirror_is_listed_with_its_status() {
    let k = kubelet_on("node-1").await;
    let pod = static_pod();
    deliver_static(&k, &pod);

    k.publish_terminal_pod_status(&pod, false, |_| {}).await;

    let pods = get_pods_route(&k).await;
    assert_eq!(pods.len(), 1);
    assert_eq!(pods[0].metadata.uid, "static-uid");
    assert_eq!(phase_of(&pods[0]), Some(Phase::Succeeded));
}

/// `syncPod` translates the mirror's UID before comparing (status_manager.go:
/// 1051-1060), and `GetPods` answers the status manager's status, not what the
/// mirror holds now.
#[tokio::test]
#[serial_test::serial]
async fn a_static_pods_status_reaches_its_mirror_and_is_listed_once() {
    let k = kubelet_on("node-1").await;
    let pod = static_pod();
    let mut mirror = make_mirror_pod(&pod);
    mirror.metadata.uid = "mirror-uid".into();
    seed(&k.storage, &mirror).await;
    deliver_static(&k, &pod);
    k.pod_cache
        .handle_pod_update(mirror, &*k.pod_certificate_manager);

    k.publish_terminal_pod_status(&pod, false, |_| {}).await;

    let key = build_key("pods", Some("default"), "web-node-1");
    let mut stored: Pod = k.storage.get(&key).await.unwrap();
    assert_eq!(phase_of(&stored), Some(Phase::Succeeded));
    stored.status.as_mut().unwrap().phase = Some(Phase::Failed);
    k.storage.update_status(&key, &stored).await.unwrap();

    let pods = get_pods_route(&k).await;
    assert_eq!(pods.len(), 1, "the mirror pod is not listed");
    assert_eq!(pods[0].metadata.uid, "static-uid");
    assert_eq!(phase_of(&pods[0]), Some(Phase::Succeeded));
}

const MIRROR_KEY: &str = "web-node-1";

async fn create_mirror(k: &Kubelet, pod: &Pod) -> Pod {
    let mut mirror = make_mirror_pod(pod);
    mirror.metadata.uid = "mirror-uid".into();
    seed(&k.storage, &mirror).await;
    mirror
}

async fn stored_mirror(k: &Kubelet) -> Pod {
    k.storage
        .get(&build_key("pods", Some("default"), MIRROR_KEY))
        .await
        .unwrap()
}

/// `syncBatch` (status_manager.go:956-1028) sends the cached status of a static
/// pod once its mirror pod exists, although nothing else writes it again.
#[tokio::test]
#[serial_test::serial]
async fn a_status_set_without_a_mirror_reaches_it_later() {
    let k = kubelet_on("node-1").await;
    k.pods_synced.store(true, Ordering::SeqCst);
    let pod = static_pod();
    deliver_static(&k, &pod);
    k.publish_terminal_pod_status(&pod, false, |_| {}).await;
    create_mirror(&k, &pod).await;

    k.sync_pod_statuses().await;

    let mirror = stored_mirror(&k).await;
    assert_eq!(phase_of(&mirror), Some(Phase::Succeeded));

    // `needsReconcile` (:1150-1186): a mirror in sync is not written again.
    k.sync_pod_statuses().await;
    assert_eq!(
        stored_mirror(&k).await.metadata.resource_version,
        mirror.metadata.resource_version
    );
}

/// `mergePodStatus` (status_manager.go:1240-1310): the conditions the kubelet
/// does not own stay as the mirror has them, its own are restored.
#[tokio::test]
#[serial_test::serial]
async fn a_rewritten_mirror_keeps_the_conditions_of_others() {
    let k = kubelet_on("node-1").await;
    k.pods_synced.store(true, Ordering::SeqCst);
    let pod = static_pod();
    deliver_static(&k, &pod);
    create_mirror(&k, &pod).await;
    k.publish_terminal_pod_status(&pod, false, |_| {}).await;

    let key = build_key("pods", Some("default"), MIRROR_KEY);
    let mut mirror = stored_mirror(&k).await;
    let status = mirror.status.as_mut().unwrap();
    status.phase = Some(Phase::Running);
    status.conditions.as_mut().unwrap().push(
        serde_json::from_value(serde_json::json!({"type": "example.com/gate", "status": "True"}))
            .unwrap(),
    );
    k.storage.update_status(&key, &mirror).await.unwrap();

    k.sync_pod_statuses().await;

    let status = stored_mirror(&k).await.status.unwrap();
    assert_eq!(status.phase, Some(Phase::Succeeded));
    let conditions = status.conditions.unwrap();
    assert!(conditions
        .iter()
        .any(|c| c.condition_type == "example.com/gate" && c.status == "True"));
}

/// `needsReconcile` normalizes the mirror's status before comparing
/// (status_manager.go:1167-1170): another order of the container statuses is not
/// a difference.
#[tokio::test]
#[serial_test::serial]
async fn a_mirror_in_another_container_order_is_not_rewritten() {
    let k = kubelet_on("node-1").await;
    k.pods_synced.store(true, Ordering::SeqCst);
    let mut pod = static_pod();
    pod.spec = Some(
        serde_json::from_value(serde_json::json!({
            "nodeName": "node-1",
            "containers": [{"name": "a", "image": "x"}, {"name": "b", "image": "x"}]
        }))
        .unwrap(),
    );
    deliver_static(&k, &pod);
    create_mirror(&k, &pod).await;
    k.publish_terminal_pod_status(&pod, false, |status| {
        status.container_statuses = serde_json::from_value(serde_json::json!([
            {"name": "a", "ready": false, "restartCount": 0},
            {"name": "b", "ready": false, "restartCount": 0}
        ]))
        .unwrap();
    })
    .await;

    let key = build_key("pods", Some("default"), MIRROR_KEY);
    let mut mirror = stored_mirror(&k).await;
    let statuses = mirror.status.as_mut().unwrap();
    let statuses = statuses.container_statuses.as_mut().unwrap();
    assert_eq!(statuses.len(), 2);
    statuses.reverse();
    let mirror: Pod = k.storage.update_status(&key, &mirror).await.unwrap();

    k.sync_pod_statuses().await;

    assert_eq!(
        stored_mirror(&k).await.metadata.resource_version,
        mirror.metadata.resource_version
    );
}

/// `updateStatusInternal` normalizes a status before caching it
/// (status_manager.go:838), so a time finer than a second does not make the
/// cached status differ from the stored one.
#[tokio::test]
#[serial_test::serial]
async fn a_status_with_subsecond_times_is_cached_normalized() {
    let k = kubelet_on("node-1").await;
    k.pods_synced.store(true, Ordering::SeqCst);
    let pod = static_pod();
    deliver_static(&k, &pod);
    create_mirror(&k, &pod).await;
    k.publish_terminal_pod_status(&pod, false, |status| {
        status.container_statuses = serde_json::from_value(serde_json::json!([{
            "name": "c", "ready": false, "restartCount": 0,
            "state": {"terminated": {
                "exitCode": 0,
                "startedAt": "2026-01-02T03:04:05.123456789Z",
                "finishedAt": "2026-01-02T03:04:06.987654321Z"
            }}
        }]))
        .unwrap();
    })
    .await;

    let cached = k.static_pod_status(&pod.metadata.uid).unwrap();
    let state = cached.container_statuses.unwrap()[0].state.clone();
    let terminated = state.unwrap().terminated.unwrap();
    assert_eq!(
        terminated.started_at.as_deref(),
        Some("2026-01-02T03:04:05Z")
    );
    assert_eq!(
        terminated.finished_at.as_deref(),
        Some("2026-01-02T03:04:06Z")
    );

    let mirror = stored_mirror(&k).await;
    k.sync_pod_statuses().await;
    assert_eq!(
        stored_mirror(&k).await.metadata.resource_version,
        mirror.metadata.resource_version
    );
}

/// A kubelet with an API pod it has written a terminal status for, and the
/// object the API holds afterwards.
async fn api_pod_with_status() -> (Arc<Kubelet>, Pod, String) {
    let k = kubelet_on("node-1").await;
    k.pods_synced.store(true, Ordering::SeqCst);
    let mut pod = pod_on_node("api", "node-1");
    pod.metadata.uid = "api-uid".into();
    seed(&k.storage, &pod).await;
    k.pod_cache
        .handle_pod_update(pod.clone(), &*k.pod_certificate_manager);
    k.publish_terminal_pod_status(&pod, false, |_| {}).await;
    let key = build_key("pods", Some("default"), "api");
    let stored: Pod = k.storage.get(&key).await.unwrap();
    assert_eq!(phase_of(&stored), Some(Phase::Succeeded));
    (k, stored, key)
}

/// `syncBatch` resends the cached status of every pod, not only of static ones
/// (status_manager.go:956-1028), merged over what the API holds
/// (`mergePodStatus`, :1240-1310).
#[tokio::test]
#[serial_test::serial]
async fn a_changed_api_pod_status_is_resent() {
    let (k, mut stored, key) = api_pod_with_status().await;
    let status = stored.status.as_mut().unwrap();
    status.phase = Some(Phase::Running);
    status.conditions.as_mut().unwrap().push(
        serde_json::from_value(serde_json::json!({"type": "example.com/gate", "status": "True"}))
            .unwrap(),
    );
    let changed: Pod = k.storage.update_status(&key, &stored).await.unwrap();
    k.pod_cache
        .handle_pod_update(changed, &*k.pod_certificate_manager);

    k.sync_pod_statuses().await;

    let stored: Pod = k.storage.get(&key).await.unwrap();
    assert_eq!(phase_of(&stored), Some(Phase::Succeeded));
    assert!(stored
        .status
        .unwrap()
        .conditions
        .unwrap()
        .iter()
        .any(|c| c.condition_type == "example.com/gate" && c.status == "True"));
}

/// "Pod was deleted and then recreated, skipping status update"
/// (status_manager.go:1051-1060).
#[tokio::test]
#[serial_test::serial]
async fn a_recreated_api_pod_does_not_get_the_old_status() {
    let (k, stored, key) = api_pod_with_status().await;
    k.storage.delete(&key).await.unwrap();
    let mut recreated = pod_on_node("api", "node-1");
    recreated.metadata.uid = "new-uid".into();
    seed(&k.storage, &recreated).await;
    // The pod manager has not heard of the deletion yet.
    let mut held = stored;
    held.status.as_mut().unwrap().phase = Some(Phase::Running);
    k.pod_cache
        .handle_pod_update(held, &*k.pod_certificate_manager);

    k.sync_pod_statuses().await;

    let stored: Pod = k.storage.get(&key).await.unwrap();
    assert_eq!(stored.metadata.uid, "new-uid");
    assert_eq!(phase_of(&stored), phase_of(&recreated));
}

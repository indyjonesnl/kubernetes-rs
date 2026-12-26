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

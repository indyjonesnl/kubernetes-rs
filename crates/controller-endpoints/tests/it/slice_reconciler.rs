//! Cases of `staging/src/k8s.io/endpointslice/reconciler_test.go` and
//! `utils_test.go`, run through `reconcile_service` (#5700).

use kubernetes_rs_common::resources::{EndpointSlice, Pod, Service};
use kubernetes_rs_controller_endpoints::endpointslice::{EndpointSliceController, Options};
use kubernetes_rs_storage::{build_key, build_prefix, MemoryStorage, Storage};
use serde_json::json;
use std::collections::BTreeSet;
use std::sync::Arc;

const NS: &str = "default";

fn service(extra_labels: serde_json::Value) -> Service {
    serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Service",
        "metadata": {"name": "web", "namespace": NS, "uid": "svc-uid", "labels": extra_labels},
        "spec": {
            "selector": {"app": "web"},
            "clusterIP": "10.0.0.1",
            "ports": [{"port": 80, "targetPort": 8080, "protocol": "TCP"}]
        }
    }))
    .unwrap()
}

fn pod(i: usize) -> Pod {
    let ip = format!("10.1.{}.{}", i / 250, i % 250 + 1);
    serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": format!("pod{i}"), "namespace": NS, "uid": format!("uid{i}"),
                     "labels": {"app": "web"}},
        "spec": {"nodeName": "node-1", "containers": [{"name": "c", "image": "i"}]},
        "status": {"phase": "Running", "podIP": ip, "podIPs": [{"ip": ip}],
                   "conditions": [{"type": "Ready", "status": "True"}]}
    }))
    .unwrap()
}

async fn add_pods(storage: &MemoryStorage, range: std::ops::Range<usize>) {
    for i in range {
        storage
            .create(&build_key("pods", Some(NS), &format!("pod{i}")), &pod(i))
            .await
            .unwrap();
    }
}

async fn remove_pods(storage: &MemoryStorage, range: std::ops::Range<usize>) {
    for i in range {
        storage
            .delete(&build_key("pods", Some(NS), &format!("pod{i}")))
            .await
            .unwrap();
    }
}

async fn slices(storage: &MemoryStorage) -> Vec<EndpointSlice> {
    let mut slices: Vec<EndpointSlice> = storage
        .list(&build_prefix("endpointslices", Some(NS)))
        .await
        .unwrap();
    slices.sort_by_key(|s| std::cmp::Reverse(s.endpoints.len()));
    slices
}

async fn sizes(storage: &MemoryStorage) -> Vec<usize> {
    slices(storage)
        .await
        .iter()
        .map(|s| s.endpoints.len())
        .collect()
}

async fn names(storage: &MemoryStorage) -> BTreeSet<String> {
    slices(storage)
        .await
        .into_iter()
        .map(|s| s.metadata.name)
        .collect()
}

async fn resource_versions(storage: &MemoryStorage) -> BTreeSet<Option<String>> {
    slices(storage)
        .await
        .into_iter()
        .map(|s| s.metadata.resource_version)
        .collect()
}

fn controller(
    storage: &Arc<MemoryStorage>,
    max_endpoints_per_slice: usize,
) -> EndpointSliceController<MemoryStorage> {
    EndpointSliceController::with_options(
        Arc::clone(storage),
        Options {
            max_endpoints_per_slice,
            ..Default::default()
        },
    )
}

/// `TestReconcileEmpty` / `TestPlaceHolderSliceCompare`: a Service without
/// pods has one placeholder slice with no ports, and it is not rewritten.
#[tokio::test]
async fn placeholder_slice_is_created_once() {
    let storage = storage_with_node().await;
    let c = controller(&storage, 100);
    let svc = service(json!({}));
    c.reconcile_service(&svc).await.unwrap();

    let first = slices(&storage).await;
    assert_eq!(first.len(), 1);
    assert!(first[0].ports.is_empty());
    assert!(first[0].endpoints.is_empty());
    assert!(first[0].metadata.name.starts_with("web-"));
    assert_eq!(first[0].metadata.generate_name.as_deref(), Some("web-"));

    let before = resource_versions(&storage).await;
    c.reconcile_service(&svc).await.unwrap();
    assert_eq!(resource_versions(&storage).await, before);
}

/// `TestReconcile1Pod` / `finalize`: the placeholder is recycled for the first
/// endpoints, and comes back when they are gone.
#[tokio::test]
async fn placeholder_slice_is_recycled() {
    let storage = storage_with_node().await;
    let c = controller(&storage, 100);
    let svc = service(json!({}));
    c.reconcile_service(&svc).await.unwrap();
    let placeholder = names(&storage).await;

    add_pods(&storage, 0..1).await;
    c.reconcile_service(&svc).await.unwrap();
    assert_eq!(names(&storage).await, placeholder);
    assert_eq!(sizes(&storage).await, vec![1]);

    remove_pods(&storage, 0..1).await;
    c.reconcile_service(&svc).await.unwrap();
    assert_eq!(names(&storage).await, placeholder);
    assert_eq!(sizes(&storage).await, vec![0]);
    assert!(slices(&storage).await[0].ports.is_empty());
}

/// `TestReconcileManyPods` and `TestReconcileMaxEndpointsPerSlice`.
#[tokio::test]
async fn slices_are_split_at_the_maximum() {
    for (max, want) in [
        (100, vec![100, 100, 50]),
        (125, vec![125, 125]),
        (1000, vec![250]),
    ] {
        let storage = storage_with_node().await;
        add_pods(&storage, 0..250).await;
        controller(&storage, max)
            .reconcile_service(&service(json!({})))
            .await
            .unwrap();
        assert_eq!(sizes(&storage).await, want, "max {max}");
    }
}

/// `TestReconcileEndpointSlicesSomePreexisting`: the existing slices are
/// filled or left alone rather than rewritten.
#[tokio::test]
async fn new_endpoints_do_not_rewrite_full_slices() {
    let storage = storage_with_node().await;
    let c = controller(&storage, 100);
    let svc = service(json!({}));
    add_pods(&storage, 0..100).await;
    c.reconcile_service(&svc).await.unwrap();
    let full = slices(&storage).await[0].metadata.resource_version.clone();

    add_pods(&storage, 100..130).await;
    c.reconcile_service(&svc).await.unwrap();
    assert_eq!(sizes(&storage).await, vec![100, 30]);
    assert_eq!(slices(&storage).await[0].metadata.resource_version, full);

    // 70 more fit the unchanged slice of 30 exactly.
    add_pods(&storage, 130..200).await;
    c.reconcile_service(&svc).await.unwrap();
    assert_eq!(sizes(&storage).await, vec![100, 100]);
}

/// `TestReconcileEndpointSlicesUpdatePacking`: a slice that has to be written
/// anyway takes the new endpoints.
#[tokio::test]
async fn updated_slices_are_packed_first() {
    let storage = storage_with_node().await;
    let c = controller(&storage, 10);
    let svc = service(json!({}));
    add_pods(&storage, 0..20).await;
    c.reconcile_service(&svc).await.unwrap();
    assert_eq!(sizes(&storage).await, vec![10, 10]);
    let before = names(&storage).await;

    remove_pods(&storage, 0..1).await;
    add_pods(&storage, 20..21).await;
    c.reconcile_service(&svc).await.unwrap();
    assert_eq!(sizes(&storage).await, vec![10, 10]);
    assert_eq!(names(&storage).await, before);
}

/// `TestReconcileEndpointSlicesRecycling`: emptied slices are deleted.
#[tokio::test]
async fn emptied_slices_are_deleted() {
    let storage = storage_with_node().await;
    let c = controller(&storage, 10);
    let svc = service(json!({}));
    add_pods(&storage, 0..30).await;
    c.reconcile_service(&svc).await.unwrap();
    assert_eq!(sizes(&storage).await, vec![10, 10, 10]);

    remove_pods(&storage, 0..30).await;
    add_pods(&storage, 100..101).await;
    c.reconcile_service(&svc).await.unwrap();
    assert_eq!(sizes(&storage).await, vec![1]);
}

/// `TestSetEndpointSliceLabels`,
/// `TestReconcileEndpointSlicesServicesLabelsUpdating` and
/// `...ReservedLabels`.
#[tokio::test]
async fn service_labels_are_copied_to_slices() {
    let storage = storage_with_node().await;
    let c = controller(&storage, 100);
    add_pods(&storage, 0..1).await;
    c.reconcile_service(&service(json!({"team": "a"})))
        .await
        .unwrap();
    let labels = slices(&storage).await[0].metadata.labels.clone().unwrap();
    assert_eq!(labels.get("team").map(String::as_str), Some("a"));
    assert_eq!(labels.get("service.kubernetes.io/headless"), None);

    let mut svc = service(json!({
        "team": "b",
        "kubernetes.io/service-name": "other",
        "endpointslice.kubernetes.io/managed-by": "other"
    }));
    svc.spec.cluster_ip = Some("None".to_string());
    c.reconcile_service(&svc).await.unwrap();
    let labels = slices(&storage).await[0].metadata.labels.clone().unwrap();
    assert_eq!(labels.get("team").map(String::as_str), Some("b"));
    assert_eq!(labels["kubernetes.io/service-name"], "web");
    assert_eq!(
        labels["endpointslice.kubernetes.io/managed-by"],
        "endpointslice-controller.k8s.io"
    );
    assert_eq!(labels["service.kubernetes.io/headless"], "");
}

/// `TestReconcileEndpointSlicesRecreation`: a slice owned by a Service of the
/// same name with another UID is not reused.
#[tokio::test]
async fn slices_of_a_recreated_service_are_replaced() {
    let storage = storage_with_node().await;
    let c = controller(&storage, 100);
    add_pods(&storage, 0..1).await;
    let mut svc = service(json!({}));
    c.reconcile_service(&svc).await.unwrap();
    let old = names(&storage).await;

    svc.metadata.uid = "new-uid".to_string();
    c.reconcile_service(&svc).await.unwrap();
    let new = slices(&storage).await;
    assert_eq!(new.len(), 1);
    assert!(!old.contains(&new[0].metadata.name));
    assert_eq!(
        new[0].metadata.owner_references.as_ref().unwrap()[0].uid,
        "new-uid"
    );
}

/// `TestReconcilerFinalizeSvcDeletionTimestamp`: nothing is created for a
/// Service that is being deleted.
#[tokio::test]
async fn no_slices_are_created_for_a_deleting_service() {
    let storage = storage_with_node().await;
    add_pods(&storage, 0..1).await;
    let mut svc = service(json!({}));
    svc.metadata.deletion_timestamp = Some(chrono::Utc::now());
    controller(&storage, 100)
        .reconcile_service(&svc)
        .await
        .unwrap();
    assert!(slices(&storage).await.is_empty());
}

/// The sweep path applies the same reconciler.
#[tokio::test]
async fn reconcile_all_splits_slices() {
    let storage = storage_with_node().await;
    storage
        .create(&build_key("services", Some(NS), "web"), &service(json!({})))
        .await
        .unwrap();
    add_pods(&storage, 0..11).await;
    controller(&storage, 5).reconcile_all().await.unwrap();
    assert_eq!(sizes(&storage).await, vec![5, 5, 1]);
}

/// The Node the fixtures' pods run on: a pod whose Node does not exist is not
/// an endpoint (reconciler.go:212-224).
async fn storage_with_node() -> std::sync::Arc<kubernetes_rs_storage::MemoryStorage> {
    use kubernetes_rs_storage::Storage as _;
    let storage = std::sync::Arc::new(kubernetes_rs_storage::MemoryStorage::new());
    let node: kubernetes_rs_common::resources::Node = serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Node", "metadata": {"name": "node-1"}
    }))
    .unwrap();
    storage
        .create(
            &kubernetes_rs_storage::build_key("nodes", None, "node-1"),
            &node,
        )
        .await
        .unwrap();
    storage
}

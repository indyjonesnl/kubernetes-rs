//! The controller's `podToEndpoint` / `getEndpointPorts` behaviour
//! (`staging/src/k8s.io/endpointslice/utils.go:37-102`,
//! `reconciler.go:187-231`), mirroring `TestPodToEndpoint` and
//! `TestReconcile*` in the same package.

use std::sync::Arc;

use kubernetes_rs_common::resources::endpointslice::Endpoint;
use kubernetes_rs_common::resources::{EndpointSlice, Node, Pod, Service};
use kubernetes_rs_controller_endpoints::endpointslice::EndpointSliceController;
use kubernetes_rs_storage::{build_key, build_prefix, MemoryStorage, Storage};
use serde_json::{json, Value};

fn service(spec: Value) -> Service {
    let mut base = json!({"selector": {"app": "web"}, "clusterIP": "10.0.0.1",
        "ports": [{"name": "http", "port": 80, "targetPort": 8080, "protocol": "TCP"}]});
    base.as_object_mut()
        .unwrap()
        .extend(spec.as_object().unwrap().clone());
    serde_json::from_value(json!({"apiVersion": "v1", "kind": "Service",
        "metadata": {"name": "web", "namespace": "default"}, "spec": base}))
    .unwrap()
}

fn pod(name: &str, spec: Value, ready: bool) -> Pod {
    let mut base = json!({"nodeName": "node-1", "containers": [{"name": "c", "image": "i"}]});
    base.as_object_mut()
        .unwrap()
        .extend(spec.as_object().unwrap().clone());
    serde_json::from_value(json!({"apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": name, "namespace": "default", "uid": name, "labels": {"app": "web"}},
        "spec": base,
        "status": {"phase": "Running", "podIP": "10.1.0.1", "podIPs": [{"ip": "10.1.0.1"}],
            "conditions": [{"type": "Ready", "status": if ready { "True" } else { "False" }}]}}))
    .unwrap()
}

/// Syncs `service` over `pods` with `node-1` present; returns the sync result
/// and the slices written.
async fn sync(service: Service, pods: Vec<Pod>) -> (bool, Vec<EndpointSlice>) {
    let storage = Arc::new(MemoryStorage::new());
    let node: Node = serde_json::from_value(json!({"apiVersion": "v1", "kind": "Node",
        "metadata": {"name": "node-1", "labels": {"topology.kubernetes.io/zone": "zone-a"}}}))
    .unwrap();
    storage
        .create(&build_key("nodes", None, "node-1"), &node)
        .await
        .unwrap();
    for pod in &pods {
        let key = build_key("pods", Some("default"), &pod.metadata.name);
        storage.create(&key, pod).await.unwrap();
    }
    let controller = EndpointSliceController::new(Arc::clone(&storage));
    let ok = controller.reconcile_service(&service).await.is_ok();
    let slices = storage
        .list(&build_prefix("endpointslices", Some("default")))
        .await
        .unwrap();
    (ok, slices)
}

async fn only_endpoint(service: Service, pod: Pod) -> Endpoint {
    let (ok, mut slices) = sync(service, vec![pod]).await;
    assert!(ok);
    assert_eq!(slices.len(), 1);
    assert_eq!(slices[0].endpoints.len(), 1);
    slices.remove(0).endpoints.remove(0)
}

#[tokio::test]
async fn hostname_is_set_only_when_the_subdomain_is_the_service() {
    let other = pod("p", json!({"hostname": "h", "subdomain": "other"}), true);
    assert_eq!(
        only_endpoint(service(json!({})), other).await.hostname,
        None
    );

    let unnamed = pod("p", json!({"subdomain": "web"}), true);
    assert_eq!(
        only_endpoint(service(json!({})), unnamed).await.hostname,
        None
    );

    let matching = pod("p", json!({"hostname": "h", "subdomain": "web"}), true);
    assert_eq!(
        only_endpoint(service(json!({})), matching).await.hostname,
        Some("h".to_string())
    );
}

#[tokio::test]
async fn publish_not_ready_addresses_does_not_force_serving() {
    let endpoint = only_endpoint(
        service(json!({"publishNotReadyAddresses": true})),
        pod("p", json!({}), false),
    )
    .await;
    let conditions = endpoint.conditions.unwrap();
    assert_eq!(conditions.ready, Some(true));
    assert_eq!(conditions.serving, Some(false));
}

#[tokio::test]
async fn zone_is_the_node_label_without_topology_hints() {
    let endpoint = only_endpoint(service(json!({})), pod("p", json!({}), true)).await;
    assert_eq!(endpoint.zone, Some("zone-a".to_string()));
    assert!(endpoint.hints.is_none());
}

#[tokio::test]
async fn named_ports_match_the_protocol_and_sidecars() {
    let spec = json!({
        "containers": [{"name": "c", "image": "i",
            "ports": [{"name": "http", "containerPort": 53, "protocol": "UDP"}]}],
        "initContainers": [{"name": "s", "image": "i", "restartPolicy": "Always",
            "ports": [{"name": "http", "containerPort": 9090, "protocol": "TCP"}]}]});
    let svc = service(json!({"ports": [
        {"name": "http", "port": 80, "targetPort": "http", "protocol": "TCP"}]}));
    let (_, slices) = sync(svc, vec![pod("p", spec, true)]).await;
    assert_eq!(slices[0].ports[0].port, Some(9090));
}

#[tokio::test]
async fn a_pod_without_a_resolvable_port_stays_with_empty_ports() {
    let svc = service(json!({"ports": [
        {"name": "http", "port": 80, "targetPort": "absent", "protocol": "TCP"}]}));
    let (ok, slices) = sync(svc, vec![pod("p", json!({}), true)]).await;
    assert!(ok);
    assert_eq!(slices.len(), 1);
    assert!(slices[0].ports.is_empty());
    assert_eq!(slices[0].endpoints.len(), 1);
}

#[tokio::test]
async fn a_pod_on_a_missing_node_is_skipped_and_the_sync_fails() {
    let gone = pod("gone", json!({"nodeName": "node-2"}), true);
    let (ok, slices) = sync(service(json!({})), vec![gone.clone()]).await;
    assert!(!ok, "the service must be requeued");
    assert!(slices.iter().all(|s| s.endpoints.is_empty()));

    let (ok, slices) = sync(
        service(json!({"publishNotReadyAddresses": true})),
        vec![gone],
    )
    .await;
    assert!(ok);
    assert_eq!(slices[0].endpoints.len(), 1);
    assert_eq!(slices[0].endpoints[0].zone, None);
}

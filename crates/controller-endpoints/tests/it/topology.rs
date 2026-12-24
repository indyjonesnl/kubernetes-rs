//! Hint cases of `topologycache_test.go` and `trafficdist_test.go`, run through
//! `reconcile_service` (#5723).

use crate::events::{storage as failing_storage, Fail};
use kubernetes_rs_common::resources::endpointslice::Endpoint;
use kubernetes_rs_common::resources::{EndpointSlice, Event, Node, Pod, Service};
use kubernetes_rs_controller_endpoints::endpointslice::EndpointSliceController;
use kubernetes_rs_storage::{build_key, build_prefix, MemoryStorage, Storage};
use serde_json::{from_value, json};
use std::sync::Arc;

async fn endpoints(storage: &MemoryStorage) -> Vec<Endpoint> {
    let slices: Vec<EndpointSlice> = storage
        .list(&build_prefix("endpointslices", Some("default")))
        .await
        .unwrap();
    slices.into_iter().flat_map(|s| s.endpoints).collect()
}

/// The sorted `forZones` names of the hinted endpoints.
async fn hinted_zones(storage: &MemoryStorage) -> Vec<String> {
    let mut zones: Vec<String> = endpoints(storage)
        .await
        .into_iter()
        .filter_map(|e| e.hints?.for_zones)
        .flatten()
        .map(|z| z.name)
        .collect();
    zones.sort();
    zones
}

/// Two ready Nodes, zone-a with twice the CPU of zone-b, and three ready pods
/// all on the zone-a one.
async fn cluster() -> Arc<MemoryStorage> {
    let storage = Arc::new(MemoryStorage::new());
    populate(&storage).await;
    storage
}

async fn populate(storage: &MemoryStorage) {
    for (name, zone, cpu) in [("node-a", "zone-a", "2"), ("node-b", "zone-b", "1000m")] {
        let node: Node = from_value(json!({
            "apiVersion": "v1", "kind": "Node",
            "metadata": {"name": name, "labels": {"topology.kubernetes.io/zone": zone}},
            "status": {
                "allocatable": {"cpu": cpu},
                "conditions": [{"type": "Ready", "status": "True"}]
            }
        }))
        .unwrap();
        storage
            .create(&build_key("nodes", None, name), &node)
            .await
            .unwrap();
    }
    for i in 0..3 {
        let name = format!("web-{i}");
        let pod: Pod = from_value(json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": name, "namespace": "default", "labels": {"app": "web"}},
            "spec": {"nodeName": "node-a", "containers": [{"name": "c", "image": "i"}]},
            "status": {
                "phase": "Running", "podIP": format!("10.0.0.{}", i + 1),
                "podIPs": [{"ip": format!("10.0.0.{}", i + 1)}],
                "conditions": [{"type": "Ready", "status": "True"}]
            }
        }))
        .unwrap();
        storage
            .create(&build_key("pods", Some("default"), &name), &pod)
            .await
            .unwrap();
    }
}

fn service(annotations: serde_json::Value, spec: serde_json::Value) -> Service {
    // One family, as the api-server defaults it: without `ipFamilies` a headless
    // Service also gets an IPv6 slice set, which has no endpoints to hint.
    let mut base = json!({
        "selector": {"app": "web"}, "ports": [{"port": 80}],
        "clusterIP": "10.96.0.10", "ipFamilies": ["IPv4"]
    });
    base.as_object_mut()
        .unwrap()
        .extend(spec.as_object().unwrap().clone());
    from_value(json!({
        "apiVersion": "v1", "kind": "Service",
        "metadata": {"name": "web", "namespace": "default", "uid": "u1",
                     "annotations": annotations},
        "spec": base
    }))
    .unwrap()
}

async fn reasons(storage: &MemoryStorage) -> Vec<String> {
    let events: Vec<Event> = storage
        .list(&build_prefix("events", Some("default")))
        .await
        .unwrap();
    let mut reasons: Vec<String> = events.into_iter().map(|e| e.reason).collect();
    reasons.sort();
    reasons
}

#[tokio::test]
async fn topology_mode_allocates_hints_by_zone_cpu() {
    let storage = cluster().await;
    let controller = EndpointSliceController::new(storage.clone());
    let auto = service(
        json!({"service.kubernetes.io/topology-mode": "Auto"}),
        json!({}),
    );
    controller.reconcile_service(&auto).await.unwrap();
    assert_eq!(hinted_zones(&storage).await, ["zone-a", "zone-a", "zone-b"]);
    assert_eq!(reasons(&storage).await, ["TopologyAwareHintsEnabled"]);

    // Removing the annotation removes the hints from the unchanged slice.
    let plain = service(json!({}), json!({}));
    controller.reconcile_service(&plain).await.unwrap();
    assert!(endpoints(&storage).await.iter().all(|e| e.hints.is_none()));
    assert_eq!(
        reasons(&storage).await,
        ["TopologyAwareHintsDisabled", "TopologyAwareHintsEnabled"]
    );
}

#[tokio::test]
async fn prefer_same_node_hints_node_and_zone() {
    let storage = cluster().await;
    let controller = EndpointSliceController::new(storage.clone());
    let svc = service(json!({}), json!({"trafficDistribution": "PreferSameNode"}));
    controller.reconcile_service(&svc).await.unwrap();
    assert_eq!(hinted_zones(&storage).await, ["zone-a", "zone-a", "zone-a"]);
    for endpoint in endpoints(&storage).await {
        assert_eq!(endpoint.zone.as_deref(), Some("zone-a"));
        assert_eq!(endpoint.hints.unwrap().for_nodes.unwrap()[0].name, "node-a");
    }

    // `PreferClose` keeps the zone hints and drops the node ones.
    let close = service(json!({}), json!({"trafficDistribution": "PreferClose"}));
    controller.reconcile_service(&close).await.unwrap();
    assert_eq!(hinted_zones(&storage).await, ["zone-a", "zone-a", "zone-a"]);
    assert!(endpoints(&storage)
        .await
        .into_iter()
        .all(|e| e.hints.unwrap().for_nodes.is_none()));
}

/// `checkNodeTopologyDistribution` returns on a Node list error
/// (endpointslice_controller.go:636-640): the topology is not emptied.
#[tokio::test]
async fn node_list_error_keeps_the_topology() {
    let storage = failing_storage(None);
    populate(&storage.inner).await;
    let controller = EndpointSliceController::new(storage.clone());
    let auto = service(
        json!({"service.kubernetes.io/topology-mode": "Auto"}),
        json!({}),
    );
    controller.reconcile_service(&auto).await.unwrap();

    *storage.fail.lock().unwrap() = Some(Fail::List("/registry/nodes"));
    controller.reconcile_service(&auto).await.unwrap();
    assert_eq!(
        hinted_zones(&storage.inner).await,
        ["zone-a", "zone-a", "zone-b"]
    );
}

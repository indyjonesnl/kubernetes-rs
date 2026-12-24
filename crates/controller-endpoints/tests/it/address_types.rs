//! EndpointSlice address types (#5688). Upstream:
//! `staging/src/k8s.io/endpointslice/utils.go` (`getAddressTypesForService`,
//! `getEndpointAddresses`) and `reconciler.go` (`Reconcile`,
//! `reconcileByAddressType`).

use kubernetes_rs_common::resources::service::IPFamily;
use kubernetes_rs_common::resources::{
    Container, EndpointSlice, Pod, PodCondition, PodIP, PodSpec, PodStatus, Service, ServicePort,
    ServiceSpec,
};
use kubernetes_rs_common::types::{ObjectMeta, Phase, TypeMeta};
use kubernetes_rs_controller_endpoints::address_type::{
    address_types_for_service, get_endpoint_addresses,
};
use kubernetes_rs_controller_endpoints::endpointslice::EndpointSliceController;
use kubernetes_rs_storage::{build_key, build_prefix, MemoryStorage, Storage};
use std::collections::HashMap;
use std::sync::Arc;

fn service(ip_families: Option<Vec<IPFamily>>, cluster_ip: Option<&str>) -> Service {
    Service {
        type_meta: TypeMeta {
            kind: "Service".to_string(),
            api_version: "v1".to_string(),
        },
        metadata: ObjectMeta::new("svc").with_namespace("default"),
        spec: ServiceSpec {
            ports: vec![ServicePort {
                name: None,
                port: 80,
                target_port: None,
                protocol: "TCP".to_string(),
                node_port: None,
                app_protocol: None,
            }],
            selector: Some(HashMap::from([("app".to_string(), "test".to_string())])),
            ip_families,
            cluster_ip: cluster_ip.map(str::to_string),
            ..Default::default()
        },
        status: None,
    }
}

fn status(pod_ips: &[&str]) -> PodStatus {
    PodStatus {
        phase: Some(Phase::Running),
        pod_ip: pod_ips.first().map(|s| s.to_string()),
        pod_i_ps: Some(
            pod_ips
                .iter()
                .map(|ip| PodIP { ip: ip.to_string() })
                .collect(),
        ),
        conditions: Some(vec![PodCondition {
            condition_type: "Ready".to_string(),
            status: "True".to_string(),
            reason: None,
            message: None,
            last_probe_time: None,
            last_transition_time: None,
            observed_generation: None,
        }]),
        ..Default::default()
    }
}

fn pod(name: &str, pod_ips: &[&str]) -> Pod {
    Pod {
        type_meta: TypeMeta {
            kind: "Pod".to_string(),
            api_version: "v1".to_string(),
        },
        metadata: ObjectMeta::new(name)
            .with_namespace("default")
            .with_labels(HashMap::from([("app".to_string(), "test".to_string())])),
        spec: Some(PodSpec {
            node_name: Some("node-1".to_string()),
            containers: vec![Container {
                name: "c".to_string(),
                ..Default::default()
            }],
            ..Default::default()
        }),
        status: Some(status(pod_ips)),
    }
}

async fn slices(storage: &MemoryStorage) -> Vec<EndpointSlice> {
    let mut v: Vec<EndpointSlice> = storage
        .list(&build_prefix("endpointslices", Some("default")))
        .await
        .unwrap();
    v.sort_by(|a, b| a.metadata.name.cmp(&b.metadata.name));
    v
}

fn addresses(slice: &EndpointSlice) -> Vec<String> {
    slice
        .endpoints
        .iter()
        .flat_map(|e| e.addresses.clone())
        .collect()
}

// --- getAddressTypesForService (utils.go:279-327) ---------------------------

#[test]
fn ip_families_decide_the_address_types() {
    let types = |f: Vec<IPFamily>| address_types_for_service(&service(Some(f), Some("10.0.0.1")));
    assert_eq!(types(vec![IPFamily::IPv4]), vec!["IPv4"]);
    assert_eq!(types(vec![IPFamily::IPv6]), vec!["IPv6"]);
    assert_eq!(
        types(vec![IPFamily::IPv6, IPFamily::IPv4]),
        vec!["IPv4", "IPv6"]
    );
}

/// `ipFamilies` unset: a headful Service follows its ClusterIP family.
#[test]
fn without_ip_families_a_headful_service_follows_its_cluster_ip() {
    assert_eq!(
        address_types_for_service(&service(None, Some("10.96.0.1"))),
        vec!["IPv4"]
    );
    assert_eq!(
        address_types_for_service(&service(None, Some("fd00::1"))),
        vec!["IPv6"]
    );
    // An IPv4-mapped address is an IPv4 address (`ip.To4() != nil`).
    assert_eq!(
        address_types_for_service(&service(None, Some("::ffff:10.0.0.1"))),
        vec!["IPv4"]
    );
    // An empty `ipFamilies` list is the same as unset.
    assert_eq!(
        address_types_for_service(&service(Some(vec![]), Some("fd00::1"))),
        vec!["IPv6"]
    );
}

/// Headless (`None`) or no ClusterIP: both families, as upstream assumes.
#[test]
fn a_headless_service_without_ip_families_gets_both() {
    for cluster_ip in [Some("None"), Some(""), None] {
        assert_eq!(
            address_types_for_service(&service(None, cluster_ip)),
            vec!["IPv4", "IPv6"],
            "{cluster_ip:?}"
        );
    }
}

// --- getEndpointAddresses (utils.go:105-122) --------------------------------

#[test]
fn pod_ips_are_split_by_family() {
    let s = status(&["10.0.0.5", "fd00::5"]);
    assert_eq!(get_endpoint_addresses(&s, "IPv4"), vec!["10.0.0.5"]);
    assert_eq!(get_endpoint_addresses(&s, "IPv6"), vec!["fd00::5"]);
    assert!(get_endpoint_addresses(&s, "FQDN").is_empty());
}

/// The address is re-stringified: `ParseIPSloppy` reads leading zeros as
/// decimal and an IPv6 address is printed in its canonical form.
#[test]
fn pod_ips_are_restringified() {
    let s = status(&["010.000.000.005", "FD00:0:0:0:0:0:0:5"]);
    assert_eq!(get_endpoint_addresses(&s, "IPv4"), vec!["10.0.0.5"]);
    assert_eq!(get_endpoint_addresses(&s, "IPv6"), vec!["fd00::5"]);
}

/// Only `status.podIPs` counts, not `status.podIP` (utils.go:108).
#[test]
fn only_pod_ips_count() {
    let mut s = status(&[]);
    s.pod_ip = Some("10.0.0.5".to_string());
    s.pod_i_ps = None;
    assert!(get_endpoint_addresses(&s, "IPv4").is_empty());
}

// --- the controller ----------------------------------------------------------

/// `generateName`: the prefix plus five random characters.
fn is_generated_from(name: &str, prefix: &str) -> bool {
    name.strip_prefix(prefix).is_some_and(|s| s.len() == 5)
}

/// A dual-stack Service gets one slice per address type; every dual-stack pod
/// is an endpoint of both, with the address of that family.
#[tokio::test]
async fn dual_stack_service_gets_a_slice_per_address_type() {
    let storage = storage_with_node().await;
    let controller = EndpointSliceController::new(Arc::clone(&storage));
    let svc = service(
        Some(vec![IPFamily::IPv4, IPFamily::IPv6]),
        Some("10.96.0.10"),
    );
    storage
        .create(&build_key("services", Some("default"), "svc"), &svc)
        .await
        .unwrap();
    for (name, ips) in [
        ("p1", ["10.0.0.1", "fd00::1"]),
        ("p2", ["10.0.0.2", "fd00::2"]),
    ] {
        storage
            .create(&build_key("pods", Some("default"), name), &pod(name, &ips))
            .await
            .unwrap();
    }

    controller.reconcile_service(&svc).await.unwrap();

    let got = slices(&storage).await;
    assert_eq!(got.len(), 2, "one slice per address type: {got:#?}");
    let v4 = got.iter().find(|s| s.address_type == "IPv4").unwrap();
    let v6 = got.iter().find(|s| s.address_type == "IPv6").unwrap();
    for s in [v4, v6] {
        assert!(
            is_generated_from(&s.metadata.name, "svc-"),
            "{}",
            s.metadata.name
        );
    }
    let mut a4 = addresses(v4);
    a4.sort();
    assert_eq!(a4, vec!["10.0.0.1", "10.0.0.2"]);
    let mut a6 = addresses(v6);
    a6.sort();
    assert_eq!(a6, vec!["fd00::1", "fd00::2"]);
    for s in &got {
        assert_eq!(
            s.metadata
                .labels
                .as_ref()
                .and_then(|l| l.get("kubernetes.io/service-name")),
            Some(&"svc".to_string())
        );
    }
}

/// An IPv6-only Service gets no IPv4 slice, and only the IPv6 addresses.
#[tokio::test]
async fn ipv6_only_service_gets_only_an_ipv6_slice() {
    let storage = storage_with_node().await;
    let controller = EndpointSliceController::new(Arc::clone(&storage));
    let svc = service(Some(vec![IPFamily::IPv6]), Some("fd00:10::1"));
    storage
        .create(&build_key("services", Some("default"), "svc"), &svc)
        .await
        .unwrap();
    storage
        .create(
            &build_key("pods", Some("default"), "p1"),
            &pod("p1", &["10.0.0.1", "fd00::1"]),
        )
        .await
        .unwrap();

    controller.reconcile_service(&svc).await.unwrap();

    let got = slices(&storage).await;
    assert_eq!(got.len(), 1, "{got:#?}");
    assert_eq!(got[0].address_type, "IPv6");
    assert_eq!(addresses(&got[0]), vec!["fd00::1"]);
}

/// A single-stack IPv4 Service ignores the IPv6 address of a dual-stack pod.
#[tokio::test]
async fn single_stack_ipv4_service_ignores_ipv6_pod_addresses() {
    let storage = storage_with_node().await;
    let controller = EndpointSliceController::new(Arc::clone(&storage));
    let svc = service(Some(vec![IPFamily::IPv4]), Some("10.96.0.10"));
    storage
        .create(&build_key("services", Some("default"), "svc"), &svc)
        .await
        .unwrap();
    storage
        .create(
            &build_key("pods", Some("default"), "p1"),
            &pod("p1", &["10.0.0.1", "fd00::1"]),
        )
        .await
        .unwrap();

    controller.reconcile_service(&svc).await.unwrap();

    let got = slices(&storage).await;
    assert_eq!(got.len(), 1, "{got:#?}");
    assert_eq!(got[0].address_type, "IPv4");
    assert_eq!(addresses(&got[0]), vec!["10.0.0.1"]);
}

/// A pod with no address of a family is not an endpoint of that family's slice.
#[tokio::test]
async fn a_pod_without_an_address_of_the_type_is_not_an_endpoint() {
    let storage = storage_with_node().await;
    let controller = EndpointSliceController::new(Arc::clone(&storage));
    let svc = service(
        Some(vec![IPFamily::IPv4, IPFamily::IPv6]),
        Some("10.96.0.10"),
    );
    storage
        .create(&build_key("services", Some("default"), "svc"), &svc)
        .await
        .unwrap();
    storage
        .create(
            &build_key("pods", Some("default"), "v4only"),
            &pod("v4only", &["10.0.0.1"]),
        )
        .await
        .unwrap();
    storage
        .create(
            &build_key("pods", Some("default"), "both"),
            &pod("both", &["10.0.0.2", "fd00::2"]),
        )
        .await
        .unwrap();

    controller.reconcile_service(&svc).await.unwrap();

    let got = slices(&storage).await;
    let v4 = got.iter().find(|s| s.address_type == "IPv4").unwrap();
    let v6 = got.iter().find(|s| s.address_type == "IPv6").unwrap();
    assert_eq!(addresses(v4).len(), 2);
    assert_eq!(addresses(v6), vec!["fd00::2"]);
}

/// A Service that drops a family loses that family's slices (`Reconcile`
/// deletes the slices of an address type the Service no longer supports).
#[tokio::test]
async fn dropping_a_family_deletes_its_slices() {
    let storage = storage_with_node().await;
    let controller = EndpointSliceController::new(Arc::clone(&storage));
    let mut svc = service(
        Some(vec![IPFamily::IPv4, IPFamily::IPv6]),
        Some("10.96.0.10"),
    );
    storage
        .create(&build_key("services", Some("default"), "svc"), &svc)
        .await
        .unwrap();
    storage
        .create(
            &build_key("pods", Some("default"), "p1"),
            &pod("p1", &["10.0.0.1", "fd00::1"]),
        )
        .await
        .unwrap();
    controller.reconcile_service(&svc).await.unwrap();
    assert_eq!(slices(&storage).await.len(), 2);

    svc.spec.ip_families = Some(vec![IPFamily::IPv4]);
    controller.reconcile_service(&svc).await.unwrap();

    let got = slices(&storage).await;
    assert_eq!(got.len(), 1, "{got:#?}");
    assert_eq!(got[0].address_type, "IPv4");
}

/// Re-reconciling does not rename or duplicate slices.
#[tokio::test]
async fn reconciling_twice_is_stable() {
    let storage = storage_with_node().await;
    let controller = EndpointSliceController::new(Arc::clone(&storage));
    let svc = service(
        Some(vec![IPFamily::IPv4, IPFamily::IPv6]),
        Some("10.96.0.10"),
    );
    storage
        .create(&build_key("services", Some("default"), "svc"), &svc)
        .await
        .unwrap();
    storage
        .create(
            &build_key("pods", Some("default"), "p1"),
            &pod("p1", &["10.0.0.1", "fd00::1"]),
        )
        .await
        .unwrap();
    controller.reconcile_service(&svc).await.unwrap();
    let first: Vec<String> = slices(&storage)
        .await
        .into_iter()
        .map(|s| s.metadata.name)
        .collect();
    controller.reconcile_service(&svc).await.unwrap();
    let second: Vec<String> = slices(&storage)
        .await
        .into_iter()
        .map(|s| s.metadata.name)
        .collect();
    assert_eq!(first, second);
    assert_eq!(first.len(), 2);
}

/// Slice names come from `generateName` (`newEndpointSlice`, utils.go:126-154),
/// so `foo`'s IPv6 slice cannot take the name of `foo-ipv6`'s IPv4 slice.
#[tokio::test]
async fn services_with_overlapping_names_keep_their_own_slices() {
    let storage = storage_with_node().await;
    let controller = EndpointSliceController::new(Arc::clone(&storage));
    storage
        .create(
            &build_key("pods", Some("default"), "p1"),
            &pod("p1", &["10.0.0.1", "fd00::1"]),
        )
        .await
        .unwrap();
    let mut services = Vec::new();
    for (name, families) in [
        ("foo", vec![IPFamily::IPv4, IPFamily::IPv6]),
        ("foo-ipv6", vec![IPFamily::IPv4]),
    ] {
        let mut svc = service(Some(families), Some("10.96.0.10"));
        svc.metadata = ObjectMeta::new(name).with_namespace("default");
        storage
            .create(&build_key("services", Some("default"), name), &svc)
            .await
            .unwrap();
        services.push(svc);
    }

    for svc in services.iter().chain(services.iter()) {
        controller.reconcile_service(svc).await.unwrap();
    }

    let got = slices(&storage).await;
    let of = |name: &str| {
        got.iter()
            .filter(|s| s.metadata.labels.as_ref().unwrap()["kubernetes.io/service-name"] == name)
            .count()
    };
    assert_eq!(
        (of("foo"), of("foo-ipv6"), got.len()),
        (2, 1, 3),
        "{got:#?}"
    );
}

/// A stored slice is found by owner, address type and ports, not by name
/// (`reconcileByAddressType`), and is recycled when the ports change
/// (`finalize`, reconciler.go:413-437).
#[tokio::test]
async fn an_owned_slice_is_reused_and_recycled() {
    let storage = storage_with_node().await;
    let controller = EndpointSliceController::new(Arc::clone(&storage));
    let mut svc = service(Some(vec![IPFamily::IPv4]), Some("10.96.0.10"));
    storage
        .create(&build_key("services", Some("default"), "svc"), &svc)
        .await
        .unwrap();
    storage
        .create(
            &build_key("pods", Some("default"), "p1"),
            &pod("p1", &["10.0.0.1"]),
        )
        .await
        .unwrap();
    controller.reconcile_service(&svc).await.unwrap();
    let name = slices(&storage).await[0].metadata.name.clone();

    svc.spec.ports[0].port = 8080;
    controller.reconcile_service(&svc).await.unwrap();

    let got = slices(&storage).await;
    assert_eq!(got.len(), 1, "{got:#?}");
    assert_eq!(got[0].metadata.name, name);
    assert_eq!(got[0].ports[0].port, Some(8080));
}

/// `finalize`: a Service pending deletion gets no new slices.
#[tokio::test]
async fn a_service_pending_deletion_gets_no_new_slices() {
    let storage = storage_with_node().await;
    let controller = EndpointSliceController::new(Arc::clone(&storage));
    let mut svc = service(Some(vec![IPFamily::IPv4]), Some("10.96.0.10"));
    svc.metadata.deletion_timestamp = Some(chrono::Utc::now());
    storage
        .create(&build_key("services", Some("default"), "svc"), &svc)
        .await
        .unwrap();
    storage
        .create(
            &build_key("pods", Some("default"), "p1"),
            &pod("p1", &["10.0.0.1"]),
        )
        .await
        .unwrap();

    controller.reconcile_service(&svc).await.unwrap();

    assert!(slices(&storage).await.is_empty());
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

//! `syncService` cases of
//! `pkg/controller/endpoint/endpoints_controller_test.go` and `FindPort`
//! (`staging/src/k8s.io/endpointslice/utils_test.go`, `TestFindPort`).

use kubernetes_rs_common::resources::{Endpoints, Pod, Service};
use kubernetes_rs_controller_endpoints::endpoints::EndpointsController;
use kubernetes_rs_storage::{build_key, MemoryStorage, Storage};
use serde_json::{json, Value};
use std::sync::Arc;

const NS: &str = "default";

fn service(spec: Value) -> Service {
    serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Service",
        "metadata": {"name": "web", "namespace": NS}, "spec": spec
    }))
    .unwrap()
}

fn pod(name: &str, phase: &str, spec: Value, ips: &[&str]) -> Pod {
    let mut pod = json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": name, "namespace": NS, "uid": name, "labels": {"app": "web"}},
        "spec": {"containers": [{"name": "c", "image": "i"}]},
        "status": {"phase": phase, "podIP": ips[0],
                   "podIPs": ips.iter().map(|ip| json!({"ip": ip})).collect::<Vec<_>>(),
                   "conditions": [{"type": "Ready", "status": "True"}]}
    });
    for (k, v) in spec.as_object().unwrap() {
        pod["spec"][k] = v.clone();
    }
    serde_json::from_value(pod).unwrap()
}

fn with_port(name: &str, port: u16, protocol: &str) -> Value {
    json!({"containers": [{"name": "c", "image": "i",
        "ports": [{"name": name, "containerPort": port, "protocol": protocol}]}]})
}

async fn sync(service: Service, pods: &[Pod]) -> Endpoints {
    let storage = Arc::new(MemoryStorage::new());
    for pod in pods {
        storage
            .create(&build_key("pods", Some(NS), &pod.metadata.name), pod)
            .await
            .unwrap();
    }
    EndpointsController::new(Arc::clone(&storage))
        .reconcile_service(&service)
        .await
        .unwrap();
    storage
        .get(&build_key("endpoints", Some(NS), "web"))
        .await
        .unwrap()
}

/// `(ip, port)` of every ready address, sorted.
fn ready(endpoints: &Endpoints) -> Vec<(String, i32)> {
    let mut out: Vec<(String, i32)> = endpoints
        .subsets
        .iter()
        .flat_map(|s| {
            s.addresses.iter().flatten().flat_map(|a| {
                s.ports
                    .iter()
                    .flatten()
                    .map(|p| (a.ip.clone(), p.port))
                    .collect::<Vec<_>>()
            })
        })
        .collect();
    out.sort();
    out
}

fn named_port_service() -> Service {
    service(json!({"selector": {"app": "web"}, "clusterIP": "10.0.0.1",
        "ports": [{"port": 80, "targetPort": "http", "protocol": "TCP",
                   "appProtocol": "kubernetes.io/h2c"}]}))
}

/// `TestSyncEndpointsItemsExcludeNotReadyPodsWithRestartPolicyNeverAndPhase*`,
/// with a named `targetPort`.
#[tokio::test]
async fn named_port_excludes_dead_pods() {
    let port = with_port("http", 8080, "TCP");
    let mut terminating = pod("gone", "Running", port.clone(), &["10.1.0.4"]);
    terminating.metadata.deletion_timestamp = Some(chrono::Utc::now());
    let endpoints = sync(
        named_port_service(),
        &[
            pod("live", "Running", port.clone(), &["10.1.0.1"]),
            pod("ok", "Succeeded", port.clone(), &["10.1.0.2"]),
            pod("bad", "Failed", port.clone(), &["10.1.0.3"]),
            terminating,
        ],
    )
    .await;
    assert_eq!(ready(&endpoints), vec![("10.1.0.1".to_string(), 8080)]);
    assert!(endpoints.subsets[0].not_ready_addresses.is_none());
    assert_eq!(
        endpoints.subsets[0].ports.as_ref().unwrap()[0]
            .app_protocol
            .as_deref(),
        Some("kubernetes.io/h2c")
    );
}

/// `TestFindPort`: the name and protocol must both match, sidecars count, and
/// a pod without the port is not an endpoint of it.
#[tokio::test]
async fn named_port_is_found_by_name_and_protocol() {
    let sidecar = json!({"initContainers": [{"name": "s", "image": "i", "restartPolicy": "Always",
        "ports": [{"name": "http", "containerPort": 9000, "protocol": "TCP"}]}]});
    let endpoints = sync(
        named_port_service(),
        &[
            pod("sidecar", "Running", sidecar, &["10.1.0.1"]),
            pod(
                "udp",
                "Running",
                with_port("http", 53, "UDP"),
                &["10.1.0.2"],
            ),
            pod(
                "none",
                "Running",
                with_port("other", 1, "TCP"),
                &["10.1.0.3"],
            ),
        ],
    )
    .await;
    assert_eq!(ready(&endpoints), vec![("10.1.0.1".to_string(), 9000)]);
    assert_eq!(endpoints.subsets.len(), 1);
}

/// `ShouldSetHostname`.
#[tokio::test]
async fn hostname_needs_a_subdomain_naming_the_service() {
    let svc = service(json!({"selector": {"app": "web"}, "clusterIP": "None",
        "ports": [{"port": 80, "protocol": "TCP"}]}));
    let endpoints = sync(
        svc,
        &[
            pod(
                "a",
                "Running",
                json!({"hostname": "h", "subdomain": "web"}),
                &["10.1.0.1"],
            ),
            pod(
                "b",
                "Running",
                json!({"hostname": "h", "subdomain": "x"}),
                &["10.1.0.2"],
            ),
            pod("c", "Running", json!({"subdomain": "web"}), &["10.1.0.3"]),
        ],
    )
    .await;
    let mut hostnames: Vec<(String, Option<String>)> = endpoints.subsets[0]
        .addresses
        .iter()
        .flatten()
        .map(|a| (a.ip.clone(), a.hostname.clone()))
        .collect();
    hostnames.sort();
    assert_eq!(
        hostnames,
        vec![
            ("10.1.0.1".to_string(), Some("h".to_string())),
            ("10.1.0.2".to_string(), None),
            ("10.1.0.3".to_string(), None),
        ]
    );
}

/// `TestSyncEndpointsHeadlessWithoutPort`.
#[tokio::test]
async fn headless_service_without_ports_has_addresses() {
    let svc = service(json!({"selector": {"app": "web"}, "clusterIP": "None"}));
    let endpoints = sync(svc, &[pod("a", "Running", json!({}), &["10.1.0.1"])]).await;
    assert_eq!(endpoints.subsets.len(), 1);
    assert!(endpoints.subsets[0].ports.is_none());
    assert_eq!(
        endpoints.subsets[0].addresses.as_ref().unwrap()[0].ip,
        "10.1.0.1"
    );
}

/// `TestPodToEndpointAddressForService`: the address of the Service's family.
#[tokio::test]
async fn address_follows_the_service_ip_family() {
    let ips = ["10.1.0.1", "fd00::1"];
    for (family, want) in [("IPv4", "10.1.0.1"), ("IPv6", "fd00::1")] {
        let svc = service(json!({"selector": {"app": "web"}, "ipFamilies": [family],
            "ports": [{"port": 80, "protocol": "TCP"}]}));
        let endpoints = sync(svc, &[pod("a", "Running", json!({}), &ips)]).await;
        assert_eq!(ready(&endpoints), vec![(want.to_string(), 80)]);
    }
}

/// `podToEndpointAddressForService` points `nodeName` at `pod.Spec.NodeName`
/// even when it is empty.
#[tokio::test]
async fn unscheduled_pod_has_an_empty_node_name() {
    let endpoints = sync(
        service(json!({"selector": {"app": "web"}, "ports": [{"port": 80}]})),
        &[pod("a", "Running", json!({}), &["10.1.0.1"])],
    )
    .await;
    let address = &endpoints.subsets[0].addresses.as_ref().unwrap()[0];
    assert_eq!(address.node_name.as_deref(), Some(""));
}

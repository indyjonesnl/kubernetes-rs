//! `ResourceLocation` of the services proxy subresource
//! (pkg/registry/core/service/storage/storage.go:424-520). Cases follow
//! `TestServiceRegistryResourceLocation` (storage_test.go).

use kubernetes_rs_apiserver_handlers_core_pod::service_location::service_resource_location;
use kubernetes_rs_common::Error;
use kubernetes_rs_storage::{build_key, MemoryStorage, Storage};
use serde_json::{json, Value};

async fn put(storage: &MemoryStorage, resource: &str, name: &str, object: Value) {
    storage
        .create(&build_key(resource, Some("ns"), name), &object)
        .await
        .unwrap();
}

async fn put_pod(storage: &MemoryStorage, name: &str, ip: &str) {
    put(
        storage,
        "pods",
        name,
        json!({"apiVersion": "v1", "kind": "Pod",
               "metadata": {"name": name, "namespace": "ns"},
               "status": {"podIPs": [{"ip": ip}]}}),
    )
    .await;
}

fn address(ip: &str, namespace: &str, pod: &str) -> Value {
    json!({"ip": ip, "targetRef": {"kind": "Pod", "namespace": namespace, "name": pod}})
}

/// Service `svc` with ports `p` (80) and `q` (81), one pod `pod`
/// at 1.2.3.4 and the given endpoint subsets.
async fn cluster(subsets: Value) -> MemoryStorage {
    let storage = MemoryStorage::new();
    put(
        &storage,
        "services",
        "svc",
        json!({"apiVersion": "v1", "kind": "Service",
               "metadata": {"name": "svc", "namespace": "ns"},
               "spec": {"ports": [{"name": "p", "port": 80}, {"name": "q", "port": 81}]}}),
    )
    .await;
    put_pod(&storage, "pod", "1.2.3.4").await;
    put(
        &storage,
        "endpoints",
        "svc",
        json!({"apiVersion": "v1", "kind": "Endpoints",
               "metadata": {"name": "svc", "namespace": "ns"}, "subsets": subsets}),
    )
    .await;
    storage
}

fn one_subset() -> Value {
    json!([{"addresses": [address("1.2.3.4", "ns", "pod")],
            "ports": [{"name": "p", "port": 93}]}])
}

async fn locate(storage: &MemoryStorage, id: &str) -> Result<String, (u16, String)> {
    service_resource_location(storage, "ns", id)
        .await
        .map_err(|e| {
            let code = e.status_code();
            let message = match e {
                Error::Network(m) | Error::BadRequest(m) => m,
                other => other.to_string(),
            };
            (code, message)
        })
}

#[tokio::test]
async fn resolves_the_endpoint_port_named_like_the_service_port() {
    let storage = cluster(one_subset()).await;
    for (id, url) in [
        ("svc:p", "http://1.2.3.4:93"),
        ("svc:80", "http://1.2.3.4:93"),
        ("https:svc:p", "https://1.2.3.4:93"),
        (":svc:p", "http://1.2.3.4:93"),
    ] {
        assert_eq!(locate(&storage, id).await.unwrap(), url, "{id}");
    }
}

#[tokio::test]
async fn an_id_without_a_port_selects_only_an_unnamed_port() {
    let storage = cluster(one_subset()).await;
    assert_eq!(
        locate(&storage, "svc").await.unwrap_err(),
        (
            503,
            "no endpoints available for service \"svc\"".to_string()
        )
    );
    let storage = cluster(json!([{"addresses": [address("1.2.3.4", "ns", "pod")],
                                  "ports": [{"port": 93}]}]))
    .await;
    assert_eq!(locate(&storage, "svc").await.unwrap(), "http://1.2.3.4:93");
}

#[tokio::test]
async fn rejects_unknown_ports_missing_endpoints_and_invalid_ids() {
    let storage = cluster(one_subset()).await;
    for (id, code, message) in [
        (
            "svc:99",
            503,
            "no service port 99 found for service \"svc\"",
        ),
        ("svc:r", 503, "no endpoints available for service \"svc:r\""),
        ("a:b:c:d", 400, "invalid service request \"a:b:c:d\""),
        ("ftp:svc:p", 400, "invalid service request \"ftp:svc:p\""),
    ] {
        assert_eq!(
            locate(&storage, id).await.unwrap_err(),
            (code, message.to_string()),
            "{id}"
        );
    }
    let empty = cluster(json!([])).await;
    assert_eq!(
        locate(&empty, "svc:p").await.unwrap_err(),
        (
            503,
            "no endpoints available for service \"svc\"".to_string()
        )
    );
    assert_eq!(locate(&storage, "absent:p").await.unwrap_err().0, 404);
}

/// `isValidAddress`: only the IP of a pod of the service's namespace is dialed.
#[tokio::test]
async fn dials_only_addresses_that_are_pods() {
    for bad in [
        json!({"ip": "1.2.3.4"}),
        address("1.2.3.4", "other", "pod"),
        address("1.2.3.4", "ns", "absent"),
        address("127.0.0.1", "ns", "pod"),
    ] {
        let storage = cluster(json!([{"addresses": [bad.clone()],
                                      "ports": [{"name": "p", "port": 93}]}]))
        .await;
        assert_eq!(locate(&storage, "svc:p").await.unwrap_err().0, 503, "{bad}");
    }
    // An invalid address next to a valid one is skipped, whatever the start.
    let storage = cluster(json!([{"addresses": [{"ip": "127.0.0.1"},
                                                address("1.2.3.4", "ns", "pod")],
                                  "ports": [{"name": "p", "port": 93}]}]))
    .await;
    for _ in 0..20 {
        assert_eq!(
            locate(&storage, "svc:p").await.unwrap(),
            "http://1.2.3.4:93"
        );
    }
}

/// The pod's `PodIPs` is what the v1 conversion makes of `podIP` and `podIPs`
/// (pkg/apis/core/v1/conversion.go:261-279).
#[tokio::test]
async fn pod_ip_stands_for_and_overrides_pod_ips() {
    for status in [
        json!({"podIP": "1.2.3.4"}),
        json!({"podIP": "1.2.3.4", "podIPs": [{"ip": "5.6.7.8"}]}),
    ] {
        let storage = cluster(one_subset()).await;
        storage
            .update(
                &build_key("pods", Some("ns"), "pod"),
                &json!({"apiVersion": "v1", "kind": "Pod",
                        "metadata": {"name": "pod", "namespace": "ns"}, "status": status}),
            )
            .await
            .unwrap();
        assert_eq!(
            locate(&storage, "svc:p").await.unwrap(),
            "http://1.2.3.4:93",
            "{status}"
        );
    }
}

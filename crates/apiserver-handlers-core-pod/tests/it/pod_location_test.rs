//! `ResourceLocation` of the pods proxy subresource
//! (pkg/registry/core/pod/strategy.go:559-603).

use kubernetes_rs_apiserver_handlers_core_pod::pod_location::pod_resource_location;
use kubernetes_rs_common::Error;
use kubernetes_rs_storage::{build_key, MemoryStorage, Storage};
use serde_json::{json, Value};

async fn pod(spec: Value, status: Value) -> MemoryStorage {
    let storage = MemoryStorage::new();
    storage
        .create(
            &build_key("pods", Some("ns"), "pod"),
            &json!({"apiVersion": "v1", "kind": "Pod",
                    "metadata": {"name": "pod", "namespace": "ns"},
                    "spec": spec, "status": status}),
        )
        .await
        .unwrap();
    storage
}

fn ports() -> Value {
    json!({"containers": [{"name": "a", "image": "i"},
        {"name": "b", "image": "i", "ports": [{"name": "web", "containerPort": 8080},
                                               {"containerPort": 9090}]}]})
}

/// The URL of `id` for a pod with [`ports`] at `ip`.
async fn url(ip: &str, id: &str) -> Result<Result<String, String>, Error> {
    let storage = pod(ports(), json!({"podIPs": [{"ip": ip}]})).await;
    pod_resource_location(&storage, "ns", id)
        .await
        .map(|location| location.url())
}

fn bad_request<T: std::fmt::Debug>(result: Result<T, Error>, message: &str) {
    match result {
        Err(Error::BadRequest(m)) => assert_eq!(m, message),
        other => panic!("expected 400 {message:?}, got {other:?}"),
    }
}

#[tokio::test]
async fn the_port_is_the_first_declared_one_or_the_one_of_the_id() {
    for (id, want) in [
        ("pod", "http://10.0.0.1:8080"),
        ("pod:", "http://10.0.0.1:8080"),
        ("pod:81", "http://10.0.0.1:81"),
        ("https:pod:443", "https://10.0.0.1:443"),
    ] {
        assert_eq!(url("10.0.0.1", id).await.unwrap().unwrap(), want, "{id}");
    }
}

#[tokio::test]
async fn without_a_declared_port_none_is_set() {
    let storage = pod(
        json!({"containers": [{"name": "a", "image": "i"}]}),
        json!({"podIP": "fd00::1"}),
    )
    .await;
    let location = pod_resource_location(&storage, "ns", "pod").await.unwrap();
    assert_eq!(location.url().unwrap(), "http://[fd00::1]");
}

/// Container port names are not looked up, and nothing but a number reaches
/// the URL.
#[tokio::test]
async fn a_port_that_is_not_a_number_is_never_dialled() {
    for id in ["pod:web", "pod:80@127.0.0.1", "pod:80/x", "pod:80?x"] {
        assert!(url("10.0.0.1", id).await.unwrap().is_err(), "{id}");
    }
}

#[tokio::test]
async fn an_address_that_is_not_global_unicast_is_not_allowed() {
    for ip in [
        "",
        "nonsense",
        "127.0.0.1",
        "::1",
        "::ffff:127.0.0.1",
        "169.254.169.254",
        "fe80::1",
        "224.0.0.1",
        "ff02::1",
        "0.0.0.0",
        "::",
        "255.255.255.255",
    ] {
        bad_request(url(ip, "pod").await, "address not allowed");
    }
    let storage = pod(ports(), json!({})).await;
    bad_request(
        pod_resource_location(&storage, "ns", "pod").await,
        "address not allowed",
    );
}

/// `ParseIPSloppy` reads leading zeros as decimal; a URL parser would read
/// them as octal.
#[tokio::test]
async fn the_url_carries_the_address_that_was_checked() {
    assert_eq!(
        url("0177.0.0.1", "pod").await.unwrap().unwrap(),
        "http://177.0.0.1:8080"
    );
}

#[tokio::test]
async fn an_invalid_id_is_a_bad_request() {
    for id in ["", "ftp:pod:1", "a:b:c:d"] {
        bad_request(
            url("10.0.0.1", id).await,
            &format!("invalid pod request \"{id}\""),
        );
    }
}

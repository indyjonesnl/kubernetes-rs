//! `networking.k8s.io/v1beta1` IPAddress and ServiceCIDR (#6649).
//!
//! Upstream: `pkg/registry/networking/rest/storage_settings.go:110-134`
//! (`v1beta1Storage`: the v1 storage, `ipaddresses`, `servicecidrs` and
//! `servicecidrs/status`), installed only while the version is enabled
//! (`betaAPIGroupVersionsDisabledByDefault`,
//! `pkg/controlplane/instance.go`). The two versions' types are identical, so
//! the conversion is the `apiVersion` alone.

use axum::http::StatusCode;
use kubernetes_rs_api_server::upstream_flags::apply_runtime_config;
use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::{json, Value};

const GROUP: &str = "/apis/networking.k8s.io";
const BETA: &str = "/apis/networking.k8s.io/v1beta1";
const BETA_SC: &str = "/apis/networking.k8s.io/v1beta1/servicecidrs";
const SC: &str = "/apis/networking.k8s.io/v1/servicecidrs";
const BETA_IP: &str = "/apis/networking.k8s.io/v1beta1/ipaddresses";
const BETA_API: &str = "networking.k8s.io/v1beta1";
const APPLY: &str = "application/apply-patch+yaml";

/// The runtime config is process-wide; nextest runs each test in its own.
fn enabled() -> TestApiServer {
    apply_runtime_config(&[format!("{BETA_API}=true")]).unwrap();
    TestApiServer::new()
}

fn servicecidr(name: &str) -> Value {
    json!({"apiVersion": BETA_API, "kind": "ServiceCIDR",
           "metadata": {"name": name}, "spec": {"cidrs": ["10.200.0.0/24"]}})
}

/// The first chunk of a watch: the initial `ADDED` of an existing object.
async fn first_watch_event(api: &TestApiServer, uri: &str) -> Value {
    use futures::StreamExt;
    let response = api.respond("GET", uri, None, None).await;
    assert_eq!(response.status(), StatusCode::OK, "{uri}");
    let mut stream = response.into_body().into_data_stream();
    let chunk = tokio::time::timeout(std::time::Duration::from_secs(5), stream.next())
        .await
        .expect("watch event")
        .expect("stream open")
        .expect("chunk");
    let line = chunk.split(|b| *b == b'\n').next().unwrap();
    serde_json::from_slice(line).unwrap()
}

#[tokio::test]
async fn not_served_by_default() {
    apply_runtime_config(&[]).unwrap();
    let api = TestApiServer::new();
    for uri in [BETA, BETA_SC, BETA_IP] {
        assert_eq!(api.get(uri).await.0, StatusCode::NOT_FOUND, "{uri}");
    }
    let (status, group) = api.get(GROUP).await;
    assert_eq!(status, StatusCode::OK);
    assert!(!group.to_string().contains("v1beta1"), "{group}");
    let (_, index) = api.get("/openapi/v3").await;
    assert!(index["paths"]["apis/networking.k8s.io/v1beta1"].is_null());
}

#[tokio::test]
async fn discovery_lists_the_version_when_enabled() {
    let api = enabled();
    let (status, list) = api.get(BETA).await;
    assert_eq!(status, StatusCode::OK, "{list}");
    assert_eq!(list["groupVersion"], BETA_API);
    let names: Vec<&str> = list["resources"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        ["ipaddresses", "servicecidrs", "servicecidrs/status"]
    );

    let (_, group) = api.get(GROUP).await;
    assert!(group.to_string().contains(BETA_API), "{group}");
    assert_eq!(group["preferredVersion"]["version"], "v1", "{group}");
    let (_, groups) = api.get("/apis").await;
    assert!(groups.to_string().contains(BETA_API), "{groups}");

    let (_, index) = api.get("/openapi/v3").await;
    assert!(index["paths"]["apis/networking.k8s.io/v1beta1"].is_object());
    let (status, doc) = api.get("/openapi/v3/apis/networking.k8s.io/v1beta1").await;
    assert_eq!(status, StatusCode::OK);
    assert!(doc["components"]["schemas"]["io.k8s.api.networking.v1beta1.ServiceCIDR"].is_object());
}

/// One storage behind both versions: a write at v1beta1 is read at v1, and
/// every v1beta1 response is encoded as v1beta1.
#[tokio::test]
async fn servicecidr_round_trips_between_versions() {
    let api = enabled();
    let (status, created) = api.post(BETA_SC, &servicecidr("extra")).await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    assert_eq!(created["apiVersion"], BETA_API);

    let (_, v1) = api.get(&format!("{SC}/extra")).await;
    assert_eq!(v1["apiVersion"], "networking.k8s.io/v1", "{v1}");

    let item = format!("{BETA_SC}/extra");
    let (status, got) = api.get(&item).await;
    assert_eq!(status, StatusCode::OK, "{got}");
    assert_eq!(got["apiVersion"], BETA_API);

    let (_, list) = api.get(BETA_SC).await;
    assert_eq!(list["apiVersion"], BETA_API, "{list}");
    assert_eq!(list["kind"], "ServiceCIDRList");
    assert_eq!(list["items"][0]["apiVersion"], BETA_API, "{list}");

    let (status, patched) = api
        .patch(&item, &json!({"metadata": {"labels": {"a": "b"}}}))
        .await;
    assert_eq!(status, StatusCode::OK, "{patched}");
    assert_eq!(patched["apiVersion"], BETA_API);

    let mut update = patched.clone();
    update["metadata"]["labels"]["a"] = json!("c");
    let (status, updated) = api.put(&item, &update).await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(updated["apiVersion"], BETA_API);

    let (status, st) = api
        .patch(
            &format!("{item}/status"),
            &json!({"status": {"conditions": [{"type": "Ready", "status": "True",
                "lastTransitionTime": "2020-01-01T00:00:00Z", "reason": "R", "message": "m"}]}}),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{st}");
    assert_eq!(st["apiVersion"], BETA_API);
    let (_, st) = api.get(&format!("{item}/status")).await;
    assert_eq!(st["apiVersion"], BETA_API);
    assert_eq!(st["status"]["conditions"][0]["type"], "Ready", "{st}");

    for uri in [
        format!("{BETA_SC}?watch=true"),
        format!("{BETA}/watch/servicecidrs"),
    ] {
        let event = first_watch_event(&api, &uri).await;
        assert_eq!(event["object"]["apiVersion"], BETA_API, "{uri}: {event}");
    }

    let (status, out) = api.delete(&item).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(api.get(&item).await.0, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn apply_at_v1beta1_creates_and_updates() {
    let api = enabled();
    let uri = format!("{BETA_SC}/applied?fieldManager=m");
    for expected in [StatusCode::CREATED, StatusCode::OK] {
        let (status, out) = api
            .send("PATCH", &uri, Some(APPLY), Some(&servicecidr("applied")))
            .await;
        assert_eq!(status, expected, "{out}");
        assert_eq!(out["apiVersion"], BETA_API);
        assert_eq!(out["metadata"]["managedFields"][0]["apiVersion"], BETA_API);
    }
}

#[tokio::test]
async fn ipaddress_is_served() {
    let api = enabled();
    let ip = json!({"apiVersion": BETA_API, "kind": "IPAddress",
        "metadata": {"name": "10.200.0.7"},
        "spec": {"parentRef": {"group": "", "resource": "services",
            "namespace": "default", "name": "svc"}}});
    let (status, created) = api.post(BETA_IP, &ip).await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    assert_eq!(created["apiVersion"], BETA_API);
    let (_, got) = api.get(&format!("{BETA_IP}/10.200.0.7")).await;
    assert_eq!(got["apiVersion"], BETA_API, "{got}");
    let (_, v1) = api
        .get("/apis/networking.k8s.io/v1/ipaddresses/10.200.0.7")
        .await;
    assert_eq!(v1["apiVersion"], "networking.k8s.io/v1", "{v1}");
    let (_, list) = api.get(BETA_IP).await;
    assert_eq!(list["apiVersion"], BETA_API, "{list}");
    assert_eq!(list["items"][0]["apiVersion"], BETA_API, "{list}");
    let event = first_watch_event(&api, &format!("{BETA}/watch/ipaddresses")).await;
    assert_eq!(event["object"]["apiVersion"], BETA_API, "{event}");
    let (status, out) = api.delete(BETA_IP).await;
    assert_eq!(status, StatusCode::OK, "{out}");
}

/// What the version serves, as its `APIResourceList` names it.
async fn listed(api: &TestApiServer) -> Vec<String> {
    let (status, list) = api.get(BETA).await;
    assert_eq!(status, StatusCode::OK, "{list}");
    list["resources"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["name"].as_str().unwrap().to_string())
        .collect()
}

/// `v1beta1Storage` asks `ResourceEnabled` per resource
/// (storage_settings.go:110-134), so a resource setting beats its version's.
#[tokio::test]
async fn a_single_resource_can_be_disabled() {
    for (off, on) in [(BETA_IP, BETA_SC), (BETA_SC, BETA_IP)] {
        let resource = off.rsplit('/').next().unwrap();
        apply_runtime_config(&[format!("{BETA_API}=true,{BETA_API}/{resource}=false")]).unwrap();
        let api = TestApiServer::new();
        assert_eq!(api.get(off).await.0, StatusCode::NOT_FOUND, "{off}");
        assert_eq!(api.get(on).await.0, StatusCode::OK, "{on}");
        let names = listed(&api).await;
        assert!(!names.iter().any(|n| n.starts_with(resource)), "{names:?}");
    }
}

#[tokio::test]
async fn a_single_resource_can_be_enabled() {
    apply_runtime_config(&[format!("{BETA_API}/ipaddresses=true")]).unwrap();
    let api = TestApiServer::new();
    let (status, list) = api.get(BETA_IP).await;
    assert_eq!(status, StatusCode::OK, "{list}");
    assert_eq!(api.get(BETA_SC).await.0, StatusCode::NOT_FOUND);
    assert_eq!(listed(&api).await, ["ipaddresses"]);
    let (_, group) = api.get(GROUP).await;
    assert!(group.to_string().contains(BETA_API), "{group}");
    let (_, index) = api.get("/openapi/v3").await;
    assert!(index["paths"]["apis/networking.k8s.io/v1beta1"].is_object());
}

/// `NewRESTStorage` installs the version only when its storage map is not
/// empty (storage_settings.go `len(storageMap) > 0`).
#[tokio::test]
async fn the_version_goes_with_its_last_resource() {
    apply_runtime_config(&[format!(
        "{BETA_API}=true,{BETA_API}/ipaddresses=false,{BETA_API}/servicecidrs=false"
    )])
    .unwrap();
    let api = TestApiServer::new();
    assert_eq!(api.get(BETA).await.0, StatusCode::NOT_FOUND);
    let (_, group) = api.get(GROUP).await;
    assert!(!group.to_string().contains("v1beta1"), "{group}");
    let (_, _, _, aggregated) = api
        .send_full(
            "GET",
            "/apis",
            None,
            Some("application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList"),
            None,
        )
        .await;
    let networking = aggregated["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["metadata"]["name"] == "networking.k8s.io")
        .unwrap();
    assert!(!networking.to_string().contains("v1beta1"), "{networking}");
    let (_, index) = api.get("/openapi/v3").await;
    assert!(index["paths"]["apis/networking.k8s.io/v1beta1"].is_null());
}

//! `POST /api/v1/namespaces/{ns}/bindings`: the legacy `bindings` resource.
//!
//! Upstream: `LegacyBindingREST` (pkg/registry/core/pod/storage/storage.go:318-352)
//! is registered as `"bindings": podStorage.LegacyBinding`. It is a plain create
//! (`handlers.CreateResource`, no name in the URL) whose pod is the Binding's own
//! `metadata.name`, and it hands over to the same `BindingREST.Create` as
//! `pods/{name}/binding`.

use axum::http::StatusCode;
use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::{json, Value};

const NS: &str = "default";

async fn pod(api: &TestApiServer, name: &str) {
    let (code, body) = api
        .post(
            &format!("/api/v1/namespaces/{NS}/pods"),
            &json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": name},
                "spec": {"containers": [{"name": "c", "image": "nginx"}]}}),
        )
        .await;
    assert_eq!(code, StatusCode::CREATED, "{body}");
}

async fn bind(api: &TestApiServer, pod: &str, node: &str) -> (StatusCode, Value) {
    api.post(
        &format!("/api/v1/namespaces/{NS}/bindings"),
        &json!({"apiVersion": "v1", "kind": "Binding",
            "metadata": {"name": pod, "namespace": NS},
            "target": {"kind": "Node", "name": node}}),
    )
    .await
}

#[tokio::test]
async fn a_legacy_binding_binds_the_pod_named_in_the_object() {
    let api = TestApiServer::new();
    pod(&api, "legacy-bound").await;
    let (code, body) = bind(&api, "legacy-bound", "node-a").await;
    assert_eq!(code, StatusCode::CREATED, "{body}");
    assert_eq!(body["status"], "Success", "{body}");

    let (_, p) = api
        .get(&format!("/api/v1/namespaces/{NS}/pods/legacy-bound"))
        .await;
    assert_eq!(p["spec"]["nodeName"], "node-a", "{p}");
}

#[tokio::test]
async fn binding_an_already_bound_pod_through_the_legacy_resource_conflicts() {
    let api = TestApiServer::new();
    pod(&api, "legacy-twice").await;
    assert_eq!(
        bind(&api, "legacy-twice", "node-a").await.0,
        StatusCode::CREATED
    );
    // BindingREST.assignPod (storage.go:230-235): a bound pod is a Conflict.
    let (code, body) = bind(&api, "legacy-twice", "node-b").await;
    assert_eq!(code, StatusCode::CONFLICT, "{body}");
}

#[tokio::test]
async fn a_legacy_binding_of_a_missing_pod_is_not_found() {
    let api = TestApiServer::new();
    let (code, body) = bind(&api, "no-such-pod", "node-a").await;
    assert_eq!(code, StatusCode::NOT_FOUND, "{body}");
}

#[tokio::test]
async fn an_undecodable_legacy_binding_is_a_bad_request() {
    let api = TestApiServer::new();
    let (code, _, _b, body) = api
        .send_full(
            "POST",
            &format!("/api/v1/namespaces/{NS}/bindings"),
            Some("application/json"),
            None,
            Some(b"{not json".to_vec()),
        )
        .await;
    assert_eq!(code, StatusCode::BAD_REQUEST, "{body}");
}

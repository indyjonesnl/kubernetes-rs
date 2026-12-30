//! `createHandler` and `UpdateResource` build whatever type the body names
//! (`runtime/serializer/json/json.go:192-204`, `runtime/codec.go:84-97`) and
//! answer `transformDecodeError` (`endpoints/handlers/rest.go:245-256`) when it
//! is not in the scheme or does not convert into the endpoint's type.

use axum::http::StatusCode;
use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::{json, Value};

const CONFIGMAPS: &str = "/api/v1/namespaces/default/configmaps";

const LEGACY: &str = "pkg/api/legacyscheme/scheme.go:30";

fn assert_message(code: StatusCode, body: &Value, message: &str) {
    assert_eq!(code, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["message"], message, "{body}");
}

#[tokio::test]
async fn create_refuses_another_kind() {
    let state = TestApiServer::new();
    let cases = [
        (
            json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "a"}}),
            "Pod in version \"v1\" cannot be handled as a ConfigMap: \
             converting (v1.Pod) to (core.ConfigMap): unknown conversion"
                .to_string(),
        ),
        (
            json!({"kind": "Nope", "metadata": {"name": "a"}}),
            format!(
                "Nope in version \"v1\" cannot be handled as a ConfigMap: \
                 no kind \"Nope\" is registered for version \"v1\" in scheme \"{LEGACY}\""
            ),
        ),
        (
            json!({"apiVersion": "v2", "kind": "ConfigMap", "metadata": {"name": "a"}}),
            format!(
                "ConfigMap in version \"v2\" cannot be handled as a ConfigMap: \
                 no kind \"ConfigMap\" is registered for version \"v2\" in scheme \"{LEGACY}\""
            ),
        ),
    ];
    for (request, message) in cases {
        let (code, body) = state.post(CONFIGMAPS, &request).await;
        assert_message(code, &body, &message);
    }
}

#[tokio::test]
async fn update_refuses_another_kind() {
    let state = TestApiServer::new();
    let object = json!({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "a"}});
    let (code, body) = state.post(CONFIGMAPS, &object).await;
    assert_eq!(code, StatusCode::CREATED, "{body}");
    let (code, body) = state
        .put(
            &format!("{CONFIGMAPS}/a"),
            &json!({"apiVersion": "v1", "kind": "Secret", "metadata": {"name": "a"}}),
        )
        .await;
    assert_message(
        code,
        &body,
        "Secret in version \"v1\" cannot be handled as a ConfigMap: \
         converting (v1.Secret) to (core.ConfigMap): unknown conversion",
    );
}

/// The CustomResourceDefinition endpoint decodes with the apiextensions scheme.
#[tokio::test]
async fn a_crd_create_refuses_another_kind() {
    let state = TestApiServer::new();
    let (code, body) = state
        .post(
            "/apis/apiextensions.k8s.io/v1/customresourcedefinitions",
            &json!({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "a"}}),
        )
        .await;
    assert_message(
        code,
        &body,
        "ConfigMap in version \"v1\" cannot be handled as a CustomResourceDefinition: \
         no kind \"ConfigMap\" is registered for version \"v1\" in scheme \
         \"pkg/apiserver/apiserver.go:55\"",
    );
}

#[tokio::test]
async fn hand_written_decodes_refuse_another_kind() {
    let state = TestApiServer::new();
    let cases = [
        (
            "/apis/events.k8s.io/v1/namespaces/default/events",
            json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "a"}}),
            "Pod in version \"v1\" cannot be handled as a Event: \
             converting (v1.Pod) to (core.Event): unknown conversion",
        ),
        (
            "/api/v1/namespaces/default/pods/a/binding",
            json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "a"},
                   "target": {"kind": "Node", "name": "n"}}),
            "Pod in version \"v1\" cannot be handled as a Binding: \
             converting (v1.Pod) to (core.Binding): unknown conversion",
        ),
        (
            "/api/v1/namespaces/default/pods/a/eviction",
            json!({"apiVersion": "policy/v1", "kind": "Pod", "metadata": {"name": "a"}}),
            "Pod in version \"v1\" cannot be handled as a Eviction: \
             no kind \"Pod\" is registered for version \"policy/v1\" in scheme \
             \"pkg/api/legacyscheme/scheme.go:30\"",
        ),
    ];
    for (path, request, message) in cases {
        let (code, body) = state.post(path, &request).await;
        assert_message(code, &body, message);
    }
}

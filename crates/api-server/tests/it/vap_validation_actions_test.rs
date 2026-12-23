//! The `Warn` and `Deny` actions of a ValidatingAdmissionPolicyBinding reach
//! the HTTP response (`policy/validating/dispatcher.go:Dispatch`).

use axum::http::StatusCode;
use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::{json, Value};

const GROUP: &str = "/apis/admissionregistration.k8s.io/v1";
const CONFIGMAPS: &str = "/api/v1/namespaces/default/configmaps";

async fn post(api: &TestApiServer, uri: &str, body: Value) -> (StatusCode, Vec<String>, Value) {
    let (status, headers, _bytes, value) = api
        .send_with_headers(
            "POST",
            uri,
            &[("content-type", "application/json")],
            Some(serde_json::to_vec(&body).unwrap()),
        )
        .await;
    let warnings = headers
        .get_all("warning")
        .iter()
        .filter_map(|v| v.to_str().ok().map(str::to_string))
        .collect();
    (status, warnings, value)
}

async fn api_with_binding(action: &str) -> TestApiServer {
    let api = TestApiServer::builder().build();
    let (status, _, body) = post(
        &api,
        &format!("{GROUP}/validatingadmissionpolicies"),
        json!({"metadata": {"name": "p"}, "spec": {
            "matchConstraints": {"resourceRules": [{
                "apiGroups": [""], "apiVersions": ["v1"],
                "operations": ["CREATE"], "resources": ["configmaps"]}]},
            "validations": [{"expression": "false", "message": "nope"}]}}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let (status, _, body) = post(
        &api,
        &format!("{GROUP}/validatingadmissionpolicybindings"),
        json!({"metadata": {"name": "b"},
               "spec": {"policyName": "p", "validationActions": [action]}}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    api
}

#[tokio::test]
async fn warn_action_adds_a_warning_header() {
    let api = api_with_binding("Warn").await;
    let (status, warnings, body) = post(&api, CONFIGMAPS, json!({"metadata": {"name": "c"}})).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert!(
        warnings.iter().any(|w| w.contains(
            "Validation failed for ValidatingAdmissionPolicy 'p' with binding 'b': nope"
        )),
        "{warnings:?}"
    );
}

#[tokio::test]
async fn deny_action_is_a_forbidden_status() {
    let api = api_with_binding("Deny").await;
    let (status, _, body) = post(&api, CONFIGMAPS, json!({"metadata": {"name": "c"}})).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(
        body["message"],
        "configmaps \"c\" is forbidden: ValidatingAdmissionPolicy 'p' with binding 'b' denied request: nope"
    );
    assert_eq!(body["reason"], "Invalid");
}

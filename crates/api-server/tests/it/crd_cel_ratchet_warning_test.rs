//! A ratcheted `x-kubernetes-validations` error is returned as a warning
//! (apiextensions-apiserver/pkg/apiserver/schema/cel/validation.go:466-472,
//! `warning.AddWarning`).

use axum::http::StatusCode;
use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::{json, Value};

const CRDS: &str = "/apis/apiextensions.k8s.io/v1/customresourcedefinitions";
const WIDGETS: &str = "/apis/example.com/v1/namespaces/default/widgets";

fn crd(rules: Value) -> Value {
    json!({"apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition",
        "metadata": {"name": "widgets.example.com"},
        "spec": {"group": "example.com", "scope": "Namespaced",
            "names": {"plural": "widgets", "singular": "widget", "kind": "Widget"},
            "versions": [{"name": "v1", "served": true, "storage": true,
                "schema": {"openAPIV3Schema": {"type": "object", "properties": {
                    "spec": {"type": "object",
                        "properties": {"size": {"type": "integer"}},
                        "x-kubernetes-validations": rules}}}}}]}})
}

fn widget(name: &str) -> Value {
    json!({"apiVersion": "example.com/v1", "kind": "Widget",
        "metadata": {"name": name}, "spec": {"size": 5}})
}

#[tokio::test]
async fn a_ratcheted_cel_error_is_a_warning() {
    let s = TestApiServer::new();
    let (status, body) = s.post(CRDS, &crd(json!([]))).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    s.wait_crd_established("widgets.example.com").await;
    let (status, body) = s.post(WIDGETS, &widget("old")).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    // Tighten the rules under the stored object.
    let rules = json!([{"rule": "self.size < 3", "message": "too big"}]);
    let uri = format!("{CRDS}/widgets.example.com");
    let (_, stored) = s.get(&uri).await;
    let mut tightened = crd(rules);
    tightened["metadata"]["resourceVersion"] = stored["metadata"]["resourceVersion"].clone();
    let (status, body) = s.put(&uri, &tightened).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = s.post(WIDGETS, &widget("new")).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");

    // An update that leaves `spec` alone is admitted, with the error as a
    // warning.
    let (_, mut old) = s.get(&format!("{WIDGETS}/old")).await;
    old["metadata"]["labels"] = json!({"a": "b"});
    let (status, headers, _, body) = s
        .send_full(
            "PUT",
            &format!("{WIDGETS}/old"),
            Some("application/json"),
            None,
            Some(serde_json::to_vec(&old).unwrap()),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let warnings: Vec<&str> = headers
        .get_all("warning")
        .iter()
        .map(|v| v.to_str().unwrap())
        .collect();
    assert!(
        warnings
            .iter()
            .any(|w| w.starts_with("299 - ") && w.contains("too big")),
        "{warnings:?}"
    );
}

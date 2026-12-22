//! `TokenRequest.metadata.uid` against the ServiceAccount's UID
//! (`pkg/registry/core/serviceaccount/storage/token.go:108-131`,
//! `TokenRequestServiceAccountUIDValidation`, Beta, on by default).

use kubernetes_rs_common::feature_gates::{self, Feature};
use kubernetes_rs_storage::{build_key, Storage};
use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::{json, Value};

async fn server() -> TestApiServer {
    let s = TestApiServer::new();
    s.storage
        .create(
            &build_key("serviceaccounts", Some("ns"), "sa"),
            &json!({"apiVersion": "v1", "kind": "ServiceAccount",
                    "metadata": {"name": "sa", "namespace": "ns", "uid": "sa-uid"}}),
        )
        .await
        .unwrap();
    s
}

async fn request(s: &TestApiServer, metadata: Value) -> (u16, axum::http::HeaderMap, Value) {
    let body = json!({
        "apiVersion": "authentication.k8s.io/v1", "kind": "TokenRequest",
        "metadata": metadata,
        "spec": {"audiences": ["https://kubernetes.default.svc"]},
    });
    let (st, headers, _, v) = s
        .send_with_headers(
            "POST",
            "/api/v1/namespaces/ns/serviceaccounts/sa/token",
            &[("content-type", "application/json")],
            Some(serde_json::to_vec(&body).unwrap()),
        )
        .await;
    (st.as_u16(), headers, v)
}

/// A request UID that is not the ServiceAccount's is a 409 with
/// `NewConflict(GroupResource{Group: gvk.Group, Resource: gvk.Kind}, name, err)`.
#[tokio::test]
async fn a_uid_that_is_not_the_service_accounts_is_a_conflict() {
    let s = server().await;
    let (st, _, v) = request(&s, json!({"uid": "other-uid"})).await;
    assert_eq!(st, 409, "{v}");
    assert_eq!(v["reason"], "Conflict");
    assert_eq!(
        v["message"],
        "Operation cannot be fulfilled on TokenRequest.authentication.k8s.io \"sa\": the UID in the token request (other-uid) does not match the UID of the service account (sa-uid)"
    );
    assert_eq!(v["details"]["kind"], "TokenRequest");
    assert_eq!(v["details"]["group"], "authentication.k8s.io");
    assert_eq!(v["details"]["name"], "sa");
}

/// The matching UID is accepted, and an unset one is filled in from the
/// ServiceAccount (`token.go:127-128`), so the response carries it.
#[tokio::test]
async fn a_matching_or_unset_uid_is_accepted_and_defaulted() {
    let s = server().await;
    let (st, _, v) = request(&s, json!({"uid": "sa-uid"})).await;
    assert_eq!(st, 201, "{v}");
    assert_eq!(v["metadata"]["uid"], "sa-uid");

    let (st, _, v) = request(&s, json!({})).await;
    assert_eq!(st, 201, "{v}");
    assert_eq!(v["metadata"]["uid"], "sa-uid");
}

/// A body name that is not the URL's is a 422 naming `metadata.name`, before
/// the ServiceAccount lookup (`token.go:90-93`).
#[tokio::test]
async fn a_name_that_is_not_the_urls_is_invalid() {
    let s = server().await;
    let (st, _, v) = request(&s, json!({"name": "other"})).await;
    assert_eq!(st, 422, "{v}");
    assert_eq!(v["reason"], "Invalid");
    assert_eq!(
        v["message"],
        "TokenRequest.authentication.k8s.io \"sa\" is invalid: metadata.name: Invalid value: \"other\": must match the service account name if specified"
    );
}

/// A body namespace that is not the URL's never reaches `TokenREST.Create`:
/// the create handler rejects it first (`rest/meta.go:47-67`).
#[tokio::test]
async fn a_namespace_that_is_not_the_urls_is_a_bad_request() {
    let s = server().await;
    let (st, _, v) = request(&s, json!({"namespace": "other"})).await;
    assert_eq!(st, 400, "{v}");
    assert_eq!(
        v["message"],
        "the namespace of the provided object does not match the namespace sent on the request"
    );
}

/// Gate off: no Conflict, a warning on the response instead
/// (`token.go:129-131`), and the token is still issued.
#[tokio::test]
async fn with_the_gate_off_a_mismatch_only_warns() {
    let _gate =
        feature_gates::with_feature(Feature::TokenRequestServiceAccountUIDValidation, false);
    let s = server().await;
    let (st, headers, v) = request(&s, json!({"uid": "other-uid"})).await;
    assert_eq!(st, 201, "{v}");
    assert!(v["status"]["token"].is_string(), "{v}");
    let warnings: Vec<&str> = headers
        .get_all(axum::http::header::WARNING)
        .iter()
        .filter_map(|w| w.to_str().ok())
        .collect();
    assert!(
        warnings.iter().any(|w| w.contains(
            "the UID in the token request (other-uid) does not match the UID of the service account (sa-uid) but TokenRequestServiceAccountUIDValidation is not enabled"
        )),
        "{warnings:?}"
    );
}

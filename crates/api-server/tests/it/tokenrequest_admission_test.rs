//! Admission of a `serviceaccounts/token` create: `createHandler`
//! (apiserver/pkg/endpoints/handlers/create.go) runs the mutating chain and
//! `TokenREST.Create` (pkg/registry/core/serviceaccount/storage/token.go)
//! calls `createValidation`, so webhooks on the subresource see the request.

use axum::http::StatusCode;
use kubernetes_rs_common::admission::{
    AdmissionReview, AdmissionReviewResponse, PatchOp, PatchOperation,
};
use kubernetes_rs_storage::{build_key, Storage};
use kubernetes_rs_test_support::harness::TestApiServer;
use kubernetes_rs_test_support::mock_http::*;
use serde_json::{json, Value};

/// A webhook answering every review with `answer(request)`.
fn webhook(
    answer: impl Fn(String, Value) -> AdmissionReviewResponse + Clone + Send + Sync + 'static,
) -> String {
    let route = mock_post(move |review: AdmissionReview| {
        let request = review.request.expect("request");
        let object = serde_json::to_value(&request.object).unwrap();
        reply_json(&AdmissionReview {
            api_version: "admission.k8s.io/v1".to_string(),
            kind: "AdmissionReview".to_string(),
            request: None,
            response: Some(answer(request.uid, object)),
        })
    });
    let addr = serve_graceful(route, std::future::pending::<()>());
    format!("http://{addr}")
}

/// Stored directly: API validation requires an https URL.
async fn install(state: &TestApiServer, plural: &str, kind: &str, url: &str) {
    let config = json!({
        "apiVersion": "admissionregistration.k8s.io/v1", "kind": kind,
        "metadata": {"name": "token"},
        "webhooks": [{
            "name": "token.example.com",
            "clientConfig": {"url": url},
            "rules": [{"operations": ["CREATE"], "apiGroups": [""], "apiVersions": ["v1"],
                       "resources": ["serviceaccounts/token"]}],
            "sideEffects": "None",
            "admissionReviewVersions": ["v1"]
        }]
    });
    state
        .storage
        .create(&build_key(plural, None, "token"), &config)
        .await
        .unwrap();
}

async fn request_token(state: &TestApiServer) -> (StatusCode, Value) {
    let (code, body) = state
        .post(
            "/api/v1/namespaces/default/serviceaccounts",
            &json!({"apiVersion": "v1", "kind": "ServiceAccount", "metadata": {"name": "sa"}}),
        )
        .await;
    assert_eq!(code, StatusCode::CREATED, "{body}");
    state
        .post(
            "/api/v1/namespaces/default/serviceaccounts/sa/token",
            &json!({"apiVersion": "authentication.k8s.io/v1", "kind": "TokenRequest", "spec": {},
                    "status": {"token": "client-sent", "expirationTimestamp": null}}),
        )
        .await
}

#[tokio::test]
async fn a_validating_webhook_can_refuse_a_token_request() {
    let state = TestApiServer::new();
    let url = webhook(|uid, _| AdmissionReviewResponse::deny(uid, "no tokens here".to_string()));
    install(
        &state,
        "validatingwebhookconfigurations",
        "ValidatingWebhookConfiguration",
        &url,
    )
    .await;
    let (code, body) = request_token(&state).await;
    assert!(code.is_client_error(), "{code} {body}");
    assert!(
        body["message"]
            .as_str()
            .unwrap_or_default()
            .contains("no tokens here"),
        "{body}"
    );
}

#[tokio::test]
async fn a_mutating_webhook_changes_the_token_request() {
    let state = TestApiServer::new();
    let url = webhook(|uid, _| {
        AdmissionReviewResponse::allow_with_patch(
            uid,
            vec![PatchOperation {
                op: PatchOp::Replace,
                path: "/spec/expirationSeconds".to_string(),
                value: Some(json!(700)),
                from: None,
            }],
        )
    });
    install(
        &state,
        "mutatingwebhookconfigurations",
        "MutatingWebhookConfiguration",
        &url,
    )
    .await;
    let before = chrono::Utc::now().timestamp();
    let (code, body) = request_token(&state).await;
    assert_eq!(code, StatusCode::CREATED, "{body}");
    let expires = chrono::DateTime::parse_from_rfc3339(
        body["status"]["expirationTimestamp"].as_str().unwrap(),
    )
    .unwrap()
    .timestamp();
    assert!((expires - before - 700).abs() <= 5, "{body}");
}

/// `TokenREST.Create` compares the body's name and namespace with the URL's
/// after mutating admission, so a webhook cannot move the request.
#[tokio::test]
async fn a_mutating_webhook_cannot_change_the_name_or_namespace() {
    for field in ["name", "namespace"] {
        let state = TestApiServer::new();
        let url = webhook(move |uid, _| {
            AdmissionReviewResponse::allow_with_patch(
                uid,
                vec![PatchOperation {
                    op: PatchOp::Add,
                    path: format!("/metadata/{field}"),
                    value: Some(json!("other")),
                    from: None,
                }],
            )
        });
        install(
            &state,
            "mutatingwebhookconfigurations",
            "MutatingWebhookConfiguration",
            &url,
        )
        .await;
        let (code, body) = request_token(&state).await;
        assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
        assert_eq!(
            body["details"]["causes"][0]["field"],
            format!("metadata.{field}"),
            "{body}"
        );
    }
}

/// A server whose API audiences are its issuer.
fn server_with_audiences() -> TestApiServer {
    use kubernetes_rs_common::auth::{ServiceAccountOptions, TokenManager};
    let fixture = |n: &str| {
        format!(
            "{}/../common/tests/fixtures/sa/{n}",
            env!("CARGO_MANIFEST_DIR")
        )
    };
    let tm = TokenManager::new(b"admission-secret")
        .with_service_account_options(&ServiceAccountOptions {
            key_files: vec![fixture("rsa.pub")],
            signing_key_file: Some(fixture("rsa-pkcs1.key")),
            issuers: vec!["https://issuer.example".to_string()],
            ..Default::default()
        })
        .unwrap();
    TestApiServer::builder().token_manager(tm).build()
}

/// The validating chain sees the object after `TokenREST.Create` defaulted its
/// audiences and UID, set the creation timestamp and cleared the status.
#[tokio::test]
async fn validating_admission_sees_the_defaulted_request() {
    let state = server_with_audiences();
    let url = webhook(|uid, object| {
        AdmissionReviewResponse::deny(
            uid,
            format!(
                "saw {} {} {} {}",
                object["spec"]["audiences"],
                !object["metadata"]["uid"]
                    .as_str()
                    .unwrap_or_default()
                    .is_empty(),
                object["metadata"]["creationTimestamp"].is_string(),
                object["status"]["token"]
            ),
        )
    });
    install(
        &state,
        "validatingwebhookconfigurations",
        "ValidatingWebhookConfiguration",
        &url,
    )
    .await;
    let (_, body) = request_token(&state).await;
    assert!(
        body["message"]
            .as_str()
            .unwrap_or_default()
            .contains(r#"saw ["https://issuer.example"] true true null"#),
        "{body}"
    );
}

/// The response is a copy of the request `TokenREST.Create` defaulted.
#[tokio::test]
async fn the_response_carries_the_defaulted_audiences() {
    let state = server_with_audiences();
    let (code, body) = request_token(&state).await;
    assert_eq!(code, StatusCode::CREATED, "{body}");
    assert_eq!(
        body["spec"]["audiences"],
        json!(["https://issuer.example"]),
        "{body}"
    );
    assert_ne!(body["status"]["token"], "client-sent", "{body}");
}

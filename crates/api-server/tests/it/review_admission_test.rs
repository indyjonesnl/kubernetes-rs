//! Admission of the review creates: `createHandler`
//! (apiserver/pkg/endpoints/handlers/create.go) runs the mutating chain and
//! each review's `REST.Create` calls `createValidation`, so webhooks see them.
//! Admission policies do not (pkg/kubeapiserver/admission/exclusion).

use axum::body::Body;
use axum::http::{Request, StatusCode};
use kubernetes_rs_common::admission::{
    AdmissionReview, AdmissionReviewResponse, PatchOp, PatchOperation,
};
use kubernetes_rs_storage::{build_key, Storage};
use kubernetes_rs_test_support::harness::TestApiServer;
use kubernetes_rs_test_support::mock_http::*;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use tower::ServiceExt;

/// A webhook answering every review with `answer(uid)`.
fn webhook(
    answer: impl Fn(String) -> AdmissionReviewResponse + Clone + Send + Sync + 'static,
) -> String {
    let route = mock_post(move |review: AdmissionReview| {
        let request = review.request.expect("request");
        reply_json(&AdmissionReview {
            api_version: "admission.k8s.io/v1".to_string(),
            kind: "AdmissionReview".to_string(),
            request: None,
            response: Some(answer(request.uid)),
        })
    });
    let addr = serve_graceful(route, std::future::pending::<()>());
    format!("http://{addr}")
}

/// Stored directly: API validation requires an https URL.
async fn install(state: &TestApiServer, plural: &str, kind: &str, url: &str) {
    let config = json!({
        "apiVersion": "admissionregistration.k8s.io/v1", "kind": kind,
        "metadata": {"name": "reviews"},
        "webhooks": [{
            "name": "reviews.example.com",
            "clientConfig": {"url": url},
            "rules": [{"operations": ["CREATE"],
                       "apiGroups": ["authentication.k8s.io", "authorization.k8s.io"],
                       "apiVersions": ["v1"], "resources": ["*"]}],
            "sideEffects": "None",
            "admissionReviewVersions": ["v1"]
        }]
    });
    state
        .storage
        .create(&build_key(plural, None, "reviews"), &config)
        .await
        .unwrap();
}

/// Every review create, with a body its `REST.Create` accepts.
fn reviews() -> [(&'static str, Value); 6] {
    let attributes = json!({"verb": "get", "resource": "pods", "namespace": "default"});
    let authz = "/apis/authorization.k8s.io/v1";
    let authn = "/apis/authentication.k8s.io/v1";
    let body = |group: &str, kind: &str, spec: Value| json!({"apiVersion": format!("{group}.k8s.io/v1"), "kind": kind, "spec": spec});
    let uri = |base: &str, path: &str| -> &'static str { format!("{base}/{path}").leak() };
    [
        (
            uri(authn, "tokenreviews"),
            body("authentication", "TokenReview", json!({"token": "t"})),
        ),
        (
            uri(authn, "selfsubjectreviews"),
            json!({"apiVersion": "authentication.k8s.io/v1", "kind": "SelfSubjectReview"}),
        ),
        (
            uri(authz, "subjectaccessreviews"),
            body(
                "authorization",
                "SubjectAccessReview",
                json!({"user": "u", "resourceAttributes": attributes}),
            ),
        ),
        (
            uri(authz, "selfsubjectaccessreviews"),
            body(
                "authorization",
                "SelfSubjectAccessReview",
                json!({"resourceAttributes": attributes}),
            ),
        ),
        (
            uri(authz, "namespaces/default/localsubjectaccessreviews"),
            body(
                "authorization",
                "LocalSubjectAccessReview",
                json!({"user": "u", "resourceAttributes": attributes}),
            ),
        ),
        (
            uri(authz, "selfsubjectrulesreviews"),
            body(
                "authorization",
                "SelfSubjectRulesReview",
                json!({"namespace": "default"}),
            ),
        ),
    ]
}

#[tokio::test]
async fn a_validating_webhook_can_refuse_every_review() {
    let state = TestApiServer::new();
    let url = webhook(|uid| AdmissionReviewResponse::deny(uid, "no reviews here".to_string()));
    install(
        &state,
        "validatingwebhookconfigurations",
        "ValidatingWebhookConfiguration",
        &url,
    )
    .await;
    for (uri, review) in reviews() {
        let (code, body) = state.post(uri, &review).await;
        assert!(code.is_client_error(), "{uri}: {code} {body}");
        assert!(
            body["message"]
                .as_str()
                .unwrap_or_default()
                .contains("no reviews here"),
            "{uri}: {body}"
        );
    }
}

/// The mutating chain runs ahead of `REST.Create`, which then checks and
/// answers what the webhook left. `SelfSubjectReview` and
/// `SelfSubjectRulesReview` answer with a new object.
#[tokio::test]
async fn a_mutating_webhook_sees_every_review() {
    let state = TestApiServer::new();
    let url = webhook(|uid| {
        AdmissionReviewResponse::allow_with_patch(
            uid,
            vec![PatchOperation {
                op: PatchOp::Add,
                path: "/metadata/annotations".to_string(),
                value: Some(json!({"seen": "yes"})),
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
    for (uri, review) in reviews() {
        let (code, body) = state.post(uri, &review).await;
        let kind = review["kind"].as_str().unwrap();
        match kind {
            // `ValidateSubjectAccessReview` and friends: metadata must be empty.
            "SubjectAccessReview" | "SelfSubjectAccessReview" | "LocalSubjectAccessReview" => {
                assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{uri}: {body}");
            }
            "TokenReview" => {
                assert_eq!(code, StatusCode::CREATED, "{uri}: {body}");
                assert_eq!(body["metadata"]["annotations"]["seen"], "yes", "{body}");
                // create.go:199: the field manager records the creator.
                assert_eq!(
                    body["metadata"]["managedFields"][0]["operation"], "Update",
                    "{body}"
                );
            }
            _ => {
                assert_eq!(code, StatusCode::CREATED, "{uri}: {body}");
                assert!(body["metadata"]["annotations"].is_null(), "{body}");
            }
        }
    }
}

/// `exclusion.Excluded()`: a catch-all policy that denies everything leaves
/// the reviews and the admission configuration itself alone.
#[tokio::test]
async fn a_catch_all_validating_policy_does_not_see_reviews() {
    let state = TestApiServer::new();
    let policy = json!({
        "apiVersion": "admissionregistration.k8s.io/v1",
        "kind": "ValidatingAdmissionPolicy",
        "metadata": {"name": "deny-all"},
        "spec": {
            "failurePolicy": "Fail",
            "matchConstraints": {"resourceRules": [{
                "operations": ["CREATE"], "apiGroups": ["*"],
                "apiVersions": ["*"], "resources": ["*"]
            }]},
            "validations": [{"expression": "false", "message": "denied by deny-all"}]
        }
    });
    let binding = json!({
        "apiVersion": "admissionregistration.k8s.io/v1",
        "kind": "ValidatingAdmissionPolicyBinding",
        "metadata": {"name": "deny-all"},
        "spec": {"policyName": "deny-all", "validationActions": ["Deny"]}
    });
    for (plural, object) in [
        ("validatingadmissionpolicies", &policy),
        ("validatingadmissionpolicybindings", &binding),
    ] {
        state
            .storage
            .create(&build_key(plural, None, "deny-all"), object)
            .await
            .unwrap();
    }

    // The policy is live.
    let (code, body) = state
        .post(
            "/api/v1/namespaces/default/configmaps",
            &json!({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "c"}}),
        )
        .await;
    assert!(code.is_client_error(), "{code} {body}");

    for (uri, review) in reviews() {
        let (code, body) = state.post(uri, &review).await;
        assert_eq!(code, StatusCode::CREATED, "{uri}: {body}");
    }

    let mut other = binding.clone();
    other["metadata"]["name"] = json!("other");
    let (code, body) = state
        .post(
            "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings",
            &other,
        )
        .await;
    assert_eq!(code, StatusCode::CREATED, "{body}");
}

/// `managedFieldsValidatingAdmissionController`: the webhook is sent the
/// creator's entry, and an invalid `managedFields` it writes is put back.
#[tokio::test]
async fn a_webhook_cannot_leave_managed_fields_invalid() {
    let state = TestApiServer::new();
    let url = webhook(|uid| {
        // `test`-free `replace`: it fails unless the entry is already there.
        AdmissionReviewResponse::allow_with_patch(
            uid,
            vec![PatchOperation {
                op: PatchOp::Replace,
                path: "/metadata/managedFields/0/operation".to_string(),
                value: Some(json!("Bogus")),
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
    let (uri, review) = reviews()[0].clone();
    let (code, body) = state.post(&format!("{uri}?fieldManager=me"), &review).await;
    assert_eq!(code, StatusCode::CREATED, "{body}");
    let entry = &body["metadata"]["managedFields"][0];
    assert_eq!(entry["manager"], "me", "{body}");
    assert_eq!(entry["operation"], "Update", "{body}");
}

/// The decode honours `fieldValidation` and the request's `apiVersion`
/// (create.go:116-148).
#[tokio::test]
async fn a_review_is_decoded_like_any_create() {
    let state = TestApiServer::new();
    for (uri, mut review) in reviews() {
        review["bogus"] = json!(1);
        let (code, body) = state
            .post(&format!("{uri}?fieldValidation=Strict"), &review)
            .await;
        assert_eq!(code, StatusCode::BAD_REQUEST, "{uri}: {body}");
        let (code, body) = state.post(uri, &review).await;
        assert_eq!(code, StatusCode::CREATED, "{uri}: {body}");

        review["apiVersion"] = json!("v2");
        let (code, body) = state.post(uri, &review).await;
        assert_eq!(code, StatusCode::BAD_REQUEST, "{uri}: {body}");
    }
}

/// `createHandler` takes `request.name` from the decoded object
/// (create.go:151-154), before the mutating chain can rename it.
#[tokio::test]
async fn a_review_is_admitted_under_the_decoded_name() {
    let state = TestApiServer::new();
    let rename = webhook(|uid| {
        AdmissionReviewResponse::allow_with_patch(
            uid,
            vec![PatchOperation {
                op: PatchOp::Replace,
                path: "/metadata/name".to_string(),
                value: Some(json!("renamed")),
                from: None,
            }],
        )
    });
    install(
        &state,
        "mutatingwebhookconfigurations",
        "MutatingWebhookConfiguration",
        &rename,
    )
    .await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let record = {
        let seen = seen.clone();
        mock_post(move |review: AdmissionReview| {
            let request = review.request.expect("request");
            seen.lock().unwrap().push(request.name);
            reply_json(&AdmissionReview {
                api_version: "admission.k8s.io/v1".to_string(),
                kind: "AdmissionReview".to_string(),
                request: None,
                response: Some(AdmissionReviewResponse::allow(request.uid)),
            })
        })
    };
    let addr = serve_graceful(record, std::future::pending::<()>());
    install(
        &state,
        "validatingwebhookconfigurations",
        "ValidatingWebhookConfiguration",
        &format!("http://{addr}"),
    )
    .await;

    let (uri, mut review) = reviews()[0].clone();
    review["metadata"] = json!({"name": "asked"});
    let (code, body) = state.post(uri, &review).await;
    assert_eq!(code, StatusCode::CREATED, "{body}");
    assert_eq!(body["metadata"]["name"], "renamed", "{body}");
    assert_eq!(*seen.lock().unwrap(), ["asked"]);
}

/// `fieldValidation=Warn`, the default, answers with a `Warning` header
/// (`addStrictDecodingWarnings`, create.go:133-135).
#[tokio::test]
async fn a_review_warns_about_an_unknown_field() {
    let state = TestApiServer::new();
    for (uri, mut review) in reviews() {
        review["bogus"] = json!(1);
        let request = Request::post(format!("{uri}?fieldValidation=Warn"))
            .header("content-type", "application/json")
            .body(Body::from(review.to_string()))
            .unwrap();
        let response = state.router.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::CREATED, "{uri}");
        let warnings: Vec<_> = response
            .headers()
            .get_all("warning")
            .iter()
            .map(|v| v.to_str().unwrap())
            .collect();
        assert_eq!(warnings, [r#"299 - "unknown field \"bogus\"""#], "{uri}");
    }
}

/// The body's own `apiVersion` and `kind` pick the type the decoder builds
/// (runtime/serializer/json/json.go:192-204), which the review must be able to
/// take (`transformDecodeError`, handlers/rest.go:245-256).
#[tokio::test]
async fn a_review_refuses_another_kind() {
    let state = TestApiServer::new();
    let (uri, review) = reviews()
        .into_iter()
        .find(|(uri, _)| uri.ends_with("/tokenreviews"))
        .expect("tokenreviews");
    let scheme = r#"in scheme "pkg/api/legacyscheme/scheme.go:30""#;
    for (api_version, kind, message) in [
        (
            "authentication.k8s.io/v1",
            "SubjectAccessReview",
            format!(
                r#"SubjectAccessReview in version "v1" cannot be handled as a TokenReview: no kind "SubjectAccessReview" is registered for version "authentication.k8s.io/v1" {scheme}"#
            ),
        ),
        (
            "authentication.k8s.io/v1",
            "SelfSubjectReview",
            r#"SelfSubjectReview in version "v1" cannot be handled as a TokenReview: converting (v1.SelfSubjectReview) to (authentication.TokenReview): unknown conversion"#.to_string(),
        ),
        (
            "v1",
            "Pod",
            r#"Pod in version "v1" cannot be handled as a TokenReview: converting (v1.Pod) to (authentication.TokenReview): unknown conversion"#.to_string(),
        ),
        (
            "authentication.k8s.io/v2",
            "TokenReview",
            format!(
                r#"TokenReview in version "v2" cannot be handled as a TokenReview: no kind "TokenReview" is registered for version "authentication.k8s.io/v2" {scheme}"#
            ),
        ),
        (
            "authentication.k8s.io/v1beta1",
            "TokenReview",
            "the API version in the data (authentication.k8s.io/v1beta1) does not match the expected API version (authentication.k8s.io/v1)".to_string(),
        ),
    ] {
        let mut review = review.clone();
        review["apiVersion"] = json!(api_version);
        review["kind"] = json!(kind);
        let (code, body) = state.post(uri, &review).await;
        assert_eq!(code, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(body["message"], message, "{body}");
    }

    let mut review = review;
    review["apiVersion"] = json!("");
    review["kind"] = json!("");
    let (code, body) = state.post(uri, &review).await;
    assert_eq!(code, StatusCode::CREATED, "{body}");
    assert_eq!(body["kind"], "TokenReview", "{body}");
}

//! A `serviceaccounts/token` create goes through `createHandler`
//! (apiserver/pkg/endpoints/handlers/create.go): decoding with
//! `fieldValidation`, the scope's kind as the default GVK, and
//! `FieldManager.UpdateNoErrors`.

use axum::http::StatusCode;
use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::{json, Value};

const TOKEN: &str = "/api/v1/namespaces/default/serviceaccounts/sa/token";

async fn server() -> TestApiServer {
    let state = TestApiServer::new();
    let (code, body) = state
        .post(
            "/api/v1/namespaces/default/serviceaccounts",
            &json!({"apiVersion": "v1", "kind": "ServiceAccount", "metadata": {"name": "sa"}}),
        )
        .await;
    assert_eq!(code, StatusCode::CREATED, "{body}");
    state
}

fn request() -> Value {
    json!({"apiVersion": "authentication.k8s.io/v1", "kind": "TokenRequest",
           "spec": {"bogus": 1}})
}

#[tokio::test]
async fn strict_field_validation_rejects_an_unknown_field() {
    let state = server().await;
    let (code, body) = state
        .post(&format!("{TOKEN}?fieldValidation=Strict"), &request())
        .await;
    assert_eq!(code, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(
        body["message"], r#"strict decoding error: unknown field "spec.bogus""#,
        "{body}"
    );
}

#[tokio::test]
async fn an_unknown_field_is_warned_about_by_default() {
    let state = server().await;
    let (code, headers, _, body) = state
        .send_with_headers(
            "POST",
            TOKEN,
            &[("content-type", "application/json")],
            Some(request().to_string().into_bytes()),
        )
        .await;
    assert_eq!(code, StatusCode::CREATED, "{body}");
    let warnings: Vec<&str> = headers
        .get_all("warning")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .collect();
    assert!(
        warnings.iter().any(|w| w.contains("spec.bogus")),
        "{warnings:?}"
    );
}

#[tokio::test]
async fn an_omitted_type_meta_takes_the_endpoints() {
    let state = server().await;
    for body in [
        json!({"spec": {}}),
        json!({"apiVersion": "", "kind": "", "spec": {}}),
    ] {
        let (code, body) = state.post(TOKEN, &body).await;
        assert_eq!(code, StatusCode::CREATED, "{body}");
        assert_eq!(body["apiVersion"], "authentication.k8s.io/v1", "{body}");
        assert_eq!(body["kind"], "TokenRequest", "{body}");
    }
}

#[tokio::test]
async fn another_kind_is_a_bad_request() {
    let state = server().await;
    let cases = [
        (
            "TokenReview",
            "converting (v1.TokenReview) to (authentication.TokenRequest): unknown conversion",
        ),
        (
            "Nope",
            "no kind \"Nope\" is registered for version \"authentication.k8s.io/v1\" in scheme \"pkg/api/legacyscheme/scheme.go:30\"",
        ),
    ];
    for (kind, cause) in cases {
        let (code, body) = state.post(TOKEN, &json!({"kind": kind, "spec": {}})).await;
        assert_eq!(code, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(
            body["message"],
            format!("{kind} in version \"v1\" cannot be handled as a TokenRequest: {cause}"),
            "{body}"
        );
    }
}

/// What `legacyscheme.Scheme` creates fails to convert; anything else is not
/// registered, served or not.
#[tokio::test]
async fn the_scheme_decides_what_is_registered() {
    let state = server().await;
    let cases = [
        ("storage.k8s.io/v1", "StorageClass", Some("v1.StorageClass")),
        ("apps/v1beta1", "Deployment", Some("v1beta1.Deployment")),
        ("apps/v1beta1", "WatchEvent", Some("v1.WatchEvent")),
        ("batch/v1", "DeleteOptions", Some("v1.DeleteOptions")),
        ("example.com/v1", "Status", Some("v1.Status")),
        ("apiextensions.k8s.io/v1", "CustomResourceDefinition", None),
        ("example.com/v1", "WatchEvent", None),
    ];
    for (api_version, kind, go_type) in cases {
        let body = json!({"apiVersion": api_version, "kind": kind});
        let (code, body) = state.post(TOKEN, &body).await;
        assert_eq!(code, StatusCode::BAD_REQUEST, "{body}");
        let version = api_version.rsplit('/').next().unwrap();
        let cause = match go_type {
            Some(t) => format!("converting ({t}) to (authentication.TokenRequest): unknown conversion"),
            None => format!(
                "no kind \"{kind}\" is registered for version \"{api_version}\" in scheme \"pkg/api/legacyscheme/scheme.go:30\""
            ),
        };
        assert_eq!(
            body["message"],
            format!("{kind} in version \"{version}\" cannot be handled as a TokenRequest: {cause}"),
            "{body}"
        );
    }
}

/// The review creates share the decode's check.
#[tokio::test]
async fn a_review_create_knows_the_meta_kinds() {
    let state = server().await;
    let (code, body) = state
        .post(
            "/apis/authentication.k8s.io/v1/tokenreviews",
            &json!({"apiVersion": "apps/v1", "kind": "WatchEvent"}),
        )
        .await;
    assert_eq!(code, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(
        body["message"],
        "WatchEvent in version \"v1\" cannot be handled as a TokenReview: converting (v1.WatchEvent) to (authentication.TokenReview): unknown conversion",
        "{body}"
    );
}

#[tokio::test]
async fn a_duplicated_key_is_warned_about_and_merged() {
    let state = server().await;
    let (code, _, body) = state
        .send_bytes(
            "POST",
            TOKEN,
            Some("application/json"),
            Some(br#"{"spec": {"audiences": ["a"]}, "spec": {"expirationSeconds": 700}}"#.to_vec()),
        )
        .await;
    assert_eq!(code, StatusCode::CREATED, "{body}");
    assert_eq!(body["spec"]["audiences"], json!(["a"]), "{body}");
    assert_eq!(body["spec"]["expirationSeconds"], 700, "{body}");
}

/// A `k8s\0` envelope (`runtime.Unknown`: typeMeta = 1, raw = 2) with no
/// TypeMeta, around a `TokenRequest{spec: {audiences: ["a"]}}`.
#[tokio::test]
async fn a_protobuf_body_is_decoded() {
    let state = server().await;
    let raw = [0x12, 0x03, 0x0a, 0x01, b'a'];
    let mut envelope = b"k8s\0\x12\x05".to_vec();
    envelope.extend(raw);
    let (code, _, body) = state
        .send_bytes(
            "POST",
            TOKEN,
            Some("application/vnd.kubernetes.protobuf"),
            Some(envelope),
        )
        .await;
    assert_eq!(code, StatusCode::CREATED, "{body}");
    assert_eq!(body["spec"]["audiences"], json!(["a"]), "{body}");
}

#[tokio::test]
async fn another_api_version_is_a_bad_request() {
    let state = server().await;
    let (code, body) = state
        .post(
            TOKEN,
            &json!({"apiVersion": "authentication.k8s.io/v1beta1", "kind": "TokenRequest",
                    "spec": {}}),
        )
        .await;
    assert_eq!(code, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(
        body["message"],
        "TokenRequest in version \"v1beta1\" cannot be handled as a TokenRequest: no kind \"TokenRequest\" is registered for version \"authentication.k8s.io/v1beta1\" in scheme \"pkg/api/legacyscheme/scheme.go:30\"",
        "{body}"
    );
}

#[tokio::test]
async fn an_undecodable_body_is_a_bad_request() {
    let state = server().await;
    let (code, _, body) = state
        .send_bytes("POST", TOKEN, Some("application/json"), Some(b"{".to_vec()))
        .await;
    assert_eq!(code, StatusCode::BAD_REQUEST, "{body}");
}

#[tokio::test]
async fn the_request_object_records_its_field_manager() {
    let state = server().await;
    let (code, body) = state
        .post(
            &format!("{TOKEN}?fieldManager=me"),
            &json!({"apiVersion": "authentication.k8s.io/v1", "kind": "TokenRequest",
                    "spec": {"audiences": ["a"]}}),
        )
        .await;
    assert_eq!(code, StatusCode::CREATED, "{body}");
    let entry = &body["metadata"]["managedFields"][0];
    assert_eq!(entry["manager"], "me", "{body}");
    assert_eq!(entry["operation"], "Update", "{body}");
    assert_eq!(entry["subresource"], "token", "{body}");
    assert!(entry["fieldsV1"]["f:spec"].is_object(), "{body}");
}

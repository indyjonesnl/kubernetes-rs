//! `application/yaml` responses: `NegotiateOutputMediaType`
//! (negotiation/negotiate.go:51-63) picks the YAML serializer for every object
//! a resource or discovery endpoint writes, and that serializer is
//! `yaml.JSONToYAML` over the JSON encoding (serializer/json/json.go:225-237).

use axum::{
    body::{to_bytes, Body},
    http::{header, Request, StatusCode},
    middleware::from_fn,
    response::{IntoResponse, Response},
    routing::{get, post},
    Router,
};
use kubernetes_rs_middleware::normalize_content_type_middleware;
use kubernetes_rs_middleware::pretty::ProxiedResponse;
use tower::ServiceExt;

const JSON: &str = r#"{"apiVersion":"v1","kind":"ConfigMapList","items":[{"data":{"a":"1"}}]}"#;

fn json_response(status: StatusCode) -> Response {
    (status, [(header::CONTENT_TYPE, "application/json")], JSON).into_response()
}

fn app() -> Router {
    let ok = get(|| async { json_response(StatusCode::OK) });
    Router::new()
        .route("/api/v1/configmaps", ok.clone())
        .route("/apis", ok.clone())
        .route("/version", ok)
        .route(
            "/api/v1/namespaces/default/configmaps",
            post(|| async { json_response(StatusCode::CREATED) }),
        )
        .route(
            "/api/v1/namespaces/default/services/s/proxy",
            get(|| async {
                let mut resp = json_response(StatusCode::OK);
                resp.extensions_mut().insert(ProxiedResponse);
                resp
            }),
        )
        .layer(from_fn(normalize_content_type_middleware))
}

async fn send(method: &str, uri: &str, accept: &str) -> (StatusCode, String, String) {
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::ACCEPT, accept)
        .body(Body::empty())
        .unwrap();
    let resp = app().oneshot(req).await.unwrap();
    let status = resp.status();
    let content_type = resp.headers()[header::CONTENT_TYPE]
        .to_str()
        .unwrap()
        .to_string();
    let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    (
        status,
        content_type,
        String::from_utf8(bytes.to_vec()).unwrap(),
    )
}

#[tokio::test]
async fn a_negotiated_yaml_clause_gets_yaml() {
    for (method, uri, accept, want) in [
        (
            "GET",
            "/api/v1/configmaps",
            "application/yaml",
            StatusCode::OK,
        ),
        ("GET", "/apis", "application/yaml", StatusCode::OK),
        (
            "POST",
            "/api/v1/namespaces/default/configmaps",
            "application/yaml",
            StatusCode::CREATED,
        ),
        (
            "GET",
            "/api/v1/configmaps",
            "application/yaml, application/vnd.kubernetes.protobuf",
            StatusCode::OK,
        ),
    ] {
        let (status, content_type, body) = send(method, uri, accept).await;
        assert_eq!(status, want, "{method} {uri} {accept}");
        assert_eq!(content_type, "application/yaml", "{method} {uri} {accept}");
        assert!(body.starts_with("apiVersion: v1\n"), "{body}");
        let got: serde_json::Value = serde_yaml::from_str(&body).unwrap();
        let sent: serde_json::Value = serde_json::from_str(JSON).unwrap();
        assert_eq!(got, sent);
    }
}

#[tokio::test]
async fn other_clauses_and_non_serializer_responses_stay_json() {
    for (uri, accept) in [
        ("/api/v1/configmaps", "*/*"),
        ("/api/v1/configmaps", "application/json, application/yaml"),
        // `/version` is `WriteRawJSON` (server/routes/version.go).
        ("/version", "application/yaml"),
        // A proxied body is the backend's.
        (
            "/api/v1/namespaces/default/services/s/proxy",
            "application/yaml",
        ),
    ] {
        let (_, content_type, body) = send("GET", uri, accept).await;
        assert_eq!(content_type, "application/json", "{uri} {accept}");
        assert_eq!(body, JSON, "{uri} {accept}");
    }
}

/// YAML has no stream serializer (`NegotiateOutputMediaTypeStream`,
/// negotiate.go:66-71).
#[tokio::test]
async fn a_yaml_watch_is_not_acceptable() {
    for accept in ["application/yaml", "application/yaml;stream=watch"] {
        let (status, _, body) = send("GET", "/api/v1/configmaps?watch=true", accept).await;
        assert_eq!(status, StatusCode::NOT_ACCEPTABLE, "{accept}");
        assert!(body.contains("application/json;stream=watch"), "{body}");
    }
}

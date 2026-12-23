//! `json.MarshalIndent` output for `?pretty=true`
//! (negotiation/negotiate.go:59-61, serializer/json/json.go:240-246), and the
//! responses that are never re-serialized.

use axum::{
    body::{to_bytes, Body},
    http::{header, Request},
    middleware::from_fn,
    response::IntoResponse,
    routing::get,
    Router,
};
use kubernetes_rs_middleware::pretty::{pretty_response_middleware, ProxiedResponse};
use tower::ServiceExt;

const COMPACT: &str = r#"{"b":[1,2.50,{}],"a":{"s":"x\"{,:[","e":[]}}"#;

async fn object() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "application/json")],
        format!("{COMPACT}\n"),
    )
}

async fn get_body(app: Router, uri: &str, accept: &str) -> String {
    let req = Request::builder()
        .uri(uri)
        .header(header::ACCEPT, accept)
        .body(Body::empty())
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    String::from_utf8(bytes.to_vec()).unwrap()
}

fn app() -> Router {
    Router::new()
        .route("/o", get(object))
        .route("/api/v1/pods", get(object))
        .route("/apis", get(object))
        .layer(from_fn(pretty_response_middleware))
}

#[tokio::test]
async fn indents_like_marshal_indent() {
    let want = r#"{
  "b": [
    1,
    2.50,
    {}
  ],
  "a": {
    "s": "x\"{,:[",
    "e": []
  }
}"#;
    assert_eq!(get_body(app(), "/o?pretty=true", "").await, want);
    assert_eq!(
        get_body(app(), "/o", "application/json;pretty=1").await,
        want
    );
}

/// The stub always answers JSON, as some of our paths do for a YAML client;
/// only a negotiated JSON serializer may be made pretty.
#[tokio::test]
async fn non_json_serializers_are_never_pretty() {
    for accept in [
        "application/yaml",
        "application/yaml;pretty=1",
        "application/vnd.kubernetes.protobuf;pretty=1",
    ] {
        assert_eq!(
            get_body(app(), "/o?pretty=true", accept).await,
            format!("{COMPACT}\n"),
            "{accept}"
        );
    }
}

/// `mediaType.Pretty` comes from the clause accepted under the endpoint's own
/// restrictions (negotiate.go:59), which allow `as=Table`.
#[tokio::test]
async fn pretty_on_a_table_clause_counts() {
    let table = "application/json;as=Table;v=v1;g=meta.k8s.io";
    let got = get_body(app(), "/api/v1/pods", &format!("{table};pretty=1")).await;
    assert!(got.starts_with("{\n  \""), "{got}");
    for accept in [
        table.to_string(),
        format!("{table};pretty=0"),
        "application/yaml;as=Table;v=v1;g=meta.k8s.io;pretty=1".to_string(),
    ] {
        let got = get_body(app(), "/api/v1/pods", &accept).await;
        assert_eq!(got, format!("{COMPACT}\n"), "{accept}");
    }
}

/// Only a resource endpoint has a table convertor
/// (`AllowsMediaTypeTransform`, rest.go): elsewhere the clause is refused and
/// the next one is accepted, with its own `pretty`.
#[tokio::test]
async fn a_table_clause_is_refused_outside_resources() {
    let accept = "application/json;as=Table;v=v1;g=meta.k8s.io;pretty=1,application/json";
    let got = get_body(app(), "/apis", accept).await;
    assert_eq!(got, format!("{COMPACT}\n"));
}

#[tokio::test]
async fn proxied_bodies_are_left_alone() {
    let app = Router::new()
        .route("/o", get(object))
        .layer(axum::middleware::map_response(
            |mut r: axum::response::Response| async move {
                r.extensions_mut().insert(ProxiedResponse);
                r
            },
        ))
        .layer(from_fn(pretty_response_middleware));
    assert_eq!(
        get_body(app, "/o?pretty=true", "").await,
        format!("{COMPACT}\n")
    );
}

/// Custom resources have no protobuf serializer (`StandardSerializers`,
/// customresource_handler.go): a JSON answer comes from the JSON clause.
#[tokio::test]
async fn a_refused_protobuf_clause_does_not_decide() {
    let accept = "application/vnd.kubernetes.protobuf, application/json;pretty=1";
    let got = get_body(app(), "/api/v1/pods", accept).await;
    assert!(got.starts_with("{\n  \""), "{got}");
}

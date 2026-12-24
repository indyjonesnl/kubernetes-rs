//! `transformResponseObject` (apiserver/pkg/endpoints/handlers/response.go:314)
//! converts every object response with the handler's status code, so a create
//! (201, handlers/create.go:235) honours `as=` like a get does.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::routing::post;
use axum::Router;
use kubernetes_rs_middleware::normalize_content_type_middleware;
use tower::ServiceExt;

async fn create(uri: &str, accept: &str) -> (StatusCode, serde_json::Value) {
    let app = Router::new()
        .route(
            "/api/v1/namespaces/default/configmaps",
            post(|| async {
                (
                    StatusCode::CREATED,
                    axum::Json(serde_json::json!({
                        "kind": "ConfigMap",
                        "apiVersion": "v1",
                        "metadata": {"name": "a", "namespace": "default"},
                    })),
                )
            }),
        )
        .layer(axum::middleware::from_fn(normalize_content_type_middleware));
    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(uri)
                .header("accept", accept)
                .header("content-type", "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

const URI: &str = "/api/v1/namespaces/default/configmaps";

#[tokio::test]
async fn a_created_object_is_returned_as_a_table() {
    let (status, body) = create(URI, "application/json;as=Table;v=v1;g=meta.k8s.io").await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(body["kind"], "Table");
    assert_eq!(body["rows"][0]["cells"][0], "a");
}

#[tokio::test]
async fn a_created_object_is_returned_as_partial_object_metadata() {
    let (status, body) = create(
        URI,
        "application/json;as=PartialObjectMetadata;v=v1;g=meta.k8s.io",
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(body["kind"], "PartialObjectMetadata");
    assert_eq!(body["metadata"]["name"], "a");
}

/// `optionsForTransform` (response.go:280-298) runs for a create too.
#[tokio::test]
async fn invalid_include_object_on_a_create_is_a_bad_request() {
    let (status, body) = create(
        &format!("{URI}?includeObject=Bogus"),
        "application/json;as=Table;v=v1;g=meta.k8s.io",
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["reason"], "BadRequest");
}

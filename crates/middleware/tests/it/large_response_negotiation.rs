//! A negotiated re-encoding has no response size limit: upstream's
//! `transformObject` (endpoints/handlers/response.go) and `SerializeObject`
//! (responsewriters/writers.go) encode a result of any size.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::Router;
use kubernetes_rs_middleware::normalize_content_type_middleware;
use kubernetes_rs_middleware::response::NativeProtoOptIn;
use tower::ServiceExt;

/// Larger than the 10 MiB the middleware used to stop at.
const PAYLOAD: usize = 11 * 1024 * 1024;

async fn negotiate(accept: &str) -> (StatusCode, String, usize) {
    let app = Router::new()
        .route(
            "/api/v1/configmaps",
            get(|| async {
                let mut resp = axum::Json(serde_json::json!({
                    "kind": "ConfigMapList",
                    "apiVersion": "v1",
                    "metadata": {},
                    "items": [{
                        "kind": "ConfigMap",
                        "apiVersion": "v1",
                        "metadata": {"name": "big", "annotations": {"a": "x".repeat(PAYLOAD)}},
                    }],
                }))
                .into_response();
                resp.extensions_mut().insert(NativeProtoOptIn::from_body());
                resp
            }),
        )
        .layer(axum::middleware::from_fn(normalize_content_type_middleware));
    let resp = app
        .oneshot(
            Request::builder()
                .uri("/api/v1/configmaps")
                .header("accept", accept)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let content_type = resp.headers()["content-type"].to_str().unwrap().to_string();
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, content_type, body.len())
}

fn enable_cbor() {
    kubernetes_rs_common::feature_gates::set_from_map(&[(
        "CBORServingAndStorage".to_string(),
        true,
    )])
    .unwrap();
}

#[tokio::test]
async fn large_list_is_encoded_in_every_negotiated_form() {
    enable_cbor();
    for accept in [
        "application/cbor",
        "application/vnd.kubernetes.protobuf",
        "application/json;as=Table;v=v1;g=meta.k8s.io",
        "application/json;as=PartialObjectMetadataList;v=v1;g=meta.k8s.io",
    ] {
        let (status, content_type, len) = negotiate(accept).await;
        assert_eq!(status, StatusCode::OK, "{accept}");
        assert_eq!(content_type, accept, "{accept}");
        assert!(len > PAYLOAD, "{accept}: {len}");
    }
}

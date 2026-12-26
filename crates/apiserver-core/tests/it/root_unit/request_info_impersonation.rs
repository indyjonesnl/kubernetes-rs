//! The `RequestInfo` filter hands constrained impersonation the attributes of
//! the request (`filters.GetAuthorizerAttributes`, which
//! `WithConstrainedImpersonation` calls,
//! `filters/impersonation/constrained_impersonation.go:67`).

use axum::{body::Body, http::Request, middleware::from_fn, routing::get, Extension, Router};
use kubernetes_rs_apiserver_core::request_scope::request_info_middleware;
use kubernetes_rs_middleware::impersonation::RequestedAttributes;
use tower::ServiceExt;

async fn attributes(impersonate: bool) -> String {
    let app = Router::new()
        .route(
            "/api/v1/namespaces/ns/pods/p",
            get(|a: Option<Extension<RequestedAttributes>>| async move {
                a.map(|Extension(RequestedAttributes(a))| {
                    format!("{} {} {:?} {:?}", a.verb, a.resource, a.namespace, a.name)
                })
                .unwrap_or_default()
            }),
        )
        .layer(from_fn(request_info_middleware));
    let mut req = Request::get("/api/v1/namespaces/ns/pods/p");
    if impersonate {
        req = req.header("Impersonate-User", "bob");
    }
    let resp = app.oneshot(req.body(Body::empty()).unwrap()).await.unwrap();
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    String::from_utf8(body.to_vec()).unwrap()
}

#[tokio::test]
async fn an_impersonating_request_carries_its_attributes() {
    assert_eq!(attributes(true).await, "get pods Some(\"ns\") Some(\"p\")");
    assert_eq!(attributes(false).await, "");
}

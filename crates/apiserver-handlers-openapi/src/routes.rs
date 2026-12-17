//! Route table for the OpenAPI handlers: the `/openapi/v2` and `/openapi/v3` routes the router used to register
//! itself (#5497). `api-server` merges it into the public router, so the layers applied after the merge (the
//! `Cache-Control` default, request metrics) still cover every route.

use axum::{middleware as axum_middleware, routing::get, Router};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use std::sync::Arc;

/// The OpenAPI routes, not yet layered with state.
pub fn routes() -> Router<Arc<ApiServerState>> {
    Router::new()
        .route("/openapi/v2", get(crate::openapi::get_swagger_spec))
        // `specProxier.register` wraps both handlers in
        // `metrics.InstrumentHandlerFunc` (subresource `openapi/v3` and
        // `openapi/v3/`).
        .route(
            "/openapi/v3",
            get(crate::openapi::get_openapi_spec).layer(axum_middleware::from_fn(|req, next| {
                kubernetes_rs_apiserver_core::apiserver_request_metrics::instrument_handler_func(
                    "openapi/v3",
                    req,
                    next,
                )
            })),
        )
        .route(
            "/openapi/v3/*path",
            get(crate::openapi::get_openapi_spec_path).layer(axum_middleware::from_fn(
                |req, next| {
                    kubernetes_rs_apiserver_core::apiserver_request_metrics::instrument_handler_func(
                        "openapi/v3/",
                        req,
                        next,
                    )
                },
            )),
        )
}

//! The `/metrics/slis` route.
//!
//! Port of `SLIMetricsWithReset.Install`
//! (`staging/src/k8s.io/component-base/metrics/prometheus/slis/routes.go`)
//! and `HandlerWithReset` (`component-base/metrics/http.go:77-87`,
//! release-1.35): `DELETE` resets the health metrics, anything else serves
//! the registry.

use axum::http::{header, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use axum::Router;
use prometheus::{Encoder, TextEncoder};

pub const SLIS_PATH: &str = "/metrics/slis";

/// `SLIMetricsWithReset`: `DELETE` resets, anything else serves the registry.
pub async fn serve_with_reset(method: Method) -> Response {
    if method == Method::DELETE {
        kubernetes_rs_common::slis::reset();
        return "metrics reset\n".into_response();
    }
    serve().await
}

/// `SLIMetrics`: the registry, for any method.
pub async fn serve() -> Response {
    let mut buf = Vec::new();
    let encoder = TextEncoder::new();
    let families = kubernetes_rs_common::slis::registry().gather();
    let families = kubernetes_rs_common::metrics_options::enabled_families(&families);
    match encoder.encode(&families, &mut buf) {
        Ok(()) => (
            [(header::CONTENT_TYPE, encoder.format_type().to_string())],
            buf,
        )
            .into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

pub fn install(router: Router) -> Router {
    router.route(SLIS_PATH, any(serve_with_reset))
}

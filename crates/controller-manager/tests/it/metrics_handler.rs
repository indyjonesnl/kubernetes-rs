//! The controller-manager's `/metrics` is `legacyregistry.HandlerWithReset()`
//! (component-base/metrics/http.go; `routes.MetricsWithReset`).

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use kubernetes_rs_controller_manager::controllers::{metrics_handler, podgc_metrics};
use tower::ServiceExt;

async fn request(method: &str, headers: &[(&str, &str)]) -> axum::response::Response {
    let mut request = Request::builder().method(method).uri("/metrics");
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    Router::new()
        .route("/metrics", metrics_handler())
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap()
}

async fn text(response: axum::response::Response) -> String {
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    String::from_utf8_lossy(&bytes).into_owned()
}

#[tokio::test]
async fn the_scrape_negotiates_format_and_compression() {
    podgc_metrics::inc_deleting_pods("", "terminated");

    let plain = request("GET", &[]).await;
    assert_eq!(plain.status(), StatusCode::OK);
    assert!(plain.headers()["content-type"]
        .to_str()
        .unwrap()
        .starts_with("text/plain; version=0.0.4"));
    assert!(plain.headers().contains_key("process-start-time-unix"));
    assert!(text(plain).await.contains("force_delete_pods_total"));

    let gzip = request("GET", &[("accept-encoding", "gzip")]).await;
    assert_eq!(gzip.headers()["content-encoding"], "gzip");

    let protobuf = request(
        "GET",
        &[(
            "accept",
            "application/vnd.google.protobuf; proto=io.prometheus.client.MetricFamily; encoding=delimited",
        )],
    )
    .await;
    assert!(protobuf.headers()["content-type"]
        .to_str()
        .unwrap()
        .starts_with("application/vnd.google.protobuf"));
}

#[tokio::test]
async fn delete_resets_the_labelled_series() {
    podgc_metrics::inc_deleting_pods("", "terminated");
    let response = request("DELETE", &[]).await;
    assert_eq!(text(response).await, "metrics reset\n");
    assert_eq!(podgc_metrics::deleting_pods("", "terminated"), 0);
}

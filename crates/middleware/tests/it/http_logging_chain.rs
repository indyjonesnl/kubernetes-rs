//! Integration tests for the HTTP logging layer in the secure-serving chain.
//!
//! Upstream: `staging/src/k8s.io/apiserver/pkg/server/filters/wrap.go:62-64`
//! (`WithHTTPLogging`) between panic recovery and cache control in
//! `build_handler_chain_with_timeout`.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::middleware::from_fn;
use axum::routing::get;
use axum::Router;
use futures::FutureExt;
use http_body_util::BodyExt;
use kubernetes_rs_middleware::secure_serving::filters::build_handler_chain;
use kubernetes_rs_middleware::secure_serving::http_logging::{
    http_logging_middleware, AuditID, HttpLogRecord, SrcIP,
};
use tower::ServiceExt;

fn app_with_handler(router: Router) -> Router {
    build_handler_chain(router, None, None)
}

#[tokio::test]
async fn chain_attaches_http_log_record_to_response() {
    let app = app_with_handler(Router::new().route("/pods", get(|| async { "ok" })));
    let resp = app
        .oneshot(
            Request::get("/pods?watch=true")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let record = resp
        .extensions()
        .get::<HttpLogRecord>()
        .expect("a record must be attached")
        .clone();
    assert_eq!(record.verb, "WATCH", "watch=true must normalize to WATCH");
    assert_eq!(record.uri, "/pods?watch=true");
    assert_eq!(record.status, 200);
    assert!(record.status_stack.is_none());
    assert_eq!(record.user_agent, "");
}

#[tokio::test]
async fn chain_records_status_and_stack_on_error_status() {
    let app = app_with_handler(Router::new().route(
        "/fail",
        get(|| async { (StatusCode::INTERNAL_SERVER_ERROR, "boom") }),
    ));
    let resp = app
        .oneshot(Request::get("/fail").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let record = resp.extensions().get::<HttpLogRecord>().expect("record");
    assert_eq!(record.status, 500);
    assert!(
        record.status_stack.is_some(),
        "an error status must carry the stacktrace"
    );
    let line = record.render();
    assert!(
        line.contains("statusStack="),
        "line must render the stack: {line}"
    );
    assert!(!line.contains('\n'), "render must be single-line: {line}");
}

#[tokio::test]
async fn chain_records_404_status_without_stack() {
    let app = app_with_handler(Router::new().route("/nope", get(|| async { "ok" })));
    let resp = app
        .oneshot(Request::get("/missing").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    let record = resp.extensions().get::<HttpLogRecord>().expect("record");
    assert_eq!(record.status, 404);
    assert!(
        record.status_stack.is_none(),
        "404 must not carry a stacktrace by default"
    );
}

#[tokio::test]
async fn chain_truncates_audit_id_and_reads_src_ip() {
    let app = app_with_handler(Router::new().route("/", get(|| async { "ok" })));
    let mut req = Request::get("/").body(Body::empty()).unwrap();
    req.extensions_mut().insert(AuditID("a".repeat(100)));
    req.extensions_mut()
        .insert(SrcIP("203.0.113.9:443".to_string()));
    let resp = app.oneshot(req).await.unwrap();
    let record = resp.extensions().get::<HttpLogRecord>().expect("record");
    assert_eq!(record.audit_id.len(), 64);
    assert_eq!(record.audit_id, "a".repeat(64));
    assert_eq!(record.src_ip, "203.0.113.9:443");
}

#[tokio::test]
async fn chain_recovers_handler_panic_without_record() {
    let app = app_with_handler(Router::new().route(
        "/panic",
        get(|| async {
            panic!("boom");
        }),
    ));
    let resp = app
        .oneshot(Request::get("/panic").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert!(
        resp.extensions().get::<HttpLogRecord>().is_none(),
        "a panicking handler is unwound past http_logging; no record is emitted"
    );
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let text = String::from_utf8_lossy(&body);
    assert!(
        text.contains("This request caused apiserver to panic"),
        "body must mention the panic: {text}"
    );
}

#[tokio::test]
async fn double_wrapped_requests_panic() {
    // Two `http_logging` layers over the same router must panic like upstream's
    // `multiple WithLogging calls!` (httplog_test.go TestWithLogging).
    let app = Router::new()
        .route("/", get(|| async { "ok" }))
        .layer(from_fn(http_logging_middleware))
        .layer(from_fn(http_logging_middleware));
    let result =
        std::panic::AssertUnwindSafe(app.oneshot(Request::get("/").body(Body::empty()).unwrap()))
            .catch_unwind()
            .await;
    assert!(result.is_err(), "double-wrapped logging must panic");
}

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
use std::sync::{Arc, Mutex};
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
    // The stack is only captured when TRACE logging is enabled.
    let (_cap, _guard) = capture_logs();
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

/// With TRACE disabled (no subscriber) the backtrace is not captured, but the
/// record and status are still attached.
#[tokio::test]
async fn chain_skips_stack_capture_when_trace_disabled() {
    let app = app_with_handler(Router::new().route(
        "/fail",
        get(|| async { (StatusCode::INTERNAL_SERVER_ERROR, "boom") }),
    ));
    let resp = app
        .oneshot(Request::get("/fail").body(Body::empty()).unwrap())
        .await
        .unwrap();
    let record = resp.extensions().get::<HttpLogRecord>().expect("record");
    assert_eq!(record.status, 500);
    assert!(record.status_stack.is_none());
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

/// A `tracing` writer that collects what the subscriber prints.
#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Captured {
    type Writer = Captured;
    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

fn capture_logs() -> (Captured, tracing::subscriber::DefaultGuard) {
    let cap = Captured::default();
    let sub = tracing_subscriber::fmt()
        .with_writer(cap.clone())
        .with_max_level(tracing::Level::TRACE)
        .with_ansi(false)
        .finish();
    (cap, tracing::subscriber::set_default(sub))
}

fn logged(cap: &Captured) -> String {
    String::from_utf8_lossy(&cap.0.lock().unwrap()).into_owned()
}

/// Upstream's `defer rl.Log()` (httplog.go:130-136) runs while a panic unwinds,
/// BEFORE `WithPanicRecovery` catches it: the request is logged with `resp=0`
/// (no status was recorded, so no stack), then recovery answers 500.
#[tokio::test]
async fn chain_logs_request_when_handler_panics() {
    let (cap, _guard) = capture_logs();
    let app = app_with_handler(Router::new().route(
        "/panic",
        get(|| async {
            panic!("boom");
        }),
    ));
    let resp = app
        .oneshot(
            Request::get("/panic?watch=true")
                .header("user-agent", "panic-test/1.0")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    // Panic recovery still produces the 500 and the panic body.
    assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert!(
        resp.extensions().get::<HttpLogRecord>().is_none(),
        "there is no response to attach a record to on the panic path"
    );
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let text = String::from_utf8_lossy(&body);
    assert!(
        text.contains("This request caused apiserver to panic"),
        "body must mention the panic: {text}"
    );
    // ... and the http_logging line was still emitted, with resp=0 and no stack.
    let out = logged(&cap);
    let line = out
        .lines()
        .find(|l| l.contains("HTTP verb="))
        .unwrap_or_else(|| panic!("no HTTP log line emitted; got: {out}"));
    assert!(line.contains("verb=WATCH"), "{line}");
    assert!(line.contains("URI=/panic?watch=true"), "{line}");
    assert!(line.contains("userAgent=panic-test/1.0"), "{line}");
    assert!(line.contains("resp=0"), "{line}");
    assert!(
        !line.contains("statusStack="),
        "no status was recorded, so no stack: {line}"
    );
}

/// The ordering with the panic: the log line is emitted exactly once.
#[tokio::test]
async fn chain_logs_panicking_request_exactly_once() {
    let (cap, _guard) = capture_logs();
    let app = app_with_handler(Router::new().route(
        "/panic",
        get(|| async {
            panic!("boom");
        }),
    ));
    let _ = app
        .oneshot(Request::get("/panic").body(Body::empty()).unwrap())
        .await
        .unwrap();
    let n = logged(&cap)
        .lines()
        .filter(|l| l.contains("HTTP verb="))
        .count();
    assert_eq!(n, 1, "one record per request");
}

/// The successful path logs exactly one line too (guard is disarmed).
#[tokio::test]
async fn chain_logs_successful_request_exactly_once() {
    let (cap, _guard) = capture_logs();
    let app = app_with_handler(Router::new().route("/ok", get(|| async { "ok" })));
    let resp = app
        .oneshot(Request::get("/ok").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let out = logged(&cap);
    let lines: Vec<_> = out.lines().filter(|l| l.contains("HTTP verb=")).collect();
    assert_eq!(lines.len(), 1, "{out}");
    assert!(lines[0].contains("resp=200"), "{}", lines[0]);
}

/// No RequestInfo: `HEAD` is not canonicalized to `GET` (metrics.go:669-681).
#[tokio::test]
async fn chain_keeps_head_verb_without_request_info() {
    let app = app_with_handler(Router::new().route("/pods", get(|| async { "ok" })));
    let resp = app
        .oneshot(Request::head("/pods").body(Body::empty()).unwrap())
        .await
        .unwrap();
    let record = resp.extensions().get::<HttpLogRecord>().expect("record");
    assert_eq!(record.verb, "HEAD");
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

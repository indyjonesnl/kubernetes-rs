//! `WithRequestDeadline` (endpoints/filters/request_deadline_test.go:
//! TestParseTimeout, TestWithRequestDeadline, TestWithRequestDeadlineWith
//! RequestTimesOut) and `WithTimeoutForNonLongRunningRequests` (server/filters/
//! timeout_test.go: TestTimeout) in the component handler chain.

use axum::body::Body;
use axum::extract::Request;
use axum::http::StatusCode;
use axum::middleware::from_fn;
use axum::response::Response;
use axum::routing::get;
use axum::Router;
use http_body_util::BodyExt;
use kubernetes_rs_common::cancellation::{current_request_cancellation, ContextError};
use kubernetes_rs_middleware::request_timeout::{
    parse_timeout, request_timeout_middleware, RequestDeadline, RequestTimeoutConfig,
    INVALID_TIMEOUT_IN_URL,
};
use kubernetes_rs_middleware::secure_serving::server_filters::RequestInfoView;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tower::ServiceExt;

const MAX: Duration = Duration::from_secs(60);

fn cfg(long_running: bool, max: Duration) -> Arc<RequestTimeoutConfig> {
    Arc::new(RequestTimeoutConfig {
        request_info: Arc::new(|req: &Request| {
            Some(RequestInfoView {
                verb: "get".into(),
                is_resource_request: true,
                subresource: String::new(),
                path: req.uri().path().to_string(),
            })
        }),
        long_running: Arc::new(move |_, _| long_running),
        request_timeout: max,
    })
}

fn router(h: Router, cfg: Arc<RequestTimeoutConfig>) -> Router {
    h.layer(from_fn(move |req, next| {
        request_timeout_middleware(cfg.clone(), req, next)
    }))
}

fn get_req(uri: &str) -> axum::http::Request<Body> {
    axum::http::Request::builder()
        .uri(uri)
        .body(Body::empty())
        .unwrap()
}

#[test]
fn component_timeout_parse_timeout() {
    assert_eq!(parse_timeout(Some("timeout=")), Ok(None));
    assert_eq!(parse_timeout(None), Ok(None));
    assert_eq!(
        parse_timeout(Some("timeout=10s")),
        Ok(Some(Duration::from_secs(10)))
    );
    assert_eq!(parse_timeout(Some("timeout=0s")), Ok(Some(Duration::ZERO)));
    let err = parse_timeout(Some("timeout=foo")).unwrap_err();
    assert!(err.contains(INVALID_TIMEOUT_IN_URL), "{err}");
}

#[tokio::test]
async fn component_timeout_request_deadline_cases() {
    // (url, long running, handler calls, deadline seconds left (floored), status)
    let cases: Vec<(String, bool, usize, Option<u64>, StatusCode)> = vec![
        (
            "/api/v1/namespaces?timeout=15s".into(),
            false,
            1,
            Some(14),
            StatusCode::OK,
        ),
        (
            "/api/v1/namespaces?timeout=0s".into(),
            false,
            1,
            Some(59),
            StatusCode::OK,
        ),
        (
            "/api/v1/namespaces?timeout=".into(),
            false,
            1,
            Some(59),
            StatusCode::OK,
        ),
        (
            "/api/v1/namespaces?timeout=10s".into(),
            true,
            1,
            None,
            StatusCode::OK,
        ),
        (
            "/api/v1/namespaces?timeout=foo".into(),
            false,
            0,
            None,
            StatusCode::BAD_REQUEST,
        ),
        // The timeout exceeds the maximum: the default deadline is used.
        (
            "/api/v1/namespaces?timeout=61s".into(),
            false,
            1,
            Some(59),
            StatusCode::OK,
        ),
    ];
    for (url, long_running, calls, left, status) in cases {
        let count = Arc::new(AtomicUsize::new(0));
        let seen: Arc<Mutex<Option<RequestDeadline>>> = Arc::new(Mutex::new(None));
        let (c, s) = (count.clone(), seen.clone());
        let app = router(
            Router::new().route(
                "/api/v1/namespaces",
                get(move |req: Request| {
                    let (c, s) = (c.clone(), s.clone());
                    async move {
                        c.fetch_add(1, Ordering::SeqCst);
                        *s.lock().unwrap() = req.extensions().get::<RequestDeadline>().copied();
                        "ok"
                    }
                }),
            ),
            cfg(long_running, MAX),
        );
        let resp = app.oneshot(get_req(&url)).await.unwrap();
        assert_eq!(resp.status(), status, "{url}");
        assert_eq!(count.load(Ordering::SeqCst), calls, "{url}");
        let d = *seen.lock().unwrap();
        match left {
            None => assert!(d.is_none(), "{url}"),
            Some(secs) => {
                let d = d.unwrap_or_else(|| panic!("no deadline for {url}"));
                let remaining = d
                    .deadline
                    .saturating_duration_since(std::time::Instant::now());
                assert_eq!(remaining.as_secs(), secs, "{url}");
            }
        }
    }
}

#[tokio::test]
async fn component_timeout_invalid_timeout_is_a_status_400() {
    let app = router(
        Router::new().route("/x", get(|| async { "ok" })),
        cfg(false, MAX),
    );
    let resp = app.oneshot(get_req("/x?timeout=foo")).await.unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let status: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(status["reason"], "BadRequest");
    assert!(status["message"]
        .as_str()
        .unwrap()
        .contains(INVALID_TIMEOUT_IN_URL));
}

#[tokio::test]
async fn component_timeout_slow_handler_gets_504_status_and_a_done_context() {
    let (tx, rx) = tokio::sync::oneshot::channel::<ContextError>();
    let tx = Arc::new(Mutex::new(Some(tx)));
    let app = router(
        Router::new().route(
            "/slow",
            get(move || {
                let tx = tx.clone();
                async move {
                    // The handler's request context is done at the deadline
                    // (TestWithRequestDeadlineWithRequestTimesOut).
                    let err = current_request_cancellation().unwrap().done().await;
                    let _ = tx.lock().unwrap().take().unwrap().send(err);
                    "late"
                }
            }),
        ),
        cfg(false, MAX),
    );
    let resp = app.oneshot(get_req("/slow?timeout=100ms")).await.unwrap();
    // TestTimeout: 504 with a Timeout Status body.
    assert_eq!(resp.status(), StatusCode::GATEWAY_TIMEOUT);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let status: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(status["reason"], "Timeout");
    assert_eq!(status["code"], 504);
    assert_eq!(status["details"]["retryAfterSeconds"], 0);
    // The detached handler outlives the 504 and sees DeadlineExceeded.
    let got = tokio::time::timeout(Duration::from_secs(5), rx)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got, ContextError::DeadlineExceeded);
}

#[tokio::test]
async fn component_timeout_long_running_requests_are_not_timed_out() {
    let app = router(
        Router::new().route(
            "/watch",
            get(|| async {
                tokio::time::sleep(Duration::from_millis(300)).await;
                "done"
            }),
        ),
        cfg(true, Duration::from_millis(50)),
    );
    let resp = app.oneshot(get_req("/watch?timeout=50ms")).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn component_timeout_fast_handler_response_passes_through() {
    let app = router(
        Router::new().route(
            "/ok",
            get(|| async {
                let mut r = Response::new(Body::from("test response"));
                r.headers_mut().insert("x-test", "1".parse().unwrap());
                r
            }),
        ),
        cfg(false, MAX),
    );
    let resp = app.oneshot(get_req("/ok")).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()["x-test"], "1");
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"test response");
}

#[tokio::test]
async fn component_timeout_handler_panic_propagates_to_the_caller() {
    let app = router(
        Router::new().route(
            "/boom",
            get(|| async {
                panic!("inner handler panics");
                #[allow(unreachable_code)]
                "x"
            }),
        ),
        cfg(false, MAX),
    );
    let joined = tokio::spawn(async move { app.oneshot(get_req("/boom")).await }).await;
    let err = joined.unwrap_err();
    assert!(err.is_panic());
}

#[tokio::test]
async fn component_timeout_missing_request_info_is_a_500() {
    let cfg = Arc::new(RequestTimeoutConfig {
        request_info: Arc::new(|_| None),
        long_running: Arc::new(|_, _| false),
        request_timeout: MAX,
    });
    let app = router(Router::new().route("/x", get(|| async { "ok" })), cfg);
    let resp = app.oneshot(get_req("/x")).await.unwrap();
    assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
}

/// `build_handler_chain_with_timeout` mounts the filter in the component chain.
#[tokio::test]
async fn component_timeout_is_mounted_in_the_handler_chain() {
    use kubernetes_rs_middleware::secure_serving::filters::build_handler_chain_with_timeout;
    let routes = Router::new().route(
        "/slow",
        get(|| async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            "late"
        }),
    );
    let app = build_handler_chain_with_timeout(routes, None, None, Some(cfg(false, MAX)));
    let resp = app.oneshot(get_req("/slow?timeout=50ms")).await.unwrap();
    assert_eq!(resp.status(), StatusCode::GATEWAY_TIMEOUT);
}

/// `NewConfig` defaults for a component: 60s timeout, only `watch` and
/// `/debug/pprof/` are long-running (config.go:445, :470; longrunning.go:30-41).
#[test]
fn component_default_config_matches_new_config() {
    let c = RequestTimeoutConfig::for_component();
    assert_eq!(c.request_timeout, Duration::from_secs(60));
    let info = |path: &str| {
        let req = axum::http::Request::builder()
            .uri(path)
            .body(Body::empty())
            .unwrap();
        (c.request_info)(&req).unwrap()
    };
    let req = axum::http::Request::builder().body(Body::empty()).unwrap();
    let m = info("/metrics");
    assert_eq!((m.verb.as_str(), m.is_resource_request), ("get", false));
    assert!(!(c.long_running)(&req, &m));
    assert!((c.long_running)(&req, &info("/debug/pprof/heap")));
}

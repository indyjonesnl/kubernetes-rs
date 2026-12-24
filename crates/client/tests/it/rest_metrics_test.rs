//! The `rest_client_*` series of `component-base/metrics/prometheus/restclient`.
//! Every test has its own server, so its `host` label is its own.

use axum::http::{header, HeaderMap, StatusCode};
use kubernetes_rs_client::http::ApiClient;
use prometheus::proto::Metric;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// Answers the `n`th request with `replies[n]`, repeating the last.
async fn server(replies: &'static [(u16, &'static str)]) -> (String, String) {
    let seen = Arc::new(AtomicUsize::new(0));
    let app = axum::Router::new().fallback(move || {
        let n = seen.fetch_add(1, Ordering::SeqCst).min(replies.len() - 1);
        let (status, body) = replies[n];
        async move {
            let mut headers = HeaderMap::new();
            headers.insert(header::CONTENT_TYPE, "application/json".parse().unwrap());
            if status == 429 {
                headers.insert(header::RETRY_AFTER, "0".parse().unwrap());
            }
            (StatusCode::from_u16(status).unwrap(), headers, body)
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let host = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{host}"), host)
}

fn client(url: &str) -> ApiClient {
    ApiClient::new(url, true, None).unwrap()
}

/// The series of `name` with exactly these labels.
fn series(name: &str, labels: &[(&str, &str)]) -> Option<Metric> {
    prometheus::default_registry()
        .gather()
        .iter()
        .filter(|f| f.name() == name)
        .flat_map(|f| f.get_metric())
        .find(|m| {
            m.get_label().len() == labels.len()
                && labels.iter().all(|(k, v)| {
                    m.get_label()
                        .iter()
                        .any(|l| l.name() == *k && l.value() == *v)
                })
        })
        .cloned()
}

fn total(name: &str, code: &str, key: &str, method: &str, host: &str) -> f64 {
    series(name, &[("code", code), (key, method), ("host", host)])
        .map_or(0.0, |m| m.get_counter().value())
}

/// `(sample count, sample sum)`.
fn histogram(name: &str, verb: &str, host: &str) -> (u64, f64) {
    series(name, &[("verb", verb), ("host", host)]).map_or((0, 0.0), |m| {
        (
            m.get_histogram().get_sample_count(),
            m.get_histogram().get_sample_sum(),
        )
    })
}

#[tokio::test]
async fn a_unary_request_records_result_latency_and_sizes() {
    let (url, host) = server(&[(200, r#"{"a":1}"#)]).await;
    let c = client(&url);
    let _: Value = c.get("/x").await.unwrap();
    let _: Value = c.post("/x", &json!({"k": "v"})).await.unwrap();

    for verb in ["GET", "POST"] {
        assert_eq!(
            total("rest_client_requests_total", "200", "method", verb, &host),
            1.0
        );
        assert_eq!(
            histogram("rest_client_request_duration_seconds", verb, &host).0,
            1
        );
        assert_eq!(
            histogram("rest_client_response_size_bytes", verb, &host),
            (1, 7.0)
        );
        // `Config.QPS < 0`: no rate limiter, nothing to observe.
        assert_eq!(
            histogram("rest_client_rate_limiter_duration_seconds", verb, &host).0,
            0
        );
    }
    assert_eq!(
        histogram("rest_client_request_size_bytes", "GET", &host),
        (1, 0.0)
    );
    assert_eq!(
        histogram("rest_client_request_size_bytes", "POST", &host),
        (1, 9.0)
    );
}

/// `withRetry.After`: every attempt is a request, the second on is a retry too;
/// `tryThrottle` runs once per attempt, latency once per request.
#[tokio::test]
async fn a_retried_request_counts_its_attempts() {
    let (url, host) = server(&[(429, "slow down"), (200, "{}")]).await;
    let c = client(&url).with_rate_limit(1000.0, 1000.0);
    let _: Value = c.get("/x").await.unwrap();

    assert_eq!(
        total("rest_client_requests_total", "429", "method", "GET", &host),
        1.0
    );
    assert_eq!(
        total("rest_client_requests_total", "200", "method", "GET", &host),
        1.0
    );
    assert_eq!(
        total(
            "rest_client_request_retries_total",
            "200",
            "verb",
            "GET",
            &host
        ),
        1.0
    );
    assert_eq!(
        total(
            "rest_client_request_retries_total",
            "429",
            "verb",
            "GET",
            &host
        ),
        0.0
    );
    assert_eq!(
        histogram("rest_client_request_size_bytes", "GET", &host).0,
        2
    );
    assert_eq!(
        histogram("rest_client_rate_limiter_duration_seconds", "GET", &host).0,
        2
    );
    assert_eq!(
        histogram("rest_client_request_duration_seconds", "GET", &host).0,
        1
    );
    assert_eq!(
        histogram("rest_client_response_size_bytes", "GET", &host),
        (1, 2.0)
    );
}

/// `sanitize`: a transport error has no status code.
#[tokio::test]
async fn a_transport_error_is_counted_as_error() {
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let host = format!("127.0.0.1:{port}");
    let r: anyhow::Result<Value> = client(&format!("http://{host}"))
        .post("/x", &json!({}))
        .await;
    assert!(r.is_err());

    assert_eq!(
        total(
            "rest_client_requests_total",
            "<error>",
            "method",
            "POST",
            &host
        ),
        1.0
    );
    assert_eq!(
        histogram("rest_client_request_duration_seconds", "POST", &host).0,
        1
    );
    assert_eq!(
        histogram("rest_client_response_size_bytes", "POST", &host).0,
        0
    );
}

/// `Request.Watch` updates only the result and retry metrics.
#[tokio::test]
async fn a_watch_records_only_its_result() {
    let (url, host) = server(&[(200, "")]).await;
    client(&url)
        .with_rate_limit(1000.0, 1000.0)
        .get_stream("/x?watch=true")
        .await
        .unwrap();

    assert_eq!(
        total("rest_client_requests_total", "200", "method", "GET", &host),
        1.0
    );
    for name in [
        "rest_client_request_duration_seconds",
        "rest_client_request_size_bytes",
        "rest_client_response_size_bytes",
        "rest_client_rate_limiter_duration_seconds",
    ] {
        assert_eq!(histogram(name, "GET", &host).0, 0, "{name}");
    }
}

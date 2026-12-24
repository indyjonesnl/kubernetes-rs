//! The `rest_client_*` series of
//! `component-base/metrics/prometheus/restclient/metrics.go`, recorded where
//! `client-go/rest/request.go` and `with_retry.go` record them. Registered in
//! the process default registry, this port's `legacyregistry`.
//!
//! Not ported: `dns_resolution_duration_seconds`, `exec_plugin_*` and
//! `transport_*`.

use kubernetes_rs_common::observability::register_tracked;
use prometheus::{HistogramOpts, HistogramVec, IntCounterVec, Opts};
use std::sync::LazyLock;
use std::time::Instant;

const LATENCY_BUCKETS: [f64; 12] = [
    0.005, 0.025, 0.1, 0.25, 0.5, 1.0, 2.0, 4.0, 8.0, 15.0, 30.0, 60.0,
];
/// 64 bytes to 16MB.
const SIZE_BUCKETS: [f64; 11] = [
    64.0, 256.0, 512.0, 1024.0, 4096.0, 16384.0, 65536.0, 262144.0, 1048576.0, 4194304.0,
    16777216.0,
];

fn histogram(name: &str, help: &str, buckets: &[f64]) -> HistogramVec {
    let h = HistogramVec::new(
        HistogramOpts::new(name, help).buckets(buckets.to_vec()),
        &["verb", "host"],
    )
    .expect("valid rest_client histogram opts");
    register_tracked(prometheus::default_registry(), &h).expect("registered once");
    h
}

fn counter(name: &str, help: &str, method_label: &str) -> IntCounterVec {
    let c = IntCounterVec::new(Opts::new(name, help), &["code", method_label, "host"])
        .expect("valid rest_client counter opts");
    register_tracked(prometheus::default_registry(), &c).expect("registered once");
    c
}

static REQUEST_LATENCY: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram(
        "rest_client_request_duration_seconds",
        "[ALPHA] Request latency in seconds. Broken down by verb, and host.",
        &LATENCY_BUCKETS,
    )
});

static RATE_LIMITER_LATENCY: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram(
        "rest_client_rate_limiter_duration_seconds",
        "[ALPHA] Client side rate limiter latency in seconds. Broken down by verb, and host.",
        &LATENCY_BUCKETS,
    )
});

static REQUEST_SIZE: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram(
        "rest_client_request_size_bytes",
        "[ALPHA] Request size in bytes. Broken down by verb and host.",
        &SIZE_BUCKETS,
    )
});

static RESPONSE_SIZE: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram(
        "rest_client_response_size_bytes",
        "[ALPHA] Response size in bytes. Broken down by verb and host.",
        &SIZE_BUCKETS,
    )
});

static REQUESTS: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter(
        "rest_client_requests_total",
        "[ALPHA] Number of HTTP requests, partitioned by status code, method, and host.",
        "method",
    )
});

static RETRIES: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter(
        "rest_client_request_retries_total",
        "[ALPHA] Number of request retries, partitioned by status code, verb, and host.",
        "verb",
    )
});

/// The `host` label: `url.URL.Host` of the server's base URL, "none" without
/// one (`sanitize`, request.go:872-876).
pub(crate) fn host_label(base_url: &str) -> &str {
    let rest = base_url.split_once("://").map_or(base_url, |(_, r)| r);
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    let host = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
    if host.is_empty() {
        "none"
    } else {
        host
    }
}

/// `updateRequestResultMetric` and, from the second attempt on,
/// `updateRequestRetryMetric` (request.go:859-870, `withRetry.After`
/// with_retry.go:263-266). `status` is `None` for a transport error.
pub(crate) fn attempt(status: Option<u16>, method: &str, host: &str, is_retry: bool) {
    let code = status.map_or_else(|| "<error>".to_string(), |s| s.to_string());
    let labels = [code.as_str(), method, host];
    REQUESTS.with_label_values(&labels).inc();
    if is_retry {
        RETRIES.with_label_values(&labels).inc();
    }
}

pub(crate) fn request_size(verb: &str, host: &str, bytes: usize) {
    REQUEST_SIZE
        .with_label_values(&[verb, host])
        .observe(bytes as f64);
}

pub(crate) fn response_size(verb: &str, host: &str, bytes: usize) {
    RESPONSE_SIZE
        .with_label_values(&[verb, host])
        .observe(bytes as f64);
}

pub(crate) fn rate_limiter_latency(verb: &str, host: &str, since: Instant) {
    RATE_LIMITER_LATENCY
        .with_label_values(&[verb, host])
        .observe(since.elapsed().as_secs_f64());
}

/// Observes `request_duration_seconds` when dropped: the `defer` at the top of
/// `Request.request` (request.go:1031-1035), which covers the throttle, every
/// attempt and the reading of the response.
#[must_use]
pub(crate) struct RequestLatency {
    verb: reqwest::Method,
    host: String,
    start: Instant,
}

impl RequestLatency {
    pub(crate) fn start(verb: reqwest::Method, host: &str) -> Self {
        Self {
            verb,
            host: host.to_string(),
            start: Instant::now(),
        }
    }
}

impl Drop for RequestLatency {
    fn drop(&mut self) {
        REQUEST_LATENCY
            .with_label_values(&[self.verb.as_str(), &self.host])
            .observe(self.start.elapsed().as_secs_f64());
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn host_is_the_authority_of_the_base_url() {
        for (url, host) in [
            ("https://10.96.0.1:443", "10.96.0.1:443"),
            ("http://user:pw@[::1]:8080/prefix", "[::1]:8080"),
            ("https://api.example.com", "api.example.com"),
            ("", "none"),
        ] {
            assert_eq!(super::host_label(url), host, "{url}");
        }
    }
}

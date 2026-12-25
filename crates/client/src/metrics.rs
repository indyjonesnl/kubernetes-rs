//! The `rest_client_*` series of
//! `component-base/metrics/prometheus/restclient/metrics.go`, recorded where
//! `client-go/rest/request.go` and `with_retry.go` record them. Registered in
//! the process default registry, this port's `legacyregistry`.
//!
//! Not ported: `transport_*`, which count the transport cache of
//! client-go `transport/cache.go`; there is no such cache here.
//!
//! `dns_resolution_duration_seconds` and `exec_plugin_policy_call_total` are
//! declared upstream but left out of the `init` that registers the series, so
//! nothing serves them.

use chrono::{DateTime, TimeDelta, Utc};
use kubernetes_rs_common::observability::register_tracked;
use prometheus::core::{Collector, Desc};
use prometheus::proto::MetricFamily;
use prometheus::{Gauge, Histogram, HistogramOpts, HistogramVec, IntCounterVec, Opts};
use std::collections::HashMap;
use std::sync::{LazyLock, Mutex, PoisonError};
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

static EXEC_PLUGIN_CALLS: LazyLock<IntCounterVec> = LazyLock::new(|| {
    let c = IntCounterVec::new(
        Opts::new(
            "rest_client_exec_plugin_call_total",
            "[ALPHA] Number of calls to an exec plugin, partitioned by the type of event \
             encountered (no_error, plugin_execution_error, plugin_not_found_error, \
             client_internal_error) and an optional exit code. The exit code will be set to 0 \
             if and only if the plugin call was successful.",
        ),
        &["code", "call_status"],
    )
    .expect("valid rest_client exec counter opts");
    register_tracked(prometheus::default_registry(), &c).expect("registered once");
    c
});

static EXEC_PLUGIN_CERT_ROTATION: LazyLock<Histogram> = LazyLock::new(|| {
    let h = Histogram::with_opts(
        HistogramOpts::new(
            "rest_client_exec_plugin_certificate_rotation_age",
            "[ALPHA] Histogram of the number of seconds the last auth exec plugin client \
             certificate lived before being rotated. If auth exec plugin client certificates \
             are unused, histogram will contain no data.",
        )
        // 10 minutes, 30 minutes, 1 and 4 hours, 1 day, 1 week, 1, 3 and 6
        // months, 1 and 4 years.
        .buckets(vec![
            600.0,
            1800.0,
            3600.0,
            14400.0,
            86400.0,
            604800.0,
            2592000.0,
            7776000.0,
            15552000.0,
            31104000.0,
            124416000.0,
        ]),
    )
    .expect("valid rest_client rotation histogram opts");
    register_tracked(prometheus::default_registry(), &h).expect("registered once");
    h
});

/// `certificateExpirationTracker` (exec/metrics.go): the expiry of the
/// certificate of each authenticator that has one.
static CERT_EXPIRIES: LazyLock<Mutex<HashMap<u64, DateTime<Utc>>>> = LazyLock::new(Mutex::default);

/// `time.Duration.Seconds()`: whole seconds plus the nanosecond remainder.
fn seconds(d: TimeDelta) -> f64 {
    d.num_seconds() as f64 + f64::from(d.subsec_nanos()) / 1e9
}

/// The `rest_client_exec_plugin_ttl_seconds` `GaugeFunc`: computed on each
/// scrape, `+Inf` without a certificate.
struct CertTtl(Gauge);

impl CertTtl {
    fn value() -> f64 {
        ttl_seconds(
            &CERT_EXPIRIES.lock().unwrap_or_else(PoisonError::into_inner),
            Utc::now(),
        )
    }
}

/// The TTL to the earliest of the tracked expiries, `+Inf` without any.
fn ttl_seconds(expiries: &HashMap<u64, DateTime<Utc>>, now: DateTime<Utc>) -> f64 {
    expiries
        .values()
        .min()
        .map_or(f64::INFINITY, |e| seconds(*e - now))
}

impl Collector for CertTtl {
    fn desc(&self) -> Vec<&Desc> {
        self.0.desc()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        self.0.set(Self::value());
        self.0.collect()
    }
}

static EXEC_PLUGIN_CERT_TTL: LazyLock<()> = LazyLock::new(|| {
    let gauge = Gauge::new(
        "rest_client_exec_plugin_ttl_seconds",
        "[ALPHA] Gauge of the shortest TTL (time-to-live) of the client certificate(s) managed \
         by the auth exec plugin. The value is in seconds until certificate expiry (negative if \
         already expired). If auth exec plugins are unused or manage no TLS certificates, the \
         value will be +INF.",
    )
    .expect("valid rest_client ttl gauge opts");
    prometheus::default_registry()
        .register(Box::new(CertTtl(gauge)))
        .expect("registered once");
});

/// Registers the three exec plugin series, as upstream's `init` does.
pub(crate) fn register_exec_plugin() {
    LazyLock::force(&EXEC_PLUGIN_CALLS);
    LazyLock::force(&EXEC_PLUGIN_CERT_TTL);
    LazyLock::force(&EXEC_PLUGIN_CERT_ROTATION);
}

/// `incrementCallsMetric` (exec/metrics.go).
pub(crate) fn exec_plugin_call(code: i32, call_status: &str) {
    EXEC_PLUGIN_CALLS
        .with_label_values(&[&code.to_string(), call_status])
        .inc();
}

pub(crate) fn exec_plugin_cert_rotated(old_not_before: DateTime<Utc>) {
    EXEC_PLUGIN_CERT_ROTATION.observe(seconds(Utc::now() - old_not_before));
}

/// `certificateExpirationTracker.set`: `None` for credentials without a
/// certificate.
pub(crate) fn exec_plugin_cert_expiry(authenticator: u64, expiry: Option<DateTime<Utc>>) {
    let mut all = CERT_EXPIRIES.lock().unwrap_or_else(PoisonError::into_inner);
    match expiry {
        Some(e) => all.insert(authenticator, e),
        None => all.remove(&authenticator),
    };
}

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
    /// On a map of its own: the process-wide tracker keeps every
    /// authenticator's certificate, whichever test created it.
    #[test]
    fn ttl_is_to_the_earliest_expiry_and_infinite_without_one() {
        let now = chrono::Utc::now();
        let mut expiries = std::collections::HashMap::new();
        assert_eq!(super::ttl_seconds(&expiries, now), f64::INFINITY);
        expiries.insert(1, now + chrono::TimeDelta::seconds(60));
        expiries.insert(2, now + chrono::TimeDelta::seconds(30));
        assert_eq!(super::ttl_seconds(&expiries, now), 30.0);
    }

    #[test]
    fn seconds_keeps_nanoseconds_and_sign() {
        let d = chrono::TimeDelta::new(1, 500).expect("in range");
        assert_eq!(super::seconds(d), 1.000_000_5);
        assert_eq!(super::seconds(-d), -1.000_000_5);
    }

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

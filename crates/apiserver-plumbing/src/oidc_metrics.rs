//! JWT authenticator metrics
//! (`apiserver/plugin/pkg/authenticator/token/oidc/metrics.go`).

use prometheus::core::{Collector, Desc};
use prometheus::proto::MetricFamily;
use prometheus::{GaugeVec, HistogramOpts, HistogramVec, IntGaugeVec, Opts, Registry};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Once, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn opts(name: &str, help: &str) -> Opts {
    Opts::new(name, help)
        .namespace("apiserver")
        .subsystem("authentication")
}

fn key_set_info_vec() -> IntGaugeVec {
    IntGaugeVec::new(
        opts(
            "jwt_authenticator_jwks_fetch_last_key_set_info",
            "[ALPHA] Information about the last JWKS fetched by the JWT authenticator with hash as label, split by api server identity and jwt issuer.",
        ),
        &["jwt_issuer_hash", "apiserver_id_hash", "hash"],
    )
    .expect("valid metric")
}

/// `(jwt_issuer_hash, apiserver_id_hash)` -> key set hash (`jwksHashProvider`).
type KeySetHashes = Arc<RwLock<HashMap<(String, String), String>>>;

/// `jwksHashCollector`.
struct KeySetInfoCollector {
    template: IntGaugeVec,
    hashes: KeySetHashes,
}

impl Collector for KeySetInfoCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.template.desc()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let hashes = self.hashes.read().unwrap();
        if hashes.is_empty() {
            return vec![];
        }
        let v = key_set_info_vec();
        for ((issuer, id), hash) in hashes.iter() {
            v.with_label_values(&[issuer, id, hash]).set(1);
        }
        v.collect()
    }
}

struct Metrics {
    latency: HistogramVec,
    fetch_last_timestamp: GaugeVec,
    key_set_hashes: KeySetHashes,
}

static METRICS: LazyLock<Metrics> = LazyLock::new(|| {
    Metrics {
    latency: HistogramVec::new(
        HistogramOpts::from(opts(
            "jwt_authenticator_latency_seconds",
            "[ALPHA] Latency of jwt authentication operations in seconds. This is the time spent authenticating a token for cache miss only (i.e. when the token is not found in the cache).",
        ))
        .buckets(vec![
            0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
        ]),
        &["result", "jwt_issuer_hash"],
    )
    .expect("valid metric"),
    fetch_last_timestamp: GaugeVec::new(
        opts(
            "jwt_authenticator_jwks_fetch_last_timestamp_seconds",
            "[ALPHA] Timestamp of the last successful or failed JWKS fetch split by result, api server identity and jwt issuer for the JWT authenticator.",
        ),
        &["result", "jwt_issuer_hash", "apiserver_id_hash"],
    )
    .expect("valid metric"),
    key_set_hashes: Default::default(),
}
});

/// `RegisterMetrics`, on the default registry.
pub fn register_metrics() {
    static REGISTER: Once = Once::new();
    REGISTER.call_once(|| register_with(prometheus::default_registry()));
}

fn register_with(registry: &Registry) {
    let _ = registry.register(Box::new(METRICS.latency.clone()));
    let _ = registry.register(Box::new(METRICS.fetch_last_timestamp.clone()));
    let _ = registry.register(Box::new(KeySetInfoCollector {
        template: key_set_info_vec(),
        hashes: METRICS.key_set_hashes.clone(),
    }));
}

/// `getHash`: empty data hashes to the empty string.
fn get_hash(data: &str) -> String {
    if data.is_empty() {
        return String::new();
    }
    format!("sha256:{:x}", Sha256::digest(data.as_bytes()))
}

/// `recordAuthenticationLatency`.
pub(crate) fn record_authentication_latency(result: &str, jwt_issuer: &str, duration: Duration) {
    METRICS
        .latency
        .with_label_values(&[result, &get_hash(jwt_issuer)])
        .observe(duration.as_secs_f64());
}

fn record_fetch_timestamp(result: &str, jwt_issuer: &str, api_server_id: &str) {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0);
    METRICS
        .fetch_last_timestamp
        .with_label_values(&[result, &get_hash(jwt_issuer), &get_hash(api_server_id)])
        .set(now);
}

/// `recordJWKSFetchKeySetSuccess`.
pub(crate) fn record_jwks_fetch_success(jwt_issuer: &str, api_server_id: &str, key_set: &str) {
    METRICS.key_set_hashes.write().unwrap().insert(
        (get_hash(jwt_issuer), get_hash(api_server_id)),
        get_hash(key_set),
    );
    record_fetch_timestamp("success", jwt_issuer, api_server_id);
}

/// `recordJWKSFetchKeySetFailure`.
pub(crate) fn record_jwks_fetch_failure(jwt_issuer: &str, api_server_id: &str) {
    record_fetch_timestamp("failure", jwt_issuer, api_server_id);
}

/// `DeleteJWKSFetchMetrics`: the series of an issuer that left the
/// configuration.
pub fn delete_jwks_fetch_metrics(jwt_issuer: &str, api_server_id: &str) {
    let (issuer, id) = (get_hash(jwt_issuer), get_hash(api_server_id));
    for result in ["success", "failure"] {
        let _ = METRICS
            .fetch_last_timestamp
            .remove_label_values(&[result, &issuer, &id]);
    }
    METRICS
        .key_set_hashes
        .write()
        .unwrap()
        .remove(&(issuer, id));
}

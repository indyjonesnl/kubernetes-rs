//! `--authentication-config` reload metrics.
//!
//! Ported from
//! `staging/src/k8s.io/apiserver/pkg/server/options/authenticationconfig/metrics/metrics.go`
//! (and `pkg/util/configmetrics` for the `last_config_info` collector, which
//! reads the current hashes on demand so a new config replaces the old series).

use prometheus::core::{Collector, Desc};
use prometheus::proto::MetricFamily;
use prometheus::{GaugeVec, IntCounterVec, IntGaugeVec, Opts, Registry};
use sha2::{Digest, Sha256};
use std::sync::{Arc, LazyLock, Once, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

fn opts(name: &str, help: &str) -> Opts {
    Opts::new(name, help)
        .namespace("apiserver")
        .subsystem("authentication_config_controller")
}

fn last_config_info_vec() -> IntGaugeVec {
    IntGaugeVec::new(
        opts(
            "last_config_info",
            "[ALPHA] Information about the last applied authentication configuration with hash as label, split by apiserver identity.",
        ),
        &["apiserver_id_hash", "hash"],
    )
    .expect("valid metric")
}

/// `configmetrics.NewConfigInfoCustomCollector`: one gauge of value 1 with the
/// current hashes, or nothing while none are set.
struct ConfigInfoCollector {
    template: IntGaugeVec,
    hashes: Arc<RwLock<Vec<String>>>,
}

impl Collector for ConfigInfoCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.template.desc()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let hashes = self.hashes.read().unwrap().clone();
        if hashes.is_empty() {
            return vec![];
        }
        let v = last_config_info_vec();
        let labels: Vec<&str> = hashes.iter().map(String::as_str).collect();
        v.with_label_values(&labels).set(1);
        v.collect()
    }
}

/// The metric set of metrics.go.
pub struct Metrics {
    automatic_reloads_total: IntCounterVec,
    automatic_reload_last_timestamp_seconds: GaugeVec,
    hashes: Arc<RwLock<Vec<String>>>,
}

impl Metrics {
    fn new() -> Self {
        Self {
            automatic_reloads_total: IntCounterVec::new(
                opts(
                    "automatic_reloads_total",
                    "[BETA] Total number of automatic reloads of authentication configuration split by status and apiserver identity.",
                ),
                &["status", "apiserver_id_hash"],
            )
            .expect("valid metric"),
            automatic_reload_last_timestamp_seconds: GaugeVec::new(
                opts(
                    "automatic_reload_last_timestamp_seconds",
                    "[BETA] Timestamp of the last automatic reload of authentication configuration split by status and apiserver identity.",
                ),
                &["status", "apiserver_id_hash"],
            )
            .expect("valid metric"),
            hashes: Arc::default(),
        }
    }

    fn register_with(&self, registry: &Registry) {
        let _ = kubernetes_rs_common::observability::register_tracked(
            registry,
            &self.automatic_reloads_total,
        );
        let _ = kubernetes_rs_common::observability::register_tracked(
            registry,
            &self.automatic_reload_last_timestamp_seconds,
        );
        let _ = registry.register(Box::new(ConfigInfoCollector {
            template: last_config_info_vec(),
            hashes: self.hashes.clone(),
        }));
    }

    fn record(&self, status: &str, api_server_id: &str) {
        let id_hash = get_hash(api_server_id);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0.0, |d| d.as_secs_f64());
        self.automatic_reloads_total
            .with_label_values(&[status, &id_hash])
            .inc();
        self.automatic_reload_last_timestamp_seconds
            .with_label_values(&[status, &id_hash])
            .set(now);
    }
}

static GLOBAL: LazyLock<Metrics> = LazyLock::new(Metrics::new);

static REGISTER: Once = Once::new();

/// `RegisterMetrics` on the default registry.
pub fn register_metrics() {
    REGISTER.call_once(|| GLOBAL.register_with(prometheus::default_registry()));
}

/// The `automatic_reloads_total` count of `status` for `api_server_id`.
pub fn automatic_reloads(status: &str, api_server_id: &str) -> u64 {
    GLOBAL
        .automatic_reloads_total
        .with_label_values(&[status, &get_hash(api_server_id)])
        .get()
}

/// `RecordAuthenticationConfigAutomaticReloadFailure`.
pub fn record_automatic_reload_failure(api_server_id: &str) {
    GLOBAL.record("failure", api_server_id);
}

/// `RecordAuthenticationConfigAutomaticReloadSuccess`.
pub fn record_automatic_reload_success(api_server_id: &str, config_data: &str) {
    GLOBAL.record("success", api_server_id);
    record_last_config_info(api_server_id, config_data);
}

/// `RecordAuthenticationConfigLastConfigInfo`.
pub fn record_last_config_info(api_server_id: &str, config_data: &str) {
    *GLOBAL.hashes.write().unwrap() = vec![get_hash(api_server_id), get_hash(config_data)];
}

/// `getHash`: empty data hashes to the empty string.
fn get_hash(data: &str) -> String {
    if data.is_empty() {
        return String::new();
    }
    format!("sha256:{:x}", Sha256::digest(data.as_bytes()))
}

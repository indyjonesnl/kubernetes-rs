//! `--encryption-provider-config` reload metrics.
//!
//! Ported from
//! `staging/src/k8s.io/apiserver/pkg/server/options/encryptionconfig/metrics/metrics.go`
//! (`RecordEncryptionConfigAutomaticReloadFailure/Success`,
//! `RecordEncryptionConfigLastConfigInfo`, `getHash`). Same shape as
//! `authorization_config_metrics`, which ports the sibling package; the
//! `last_config_info` series is emitted on demand so a new config replaces the
//! old one (`configmetrics.NewConfigInfoCustomCollector`).

use prometheus::core::{Collector, Desc};
use prometheus::proto::MetricFamily;
use prometheus::{IntCounterVec, IntGaugeVec, Opts, Registry};
use sha2::{Digest, Sha256};
use std::sync::{Arc, LazyLock, Once, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

const NAMESPACE: &str = "apiserver";
const SUBSYSTEM: &str = "encryption_config_controller";

fn reloads_total_vec() -> IntCounterVec {
    IntCounterVec::new(
        Opts::new(
            "automatic_reloads_total",
            "Total number of reload successes and failures of encryption configuration split by apiserver identity.",
        )
        .namespace(NAMESPACE)
        .subsystem(SUBSYSTEM),
        &["status", "apiserver_id_hash"],
    )
    .expect("valid metric")
}

fn last_timestamp_vec() -> prometheus::GaugeVec {
    prometheus::GaugeVec::new(
        Opts::new(
            "automatic_reload_last_timestamp_seconds",
            "Timestamp of the last successful or failed automatic reload of encryption configuration split by apiserver identity.",
        )
        .namespace(NAMESPACE)
        .subsystem(SUBSYSTEM),
        &["status", "apiserver_id_hash"],
    )
    .expect("valid metric")
}

fn last_config_info_vec() -> IntGaugeVec {
    IntGaugeVec::new(
        Opts::new(
            "last_config_info",
            "Information about the last applied encryption configuration with hash as label, split by apiserver identity.",
        )
        .namespace(NAMESPACE)
        .subsystem(SUBSYSTEM),
        &["apiserver_id_hash", "hash"],
    )
    .expect("valid metric")
}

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

/// The metric set as an instance: production uses the process-global one,
/// unit tests build a private instance (see `authorization_config_metrics`).
pub struct Metrics {
    automatic_reloads_total: IntCounterVec,
    automatic_reload_last_timestamp_seconds: prometheus::GaugeVec,
    hashes: Arc<RwLock<Vec<String>>>,
}

impl Metrics {
    pub fn new() -> Self {
        Self {
            automatic_reloads_total: reloads_total_vec(),
            automatic_reload_last_timestamp_seconds: last_timestamp_vec(),
            hashes: Arc::new(RwLock::new(Vec::new())),
        }
    }

    /// `RegisterMetrics` against `registry`.
    pub fn register_with(&self, registry: &Registry) {
        let _ = registry.register(Box::new(self.automatic_reloads_total.clone()));
        let _ = registry.register(Box::new(
            self.automatic_reload_last_timestamp_seconds.clone(),
        ));
        let _ = registry.register(Box::new(ConfigInfoCollector {
            template: last_config_info_vec(),
            hashes: self.hashes.clone(),
        }));
    }

    /// Current value of `automatic_reloads_total{status, apiserver_id_hash}`.
    pub fn reloads(&self, status: &str, api_server_id: &str) -> u64 {
        self.automatic_reloads_total
            .with_label_values(&[status, &get_hash(api_server_id)])
            .get()
    }

    fn set_to_current_time(&self, status: &str, id_hash: &str) {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs_f64())
            .unwrap_or(0.0);
        self.automatic_reload_last_timestamp_seconds
            .with_label_values(&[status, id_hash])
            .set(now);
    }

    /// `RecordEncryptionConfigAutomaticReloadFailure`.
    pub fn record_failure(&self, api_server_id: &str) {
        let id_hash = get_hash(api_server_id);
        self.automatic_reloads_total
            .with_label_values(&["failure", &id_hash])
            .inc();
        self.set_to_current_time("failure", &id_hash);
    }

    /// `RecordEncryptionConfigAutomaticReloadSuccess`.
    pub fn record_success(&self, api_server_id: &str, encryption_config_data_hash: &str) {
        let id_hash = get_hash(api_server_id);
        self.automatic_reloads_total
            .with_label_values(&["success", &id_hash])
            .inc();
        self.set_to_current_time("success", &id_hash);
        self.record_last_config_info(api_server_id, encryption_config_data_hash);
    }

    /// `RecordEncryptionConfigLastConfigInfo`: the second label is the file
    /// content hash as the caller already computed it (`sha256:...`); only the
    /// apiserver id is hashed (`SetHashes(getHash(apiServerID), hash)`).
    pub fn record_last_config_info(&self, api_server_id: &str, encryption_config_data_hash: &str) {
        *self.hashes.write().unwrap() = vec![
            get_hash(api_server_id),
            encryption_config_data_hash.to_string(),
        ];
    }
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

static GLOBAL: LazyLock<Arc<Metrics>> = LazyLock::new(|| Arc::new(Metrics::new()));
static REGISTER: Once = Once::new();

/// The process-global metric set.
pub fn global() -> Arc<Metrics> {
    GLOBAL.clone()
}

/// `RegisterMetrics` on the default registry.
pub fn register_metrics() {
    REGISTER.call_once(|| GLOBAL.register_with(prometheus::default_registry()));
}

pub fn record_encryption_config_automatic_reload_failure(api_server_id: &str) {
    GLOBAL.record_failure(api_server_id);
}

pub fn record_encryption_config_automatic_reload_success(
    api_server_id: &str,
    encryption_config_data_hash: &str,
) {
    GLOBAL.record_success(api_server_id, encryption_config_data_hash);
}

pub fn record_encryption_config_last_config_info(
    api_server_id: &str,
    encryption_config_data_hash: &str,
) {
    GLOBAL.record_last_config_info(api_server_id, encryption_config_data_hash);
}

/// `getHash`: empty data hashes to the empty string.
pub fn get_hash(data: &str) -> String {
    if data.is_empty() {
        return String::new();
    }
    format!("sha256:{:x}", Sha256::digest(data.as_bytes()))
}

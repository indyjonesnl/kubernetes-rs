//! `envelope/metrics/metrics.go`, without the KMS v1 families.

use prometheus::{exponential_buckets, CounterVec, GaugeVec, HistogramOpts, HistogramVec, Opts};
use std::collections::VecDeque;
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::encryption_config_metrics::get_hash;

const PREFIX: &str = "apiserver_envelope_encryption_";
pub const FROM_STORAGE_LABEL: &str = "from_storage";
pub const TO_STORAGE_LABEL: &str = "to_storage";
/// `cacheSize`: the key ID label sets kept before the oldest is deleted.
const CACHE_SIZE: usize = 100;

fn register<C: prometheus::core::Collector + Clone + 'static>(collector: C) -> C {
    let _ = prometheus::default_registry().register(Box::new(collector.clone()));
    collector
}

fn opts(name: &str, help: &str) -> Opts {
    Opts::new(format!("{PREFIX}{name}"), format!("[ALPHA] {help}"))
}

const KEY_ID_LABELS: [&str; 4] = [
    "transformation_type",
    "provider_name",
    "key_id_hash",
    "apiserver_id_hash",
];

static KEY_ID_HASH_TOTAL: LazyLock<CounterVec> = LazyLock::new(|| {
    let help = "Number of times a keyID is used split by transformation type, provider, and apiserver identity.";
    register(CounterVec::new(opts("key_id_hash_total", help), &KEY_ID_LABELS).expect("valid"))
});

static KEY_ID_HASH_LAST_TIMESTAMP: LazyLock<GaugeVec> = LazyLock::new(|| {
    let help = "The last time in seconds when a keyID was used.";
    let opts = opts("key_id_hash_last_timestamp_seconds", help);
    register(GaugeVec::new(opts, &KEY_ID_LABELS).expect("valid"))
});

static KEY_ID_HASH_STATUS_LAST_TIMESTAMP: LazyLock<GaugeVec> = LazyLock::new(|| {
    let help = "The last time in seconds when a keyID was returned by the Status RPC call.";
    let opts = opts("key_id_hash_status_last_timestamp_seconds", help);
    let labels = ["provider_name", "key_id_hash", "apiserver_id_hash"];
    register(GaugeVec::new(opts, &labels).expect("valid"))
});

static INVALID_KEY_ID_FROM_STATUS: LazyLock<CounterVec> = LazyLock::new(|| {
    let help =
        "Number of times an invalid keyID is returned by the Status RPC call split by error.";
    let opts = opts("invalid_key_id_from_status_total", help);
    register(CounterVec::new(opts, &["provider_name", "error"]).expect("valid"))
});

static DEK_SOURCE_CACHE_SIZE: LazyLock<GaugeVec> = LazyLock::new(|| {
    let help = "Number of records in data encryption key (DEK) source cache. On a restart, this value is an approximation of the number of decrypt RPC calls the server will make to the KMS plugin.";
    let opts = opts("dek_source_cache_size", help);
    register(GaugeVec::new(opts, &["provider_name"]).expect("valid"))
});

static KMS_OPERATIONS_LATENCY: LazyLock<HistogramVec> = LazyLock::new(|| {
    let opts = HistogramOpts::new(
        format!("{PREFIX}kms_operations_latency_seconds"),
        "[ALPHA] KMS operation duration with gRPC error code status total.",
    )
    // the default buckets are too small for KMS operations
    .buckets(exponential_buckets(0.0001, 2.0, 20).expect("valid buckets"));
    let labels = ["provider_name", "method_name", "grpc_status_code"];
    register(HistogramVec::new(opts, &labels).expect("valid"))
});

/// `RegisterMetrics`.
pub fn register_metrics() {
    LazyLock::force(&KEY_ID_HASH_TOTAL);
    LazyLock::force(&KEY_ID_HASH_LAST_TIMESTAMP);
    LazyLock::force(&KEY_ID_HASH_STATUS_LAST_TIMESTAMP);
    LazyLock::force(&INVALID_KEY_ID_FROM_STATUS);
    LazyLock::force(&DEK_SOURCE_CACHE_SIZE);
    LazyLock::force(&KMS_OPERATIONS_LATENCY);
}

/// `lru.Cache` of label sets, most recently used first.
#[derive(Default)]
struct LabelLru(Mutex<VecDeque<Vec<String>>>);

impl LabelLru {
    /// Adds `labels`, handing any evicted label set to `evicted`.
    fn add(&self, labels: &[&str], evicted: impl Fn(&[&str])) {
        let mut entries = self.0.lock().unwrap();
        if let Some(i) = entries.iter().position(|e| e.iter().eq(labels.iter())) {
            entries.remove(i);
        }
        entries.push_front(labels.iter().map(ToString::to_string).collect());
        while entries.len() > CACHE_SIZE {
            let Some(oldest) = entries.pop_back() else {
                break;
            };
            evicted(&oldest.iter().map(String::as_str).collect::<Vec<_>>());
        }
    }
}

fn now_seconds() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

/// `RecordKeyID`.
pub fn record_key_id(
    transformation_type: &str,
    provider_name: &str,
    key_id: &str,
    api_server_id: &str,
) {
    static LABELS: LazyLock<LabelLru> = LazyLock::new(LabelLru::default);
    let (key_id_hash, id_hash) = (get_hash(key_id), get_hash(api_server_id));
    let labels = [
        transformation_type,
        provider_name,
        key_id_hash.as_str(),
        id_hash.as_str(),
    ];
    LABELS.add(&labels, |old| {
        let _ = KEY_ID_HASH_TOTAL.remove_label_values(old);
        let _ = KEY_ID_HASH_LAST_TIMESTAMP.remove_label_values(old);
    });
    KEY_ID_HASH_TOTAL.with_label_values(&labels).inc();
    KEY_ID_HASH_LAST_TIMESTAMP
        .with_label_values(&labels)
        .set(now_seconds());
}

/// `RecordKeyIDFromStatus`.
pub fn record_key_id_from_status(provider_name: &str, key_id: &str, api_server_id: &str) {
    static LABELS: LazyLock<LabelLru> = LazyLock::new(LabelLru::default);
    let (key_id_hash, id_hash) = (get_hash(key_id), get_hash(api_server_id));
    let labels = [provider_name, key_id_hash.as_str(), id_hash.as_str()];
    LABELS.add(&labels, |old| {
        let _ = KEY_ID_HASH_STATUS_LAST_TIMESTAMP.remove_label_values(old);
    });
    KEY_ID_HASH_STATUS_LAST_TIMESTAMP
        .with_label_values(&labels)
        .set(now_seconds());
}

/// `RecordInvalidKeyIDFromStatus`.
pub fn record_invalid_key_id_from_status(provider_name: &str, error_code: &str) {
    INVALID_KEY_ID_FROM_STATUS
        .with_label_values(&[provider_name, error_code])
        .inc();
}

/// `RecordDekSourceCacheSize`.
pub fn record_dek_source_cache_size(provider_name: &str, size: usize) {
    DEK_SOURCE_CACHE_SIZE
        .with_label_values(&[provider_name])
        .set(size as f64);
}

/// `RecordKMSOperationLatency`.
pub fn record_kms_operation_latency(
    provider_name: &str,
    method_name: &str,
    duration: Duration,
    grpc_status_code: &str,
) {
    KMS_OPERATIONS_LATENCY
        .with_label_values(&[provider_name, method_name, grpc_status_code])
        .observe(duration.as_secs_f64());
}

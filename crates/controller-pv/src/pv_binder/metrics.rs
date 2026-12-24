//! Port of `pkg/controller/volume/persistentvolume/metrics/metrics.go`, with
//! the end-to-end latency series of `pkg/volume/util/metrics.go:55-64`.
//!
//! The `pv_collector_*` gauges are computed at scrape time from the binder's
//! view of the volumes and claims, its `volumes.store` and `claims` caches.

use super::HOST_PATH_PLUGIN_NAME;
use kubernetes_rs_common::observability::register_vec;
use kubernetes_rs_common::resources::volume::{
    PersistentVolumeClaimPhase, PersistentVolumeMode, PersistentVolumePhase,
};
use kubernetes_rs_common::resources::{PersistentVolume, PersistentVolumeClaim};
use prometheus::core::{Collector, Desc};
use prometheus::proto::MetricFamily;
use prometheus::{
    default_registry, GaugeVec, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, Opts,
};
use std::collections::HashMap;
use std::sync::{LazyLock, Mutex, PoisonError};
use std::time::Instant;

/// `pluginNameNotAvailable`.
pub const PLUGIN_NAME_NOT_AVAILABLE: &str = "N/A";

/// `volume_operation_total_errors`.
pub static VOLUME_OPERATION_ERRORS: LazyLock<IntCounterVec> = LazyLock::new(|| {
    let c = IntCounterVec::new(
        Opts::new(
            "volume_operation_total_errors",
            "[ALPHA] Total volume operation errors",
        ),
        &["plugin_name", "operation_name"],
    )
    .expect("valid metric");
    let _ = register_vec(default_registry(), &c);
    c
});

/// `volume_operation_total_seconds`.
pub static VOLUME_OPERATION_SECONDS: LazyLock<HistogramVec> = LazyLock::new(|| {
    let h = HistogramVec::new(
        HistogramOpts::new(
            "volume_operation_total_seconds",
            "[ALPHA] Storage operation end to end duration in seconds",
        )
        .buckets(vec![
            0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 15.0, 25.0, 50.0, 120.0, 300.0, 600.0,
        ]),
        &["plugin_name", "operation_name"],
    )
    .expect("valid metric");
    let _ = register_vec(default_registry(), &h);
    h
});

fn counter(name: &str, help: &str) -> IntCounter {
    let c = IntCounter::new(name, help).expect("valid metric");
    let _ = register_vec(default_registry(), &c);
    c
}

static RETROACTIVE_STORAGE_CLASS: LazyLock<IntCounter> = LazyLock::new(|| {
    counter(
        "retroactive_storageclass_total",
        "[ALPHA] Total number of retroactive StorageClass assignments to persistent volume claim",
    )
});

static RETROACTIVE_STORAGE_CLASS_ERRORS: LazyLock<IntCounter> = LazyLock::new(|| {
    counter(
        "retroactive_storageclass_errors_total",
        "[ALPHA] Total number of failed retroactive StorageClass assignments to persistent volume claim",
    )
});

/// `RecordRetroactiveStorageClassMetric`.
pub fn record_retroactive_storage_class(success: bool) {
    RETROACTIVE_STORAGE_CLASS.inc();
    if !success {
        RETROACTIVE_STORAGE_CLASS_ERRORS.inc();
    }
}

struct OperationStart {
    plugin_name: String,
    operation: &'static str,
    start: Instant,
}

/// `OperationStartTimeCache`: when the provision or delete operation of a
/// claim or volume key started.
#[derive(Default)]
pub struct OperationStartTimeCache(Mutex<HashMap<String, OperationStart>>);

impl OperationStartTimeCache {
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, OperationStart>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// `AddIfNotExist`.
    pub fn add_if_not_exist(&self, key: &str, plugin_name: &str, operation: &'static str) {
        self.lock()
            .entry(key.to_string())
            .or_insert_with(|| OperationStart {
                plugin_name: plugin_name.to_string(),
                operation,
                start: Instant::now(),
            });
    }

    /// `Delete`.
    pub fn delete(&self, key: &str) {
        self.lock().remove(key);
    }

    /// `RecordMetric`: a failure counts an error and keeps the start time; a
    /// success observes the latency and ends the operation.
    pub fn record(&self, key: &str, failed: bool) {
        let mut cache = self.lock();
        let Some(op) = cache.get(key) else {
            return;
        };
        if failed {
            let plugin = if op.plugin_name.is_empty() {
                PLUGIN_NAME_NOT_AVAILABLE
            } else {
                &op.plugin_name
            };
            VOLUME_OPERATION_ERRORS
                .with_label_values(&[plugin, op.operation])
                .inc();
        } else {
            VOLUME_OPERATION_SECONDS
                .with_label_values(&[&op.plugin_name, op.operation])
                .observe(op.start.elapsed().as_secs_f64());
            cache.remove(key);
        }
    }
}

struct VolumeLabels {
    plugin_name: String,
    volume_mode: &'static str,
    storage_class: String,
    bound: bool,
}

struct ClaimLabels {
    namespace: String,
    storage_class: String,
    volume_attributes_class: String,
    bound: bool,
}

/// The labels of every cached volume (by name) and claim (by
/// `namespace/name`): all the collector reads from the caches.
#[derive(Default)]
struct Cache {
    volumes: HashMap<String, VolumeLabels>,
    claims: HashMap<String, ClaimLabels>,
}

static CACHE: LazyLock<Mutex<Cache>> = LazyLock::new(Mutex::default);

fn cache() -> std::sync::MutexGuard<'static, Cache> {
    CACHE.lock().unwrap_or_else(PoisonError::into_inner)
}

/// `getPVPluginName`: `FindPluginBySpec` over the persistent volume
/// controller's plugins. Those are `ProbeProvisionableRecyclableVolumePlugins`
/// (`cmd/kube-controller-manager/app/core.go:322`, `plugins.go:67-80`): of the
/// probed plugins only hostPath, NFS and Portworx provision, delete or
/// recycle, so a CSI, FC or iSCSI volume matches none and counts as "N/A".
fn plugin_name(pv: &PersistentVolume) -> String {
    let spec = &pv.spec;
    let name = if spec.host_path.is_some() {
        HOST_PATH_PLUGIN_NAME
    } else if spec.nfs.is_some() {
        "kubernetes.io/nfs"
    } else if spec.more_sources.portworx_volume.is_some() {
        "kubernetes.io/portworx-volume"
    } else {
        PLUGIN_NAME_NOT_AVAILABLE
    };
    name.to_string()
}

fn volume_labels(pv: &PersistentVolume) -> VolumeLabels {
    VolumeLabels {
        plugin_name: plugin_name(pv),
        volume_mode: match pv.spec.volume_mode {
            Some(PersistentVolumeMode::Block) => "Block",
            _ => "Filesystem",
        },
        storage_class: pv.spec.storage_class_name.clone().unwrap_or_default(),
        bound: pv
            .status
            .as_ref()
            .is_some_and(|s| s.phase == PersistentVolumePhase::Bound),
    }
}

fn claim_labels(pvc: &PersistentVolumeClaim) -> ClaimLabels {
    ClaimLabels {
        namespace: pvc.metadata.namespace.clone().unwrap_or_default(),
        storage_class: super::class_of(
            pvc.spec.storage_class_name.as_deref(),
            pvc.metadata.annotations.as_ref(),
        )
        .to_string(),
        volume_attributes_class: pvc
            .spec
            .volume_attributes_class_name
            .clone()
            .unwrap_or_default(),
        bound: pvc
            .status
            .as_ref()
            .is_some_and(|s| s.phase == PersistentVolumeClaimPhase::Bound),
    }
}

fn claim_key(pvc: &PersistentVolumeClaim) -> String {
    format!(
        "{}/{}",
        pvc.metadata.namespace.as_deref().unwrap_or_default(),
        pvc.metadata.name
    )
}

pub(super) fn store_volume(pv: &PersistentVolume) {
    cache()
        .volumes
        .insert(pv.metadata.name.clone(), volume_labels(pv));
}

pub(super) fn forget_volume(name: &str) {
    cache().volumes.remove(name);
}

pub(super) fn replace_volumes(pvs: &[PersistentVolume]) {
    cache().volumes = pvs
        .iter()
        .map(|pv| (pv.metadata.name.clone(), volume_labels(pv)))
        .collect();
}

pub(super) fn store_claim(pvc: &PersistentVolumeClaim) {
    cache().claims.insert(claim_key(pvc), claim_labels(pvc));
}

/// `key` is `namespace/name`.
pub(super) fn forget_claim(key: &str) {
    cache().claims.remove(key);
}

pub(super) fn replace_claims(pvcs: &[PersistentVolumeClaim]) {
    cache().claims = pvcs
        .iter()
        .map(|pvc| (claim_key(pvc), claim_labels(pvc)))
        .collect();
}

/// `pvAndPVCCountCollector`.
struct PvAndPvcCountCollector {
    total: GaugeVec,
    bound_volumes: GaugeVec,
    unbound_volumes: GaugeVec,
    bound_claims: GaugeVec,
    unbound_claims: GaugeVec,
}

impl PvAndPvcCountCollector {
    fn new() -> Self {
        let gauge = |name: &str, help: &str, labels: &[&str]| {
            GaugeVec::new(Opts::new(name, help).subsystem("pv_collector"), labels)
                .expect("valid metric")
        };
        let claim_labels = ["namespace", "storage_class", "volume_attributes_class"];
        Self {
            total: gauge(
                "total_pv_count",
                "[ALPHA] Gauge measuring total number of persistent volumes",
                &["plugin_name", "volume_mode"],
            ),
            bound_volumes: gauge(
                "bound_pv_count",
                "[ALPHA] Gauge measuring number of persistent volume currently bound",
                &["storage_class"],
            ),
            unbound_volumes: gauge(
                "unbound_pv_count",
                "[ALPHA] Gauge measuring number of persistent volume currently unbound",
                &["storage_class"],
            ),
            bound_claims: gauge(
                "bound_pvc_count",
                "[ALPHA] Gauge measuring number of persistent volume claim currently bound",
                &claim_labels,
            ),
            unbound_claims: gauge(
                "unbound_pvc_count",
                "[ALPHA] Gauge measuring number of persistent volume claim currently unbound",
                &claim_labels,
            ),
        }
    }

    fn gauges(&self) -> [&GaugeVec; 5] {
        [
            &self.total,
            &self.bound_volumes,
            &self.unbound_volumes,
            &self.bound_claims,
            &self.unbound_claims,
        ]
    }
}

impl Collector for PvAndPvcCountCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.gauges().iter().flat_map(|g| g.desc()).collect()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let cache = cache();
        for g in self.gauges() {
            g.reset();
        }
        for v in cache.volumes.values() {
            let by_class = if v.bound {
                &self.bound_volumes
            } else {
                &self.unbound_volumes
            };
            by_class.with_label_values(&[&v.storage_class]).inc();
            self.total
                .with_label_values(&[&v.plugin_name, v.volume_mode])
                .inc();
        }
        for c in cache.claims.values() {
            let by_dimensions = if c.bound {
                &self.bound_claims
            } else {
                &self.unbound_claims
            };
            by_dimensions
                .with_label_values(&[&c.namespace, &c.storage_class, &c.volume_attributes_class])
                .inc();
        }
        self.gauges()
            .iter()
            .flat_map(|g| g.collect())
            // A family without series is not exposed.
            .filter(|f| !f.get_metric().is_empty())
            .collect()
    }
}

/// `metrics.Register`, once per process.
pub(super) fn register() {
    static COLLECTOR: LazyLock<()> = LazyLock::new(|| {
        let _ = default_registry().register(Box::new(PvAndPvcCountCollector::new()));
    });
    LazyLock::force(&COLLECTOR);
    LazyLock::force(&VOLUME_OPERATION_ERRORS);
    LazyLock::force(&RETROACTIVE_STORAGE_CLASS);
    LazyLock::force(&RETROACTIVE_STORAGE_CLASS_ERRORS);
}

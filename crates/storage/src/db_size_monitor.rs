//! Database size metrics of the etcd storage: the `etcd3ProberMonitor` behind
//! `apiserver_storage_size_bytes` and `startDBSizeMonitorPerEndpoint`
//! (`storage/storagebackend/factory/etcd3.go:226-284, :486-518`, release-1.35).
//! The other backends have no etcd to ask and report nothing.

use std::collections::HashSet;
use std::time::Duration;

use prometheus::proto::MetricFamily;

use crate::etcd::EtcdStorage;
use crate::metrics::{storage_size_families, update_etcd_db_size};
use crate::StorageBackend;

/// The deadline of one scrape-time `Status`
/// (etcd3/metrics/metrics.go `CollectWithStability`).
const MONITOR_TIMEOUT: Duration = Duration::from_secs(1);

/// `dbMetricsMonitorJitter` (factory/etcd3.go:71).
const DB_METRICS_MONITOR_JITTER: f64 = 0.5;

/// `StorageFactory.Configs`: the default storage, then each override.
fn configs(storage: &StorageBackend) -> Vec<&EtcdStorage> {
    match storage {
        StorageBackend::Etcd(etcd) => std::iter::once(etcd)
            .chain(etcd.override_config_targets())
            .collect(),
        _ => Vec::new(),
    }
}

/// `monitorCollector.CollectWithStability`: ask one endpoint of each storage
/// for its database size, and return this scrape's own
/// `apiserver_storage_size_bytes`. A storage that does not answer has no
/// series.
pub async fn collect_storage_size(storage: &StorageBackend) -> Vec<MetricFamily> {
    let mut samples = Vec::new();
    for (i, etcd) in configs(storage).into_iter().enumerate() {
        let id = format!("etcd-{i}");
        // `etcd3ProberMonitor.Monitor` picks an endpoint at random.
        let monitors = etcd.endpoint_monitors();
        let Some(monitor) = monitors.get(rand::random::<u32>() as usize % monitors.len().max(1))
        else {
            continue;
        };
        match tokio::time::timeout(MONITOR_TIMEOUT, monitor.db_size()).await {
            Ok(Ok(size)) => samples.push((id, size)),
            Ok(Err(error)) => {
                tracing::info!("Failed to get storage metrics of {id}: {error}");
            }
            Err(_) => {
                tracing::info!("Failed to get storage metrics of {id}: context deadline exceeded");
            }
        }
    }
    storage_size_families(&samples)
}

/// `startDBSizeMonitorPerEndpoint`: poll the database size of every endpoint
/// each `interval` (a Go `time.Duration` in nanoseconds, jittered). Only 0
/// starts nothing: a negative period, whose timer fires at once, polls without
/// pause (`Jitter` and `BackoffUntil`, apimachinery/pkg/util/wait).
///
/// Each monitor lives as long as the storage it was started for, as the
/// cancel function upstream's storage destroy calls.
pub fn start_db_size_monitors(storage: &StorageBackend, interval: i64) {
    if interval == 0 {
        return;
    }
    let interval = Duration::from_nanos(u64::try_from(interval).unwrap_or(0));
    let mut monitored = HashSet::new();
    for etcd in configs(storage) {
        for monitor in etcd.endpoint_monitors() {
            if !monitored.insert(monitor.server.clone()) {
                continue;
            }
            let mut tasks = etcd
                .db_size_monitors
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            tasks.spawn(async move {
                kubernetes_rs_common::wait::jitter_until(
                    || async {
                        match monitor.db_size().await {
                            Ok(size) => update_etcd_db_size(&monitor.server, size),
                            Err(error) => {
                                tracing::debug!(
                                    "Failed to get storage db size for ep {}: {error}",
                                    monitor.server
                                );
                                update_etcd_db_size(&monitor.server, -1);
                            }
                        }
                    },
                    interval,
                    DB_METRICS_MONITOR_JITTER,
                    true,
                    std::future::pending(),
                )
                .await
            });
        }
    }
}

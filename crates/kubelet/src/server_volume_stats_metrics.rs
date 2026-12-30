//! The `kubelet_volume_stats_*` series of `/metrics`: a port of
//! `pkg/kubelet/metrics/collectors/volume_stats.go` (`volumeStatsCollector`),
//! registered in `server.go` (`NewVolumeStatsCollector`).

use std::collections::HashSet;

use kubernetes_rs_cri::CriClient;
use prometheus::{Encoder, GaugeVec, Opts, Registry, TextEncoder};

use crate::cri_stats_provider::list_pod_stats;
use crate::host_stats_provider::HostStats;
use crate::server_stats::{PodVolumeStats, VolumeStats};

const LABELS: [&str; 2] = ["namespace", "persistentvolumeclaim"];

/// `(name, help)` of the gauges, in the order of the values in [`render`].
const DESCS: [(&str, &str); 6] = [
    (
        "kubelet_volume_stats_capacity_bytes",
        "[ALPHA] Capacity in bytes of the volume",
    ),
    (
        "kubelet_volume_stats_available_bytes",
        "[ALPHA] Number of available bytes in the volume",
    ),
    (
        "kubelet_volume_stats_used_bytes",
        "[ALPHA] Number of used bytes in the volume",
    ),
    (
        "kubelet_volume_stats_inodes",
        "[ALPHA] Maximum number of inodes in the volume",
    ),
    (
        "kubelet_volume_stats_inodes_free",
        "[ALPHA] Number of free inodes in the volume",
    ),
    (
        "kubelet_volume_stats_inodes_used",
        "[ALPHA] Number of used inodes in the volume",
    ),
];
const HEALTH_DESC: (&str, &str) = (
    "kubelet_volume_stats_health_status_abnormal",
    "[ALPHA] Abnormal volume health status. The count is either 1 or 0. 1 indicates the volume is unhealthy, 0 indicates volume is healthy",
);

/// `CollectWithStability`: the series of every PVC-backed volume, one set per
/// claim however many pods mount it.
pub fn render<'a>(volumes: impl IntoIterator<Item = &'a VolumeStats>) -> String {
    let registry = Registry::new();
    let gauge = |(name, help): (&str, &str)| {
        let gauge = GaugeVec::new(Opts::new(name, help), &LABELS).expect("static metric");
        registry
            .register(Box::new(gauge.clone()))
            .expect("metric names are distinct");
        gauge
    };
    let gauges = DESCS.map(gauge);
    let health = gauge(HEALTH_DESC);
    let mut claims = HashSet::new();
    for volume in volumes {
        // "ignore if no PVC reference"
        let Some(pvc) = volume.pvc_ref.as_ref() else {
            continue;
        };
        if !claims.insert((pvc.namespace.as_str(), pvc.name.as_str())) {
            continue;
        }
        let labels = [pvc.namespace.as_str(), pvc.name.as_str()];
        let values = [
            volume.capacity_bytes,
            volume.available_bytes,
            volume.used_bytes,
            volume.inodes,
            volume.inodes_free,
            volume.inodes_used,
        ];
        for (gauge, value) in gauges.iter().zip(values) {
            if let Some(value) = value {
                gauge.with_label_values(&labels).set(value as f64);
            }
        }
        if let Some(stats) = &volume.volume_health_stats {
            health
                .with_label_values(&labels)
                .set(f64::from(u8::from(stats.abnormal)));
        }
    }
    let families = registry.gather();
    let families = kubernetes_rs_common::metrics_options::enabled_families(&families);
    let mut buffer = Vec::new();
    TextEncoder::new()
        .encode(&families, &mut buffer)
        .expect("text encoding");
    String::from_utf8(buffer).expect("the text format is UTF-8")
}

/// One scrape: the volumes of the pods of `ListPodStats`, so the CRI stats
/// selection of `criStatsProvider.listPodStats` decides which pods are
/// collected. A pod's volumes are the analyzer's, ephemeral then persistent
/// (`makePodStorageStats`, `stats/helper.go`). Nothing is reported when the
/// pods cannot be listed (`CollectWithStability` returns).
pub async fn collect(
    cri: &mut CriClient,
    from_cri: bool,
    host: &HostStats,
    volume_stats: &(dyn Fn(&str) -> Option<PodVolumeStats> + Sync),
) -> String {
    let pods = match list_pod_stats(cri, from_cri, host, &|uid| {
        volume_stats(uid).map_or_else(Vec::new, |v| v.ephemeral_volumes)
    })
    .await
    {
        Ok(pods) => pods,
        Err(e) => {
            tracing::debug!("volume stats metrics: failed to list pod stats: {e}");
            return String::new();
        }
    };
    let volumes: Vec<VolumeStats> = pods
        .iter()
        .filter_map(|p| volume_stats(&p.pod_ref.uid))
        .flat_map(|v| v.all())
        .collect();
    render(&volumes)
}

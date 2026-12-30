//! `kubelet_container_log_filesystem_used_bytes` on `/metrics`: a port of
//! `pkg/kubelet/metrics/collectors/log_metrics.go` (`logMetricsCollector`),
//! registered in `kubelet.go` (`initializeModules`) with
//! `StatsProvider.ListPodStats` as its source.

use kubernetes_rs_cri::CriClient;
use prometheus::{Encoder, GaugeVec, Opts, Registry, TextEncoder};

use crate::cri_stats_provider::{list_pod_stats, PodStats};
use crate::host_stats_provider::HostStats;
use crate::server_stats::VolumeStats;

/// `CollectWithStability`: one series per container with a log usage.
pub fn render(pods: &[PodStats]) -> String {
    let registry = Registry::new();
    let used = GaugeVec::new(
        Opts::new(
            "kubelet_container_log_filesystem_used_bytes",
            "[ALPHA] Bytes used by the container's logs on the filesystem.",
        ),
        &["uid", "namespace", "pod", "container"],
    )
    .expect("static metric");
    registry
        .register(Box::new(used.clone()))
        .expect("one metric");
    for pod in pods {
        for container in pod.containers.iter().flatten() {
            if let Some(bytes) = container.logs.as_ref().and_then(|l| l.used_bytes) {
                let labels = [
                    pod.pod_ref.uid.as_str(),
                    pod.pod_ref.namespace.as_str(),
                    pod.pod_ref.name.as_str(),
                    container.name.as_str(),
                ];
                used.with_label_values(&labels).set(bytes as f64);
            }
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

/// One scrape of `ListPodStats`. Nothing is reported when the pods cannot be
/// listed.
pub async fn collect(
    cri: &mut CriClient,
    from_cri: bool,
    host: &HostStats,
    ephemeral_volumes: &(dyn Fn(&str) -> Vec<VolumeStats> + Sync),
) -> String {
    match list_pod_stats(cri, from_cri, host, ephemeral_volumes).await {
        Ok(pods) => render(&pods),
        Err(e) => {
            tracing::debug!("log metrics: failed to list pod stats: {e}");
            String::new()
        }
    }
}

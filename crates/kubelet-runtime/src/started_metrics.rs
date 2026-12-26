//! `kubelet_started_pods_total`, `kubelet_started_containers_total` and their
//! error counterparts (`pkg/kubelet/metrics/metrics.go:705-741`,
//! release-1.35). The HostProcess counters are Windows-only upstream.

use std::sync::{LazyLock, Once};

use kubernetes_rs_common::observability::register_tracked;
use kubernetes_rs_common::resources::Pod;
use prometheus::{IntCounter, IntCounterVec, Opts};

fn opts(name: &str, help: &str) -> Opts {
    Opts::new(name, help).subsystem("kubelet")
}

pub static STARTED_PODS_TOTAL: LazyLock<IntCounter> = LazyLock::new(|| {
    IntCounter::with_opts(opts(
        "started_pods_total",
        "[ALPHA] Cumulative number of pods started",
    ))
    .expect("static metric opts are valid")
});

pub static STARTED_PODS_ERRORS_TOTAL: LazyLock<IntCounter> = LazyLock::new(|| {
    IntCounter::with_opts(opts(
        "started_pods_errors_total",
        "[ALPHA] Cumulative number of errors when starting pods",
    ))
    .expect("static metric opts are valid")
});

pub static STARTED_CONTAINERS_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    IntCounterVec::new(
        opts(
            "started_containers_total",
            "[ALPHA] Cumulative number of containers started",
        ),
        &["container_type"],
    )
    .expect("static metric opts are valid")
});

pub static STARTED_CONTAINERS_ERRORS_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    IntCounterVec::new(
        opts(
            "started_containers_errors_total",
            "[ALPHA] Cumulative number of errors when starting containers",
        ),
        &["container_type", "code"],
    )
    .expect("static metric opts are valid")
});

static REGISTER: Once = Once::new();

/// `legacyregistry.MustRegister` of the four counters.
pub fn register_started_metrics() {
    REGISTER.call_once(|| {
        let registry = prometheus::default_registry();
        let _ = register_tracked(registry, &*STARTED_PODS_TOTAL);
        let _ = register_tracked(registry, &*STARTED_PODS_ERRORS_TOTAL);
        let _ = register_tracked(registry, &*STARTED_CONTAINERS_TOTAL);
        let _ = register_tracked(registry, &*STARTED_CONTAINERS_ERRORS_TOTAL);
    });
}

/// The `metricLabel` of `SyncPod`'s `start` helper
/// (`kuberuntime_manager.go:1665`, `metrics.go:150-152`).
pub fn container_type(pod: &Pod, name: &str) -> &'static str {
    let Some(spec) = pod.spec.as_ref() else {
        return "container";
    };
    if spec
        .init_containers
        .iter()
        .flatten()
        .any(|c| c.name == name)
    {
        "init_container"
    } else if spec
        .ephemeral_containers
        .iter()
        .flatten()
        .any(|c| c.name == name)
    {
        "ephemeral_container"
    } else {
        "container"
    }
}

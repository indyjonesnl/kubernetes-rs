//! The availability metrics of the aggregator's APIService controllers.
//!
//! Port of `staging/src/k8s.io/kube-aggregator/pkg/controllers/status/metrics/
//! metrics.go` (release-1.35). The local and remote controllers share one set
//! (kube-aggregator `apiserver.go:322-356`).

use prometheus::{IntCounterVec, IntGaugeVec, Opts};
use std::sync::LazyLock;

/// `aggregator_unavailable_apiservice`: 1 while the APIService is unavailable.
pub(crate) static UNAVAILABLE: LazyLock<IntGaugeVec> = LazyLock::new(|| {
    let gauge = IntGaugeVec::new(
        Opts::new(
            "aggregator_unavailable_apiservice",
            "Gauge of APIServices which are marked as unavailable broken down by APIService name.",
        ),
        &["name"],
    )
    .expect("valid metric");
    let _ = kubernetes_rs_common::observability::register_tracked(
        prometheus::default_registry(),
        &gauge,
    );
    gauge
});

/// `aggregator_unavailable_apiservice_total`: transitions to unavailable.
pub(crate) static UNAVAILABLE_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    let counter = IntCounterVec::new(
        Opts::new(
            "aggregator_unavailable_apiservice_total",
            "Counter of APIServices which are marked as unavailable broken down by APIService name and reason.",
        ),
        &["name", "reason"],
    )
    .expect("valid metric");
    let _ = kubernetes_rs_common::observability::register_tracked(
        prometheus::default_registry(),
        &counter,
    );
    counter
});

/// `SetUnavailableGauge`, from the condition a sync decided on.
pub(crate) fn set_unavailable_gauge(name: &str, available: bool) {
    UNAVAILABLE
        .with_label_values(&[name])
        .set(i64::from(!available));
}

/// `SetUnavailableCounter`: counts only a change from available to not.
pub(crate) fn set_unavailable_counter(
    name: &str,
    was_available: bool,
    available: bool,
    reason: &str,
) {
    if was_available && !available {
        UNAVAILABLE_TOTAL.with_label_values(&[name, reason]).inc();
    }
}

/// `ForgetAPIService`: a deleted APIService has no gauge.
pub(crate) fn forget_apiservice(name: &str) {
    let _ = UNAVAILABLE.remove_label_values(&[name]);
}

//! `pkg/controller/podautoscaler/monitor`: what one reconcile records
//! (`horizontal.go:445-463,761-773,963`). nextest runs each test in its own
//! process, so the process-wide registry starts empty.

use crate::hpa_events::{events, events_for, events_for_metrics, events_for_ref, utilization_80};
use kubernetes_rs_common::resources::CrossVersionObjectReference;
use kubernetes_rs_controller_hpa::hpa::HorizontalPodAutoscalerController;
use kubernetes_rs_controller_hpa::hpa_metrics_client::FakeMetricsClient;
use kubernetes_rs_storage::MemoryStorage;
use std::sync::Arc;

/// A counter's or gauge's value, or a histogram's sample count; 0 when the
/// series does not exist.
fn value(name: &str, labels: &[(&str, &str)]) -> f64 {
    let name = format!("horizontal_pod_autoscaler_controller_{name}");
    prometheus::default_registry()
        .gather()
        .iter()
        .filter(|family| family.name() == name)
        .flat_map(|family| family.get_metric())
        .filter(|metric| {
            labels.iter().all(|(k, v)| {
                metric
                    .get_label()
                    .iter()
                    .any(|l| l.name() == *k && l.value() == *v)
            })
        })
        .map(|metric| {
            metric.get_counter().value()
                + metric.get_gauge().value()
                + metric.get_histogram().get_sample_count() as f64
        })
        .sum()
}

#[tokio::test]
async fn a_scale_up_is_observed() {
    events("web", 2, Some(160)).await;

    let reconcile = [("action", "scale_up"), ("error", "none")];
    assert_eq!(value("reconciliations_total", &reconcile), 1.0);
    assert_eq!(value("reconciliation_duration_seconds", &reconcile), 1.0);
    let metric = [
        ("action", "scale_up"),
        ("error", "none"),
        ("metric_type", "Resource"),
    ];
    assert_eq!(value("metric_computation_total", &metric), 1.0);
    assert_eq!(value("metric_computation_duration_seconds", &metric), 1.0);
    assert_eq!(
        value(
            "desired_replicas",
            &[("namespace", "default"), ("hpa_name", "web")]
        ),
        4.0
    );
    assert_eq!(value("num_horizontal_pod_autoscalers", &[]), 1.0);
}

#[tokio::test]
async fn a_failed_metric_is_an_internal_error() {
    events("web", 2, None).await;

    let labels = [("action", "none"), ("error", "internal")];
    assert_eq!(value("reconciliations_total", &labels), 1.0);
    assert_eq!(value("metric_computation_total", &labels), 1.0);
}

#[tokio::test]
async fn a_missing_target_is_an_internal_error() {
    events("absent", 2, Some(80)).await;

    let labels = [("action", "none"), ("error", "internal")];
    assert_eq!(value("reconciliations_total", &labels), 1.0);
}

/// `errSpec` (horizontal.go:504): an unknown metric source type.
#[tokio::test]
async fn an_unknown_metric_type_is_a_spec_error() {
    let mut metric = utilization_80();
    metric.metric_type = "Bogus".to_string();
    events_for("web", 2, Some(80), metric).await;

    assert_eq!(
        value(
            "metric_computation_total",
            &[("error", "spec"), ("metric_type", "Bogus")]
        ),
        1.0
    );
}

/// `computeReplicasForMetrics` wraps the first error with `%v`
/// (horizontal.go:348), so a partial failure is not `errSpec` for the reconcile.
#[tokio::test]
async fn a_partial_failure_is_an_internal_reconcile_error() {
    let mut unknown = utilization_80();
    unknown.metric_type = "Bogus".to_string();
    events_for_metrics("web", 2, Some(160), vec![utilization_80(), unknown]).await;

    assert_eq!(
        value(
            "reconciliations_total",
            &[("action", "scale_up"), ("error", "internal")]
        ),
        1.0
    );
    assert_eq!(value("metric_computation_total", &[("error", "spec")]), 1.0);
}

/// `monitor.Register()` in `NewHorizontalController`: the unlabelled gauge is
/// exposed before any HPA exists.
#[tokio::test]
async fn the_metrics_are_registered_with_the_controller() {
    let _controller = HorizontalPodAutoscalerController::with_metrics_client(
        Arc::new(MemoryStorage::new()),
        Arc::new(FakeMetricsClient::new()),
    );

    assert!(prometheus::default_registry().gather().iter().any(|f| {
        f.name() == "horizontal_pod_autoscaler_controller_num_horizontal_pod_autoscalers"
    }));
}

/// `schema.ParseGroupVersion` failing is `errSpec` (horizontal.go:786-789), and
/// the target is not scaled.
#[tokio::test]
async fn an_invalid_target_api_version_is_a_spec_error() {
    let target = CrossVersionObjectReference {
        kind: "Deployment".to_string(),
        name: "web".to_string(),
        api_version: Some("apps/v1/extra".to_string()),
    };
    let events = events_for_ref(target, 2, Some(160), vec![utilization_80()]).await;

    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].1, "FailedGetScale");
    assert_eq!(events[0].2, "unexpected GroupVersion string: apps/v1/extra");
    assert_eq!(
        value(
            "reconciliations_total",
            &[("action", "none"), ("error", "spec")]
        ),
        1.0
    );
}

//! The HorizontalPodAutoscaler controller's events: `eventRecorder` of
//! pkg/controller/podautoscaler/horizontal.go.

use crate::hpa::HorizontalPodAutoscalerController;
use kubernetes_rs_common::resources::{
    EventSource, EventType, HorizontalPodAutoscaler, MetricSpec, MetricTarget, ObjectReference,
};
use kubernetes_rs_storage::Storage;
use tracing::warn;

impl<S: Storage + 'static> HorizontalPodAutoscalerController<S> {
    /// A failure to record is logged and dropped: it must not mask the sync
    /// outcome.
    pub(crate) async fn record_hpa_event(
        &self,
        hpa: &HorizontalPodAutoscaler,
        event_type: EventType,
        reason: &str,
        message: &str,
    ) {
        let involved = ObjectReference {
            kind: Some("HorizontalPodAutoscaler".to_string()),
            namespace: hpa.metadata.namespace.clone(),
            name: Some(hpa.metadata.name.clone()),
            uid: Some(hpa.metadata.uid.clone()),
            api_version: Some("autoscaling/v2".to_string()),
            resource_version: hpa.metadata.resource_version.clone(),
            ..Default::default()
        };
        // `NewHorizontalController` (horizontal.go:147).
        let source = EventSource {
            component: "horizontal-pod-autoscaler".to_string(),
            host: None,
        };
        if let Err(e) = self
            .recorder
            .event(&involved, &source, event_type, reason, message)
            .await
        {
            warn!("failed to record {reason} event: {e}");
        }
    }
}

/// The `FailedGet*Metric` reason and error of one metric, and the prefix
/// `computeReplicasForMetric` returns it with (horizontal.go:466-508,
/// 612-640).
pub(crate) fn metric_failure(
    metric: &MetricSpec,
    error: &anyhow::Error,
) -> (&'static str, String, String) {
    let resource = metric.resource.as_ref().map(|r| r.name.as_str());
    let container = metric.container_resource.as_ref();
    match metric.metric_type.as_str() {
        "Object" => (
            "FailedGetObjectMetric",
            error.to_string(),
            "failed to get object metric value".to_string(),
        ),
        "Pods" => (
            "FailedGetPodsMetric",
            error.to_string(),
            "failed to get pods metric value".to_string(),
        ),
        "Resource" => {
            let name = resource.unwrap_or_default();
            (
                "FailedGetResourceMetric",
                resource_error(metric.resource.as_ref().map(|r| &r.target), name, error),
                format!("failed to get {name} resource metric value"),
            )
        }
        "ContainerResource" => {
            let name = container.map(|c| c.name.as_str()).unwrap_or_default();
            let container = container.map(|c| c.container.as_str()).unwrap_or_default();
            (
                "FailedGetContainerResourceMetric",
                resource_error(
                    metric.container_resource.as_ref().map(|r| &r.target),
                    name,
                    error,
                ),
                format!("failed to get {container} container metric value"),
            )
        }
        "External" => {
            let name = metric
                .external
                .as_ref()
                .map(|e| e.metric.name.as_str())
                .unwrap_or_default();
            (
                "FailedGetExternalMetric",
                error.to_string(),
                format!("failed to get {name} external metric value"),
            )
        }
        other => (
            "InvalidMetricSourceType",
            format!("unknown metric source type \"{other}\""),
            String::new(),
        ),
    }
}

/// The error of `computeStatusForResourceMetricGeneric` (horizontal.go:612-636);
/// a target with no value set is reported as is.
fn resource_error(target: Option<&MetricTarget>, resource: &str, error: &anyhow::Error) -> String {
    match target {
        Some(t) if t.average_value.is_some() => format!("failed to get {resource} usage: {error}"),
        Some(t) if t.average_utilization.is_some() => {
            format!("failed to get {resource} utilization: {error}")
        }
        _ => error.to_string(),
    }
}

/// The `metricNameProposal` of a computed metric, as it appears in the
/// `%s above target` rescale reason (horizontal.go:545-750).
pub(crate) fn metric_name(metric: &MetricSpec) -> String {
    use crate::hpa::go_label_selector_string;
    match metric.metric_type.as_str() {
        "Resource" => metric
            .resource
            .as_ref()
            .map(|r| resource_metric_name(&r.name, "", &r.target))
            .unwrap_or_default(),
        "ContainerResource" => metric
            .container_resource
            .as_ref()
            .map(|r| resource_metric_name(&r.name, "container ", &r.target))
            .unwrap_or_default(),
        "Pods" => metric
            .pods
            .as_ref()
            .map(|p| format!("pods metric {}", p.metric.name))
            .unwrap_or_default(),
        "Object" => metric
            .object
            .as_ref()
            .map(|o| {
                if o.target.target_type == "AverageValue" {
                    // Upstream's wording for an Object AverageValue target.
                    format!(
                        "external metric {}({})",
                        o.metric.name,
                        go_label_selector_string(o.metric.selector.as_ref())
                    )
                } else {
                    format!("{} metric {}", o.described_object.kind, o.metric.name)
                }
            })
            .unwrap_or_default(),
        "External" => metric
            .external
            .as_ref()
            .map(|e| {
                format!(
                    "external metric {}({})",
                    e.metric.name,
                    go_label_selector_string(e.metric.selector.as_ref())
                )
            })
            .unwrap_or_default(),
        _ => String::new(),
    }
}

/// `computeStatusForResourceMetricGeneric` (horizontal.go:606-662): an
/// `averageValue` target is named for the raw resource, whatever its source.
fn resource_metric_name(resource: &str, container: &str, target: &MetricTarget) -> String {
    if target.average_value.is_some() {
        format!("{resource} resource")
    } else {
        format!("{resource} {container}resource utilization (percentage of request)")
    }
}

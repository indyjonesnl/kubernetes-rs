//! `/metrics/resources`: the requests and limits of the cluster's pods as the
//! scheduler and kubelet see them.
//!
//! Port of `pkg/scheduler/metrics/resources/resources.go` and of the route in
//! `cmd/kube-scheduler/app/server.go:356-366` (release-1.35).

use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Router;
use kubernetes_rs_common::promhttp;
use kubernetes_rs_common::quota::{is_hugepage_resource_name, pod_limits, pod_requests};
use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_common::types::Phase;
use prometheus::{proto::MetricFamily, Encoder, GaugeVec, Opts, Registry, TextEncoder};
use std::sync::Arc;

const LABELS: [&str; 7] = [
    "namespace",
    "pod",
    "node",
    "scheduler",
    "priority",
    "resource",
    "unit",
];

fn gauge(registry: &Registry, name: &str, help: &str) -> GaugeVec {
    let gauge = GaugeVec::new(Opts::new(name, help), &LABELS).expect("valid metric");
    registry
        .register(Box::new(gauge.clone()))
        .expect("registered once per registry");
    gauge
}

/// The units of `CollectWithStability` (resources.go:118-135).
fn unit(resource: &str) -> &'static str {
    match resource {
        "cpu" => "cores",
        "memory" | "storage" | "ephemeral-storage" => "bytes",
        _ if is_hugepage_resource_name(resource) => "bytes",
        // `v1helper.IsAttachableVolumeResourceName`.
        _ if resource.starts_with("attachable-volumes-") => "integer",
        _ => "",
    }
}

/// `podRequestsAndLimitsByLifecycle` (resources.go:185-197): an unscheduled
/// pod cannot be terminal.
fn is_terminal(pod: &Pod) -> bool {
    let bound = pod
        .spec
        .as_ref()
        .and_then(|s| s.node_name.as_deref())
        .is_some_and(|n| !n.is_empty());
    bound
        && matches!(
            pod.status.as_ref().and_then(|s| s.phase.as_ref()),
            Some(Phase::Succeeded | Phase::Failed)
        )
}

/// `resources.Handler` over `pods` (the pod lister), in the text format.
pub fn collect(pods: &[Pod]) -> String {
    let mut buffer = Vec::new();
    TextEncoder::new()
        .encode(&gather(pods), &mut buffer)
        .expect("text encoding of gauges");
    String::from_utf8(buffer).expect("the text format is UTF-8")
}

/// The collector's families. The registry is rebuilt per scrape, as upstream's
/// custom collector reports only the pods that exist now.
fn gather(pods: &[Pod]) -> Vec<MetricFamily> {
    let registry = Registry::new();
    let requests = gauge(
        &registry,
        "kube_pod_resource_request",
        "[STABLE] Resources requested by workloads on the cluster, broken down by pod. This shows the resource usage the scheduler and kubelet expect per pod for resources along with the unit for the resource if any.",
    );
    let limits = gauge(
        &registry,
        "kube_pod_resource_limit",
        "[STABLE] Resources limit for workloads on the cluster, broken down by pod. This shows the resource usage the scheduler and kubelet expect per pod for resources along with the unit for the resource if any.",
    );

    for pod in pods.iter().filter(|p| !is_terminal(p)) {
        let spec = pod.spec.as_ref();
        let namespace = pod.metadata.namespace.as_deref().unwrap_or("");
        let node = spec.and_then(|s| s.node_name.as_deref()).unwrap_or("");
        let scheduler = spec.and_then(|s| s.scheduler_name.as_deref()).unwrap_or("");
        let priority = spec
            .and_then(|s| s.priority)
            .map(|p| p.to_string())
            .unwrap_or_default();
        for (gauge, total) in [(&requests, pod_requests(pod)), (&limits, pod_limits(pod))] {
            for (resource, value) in total.iter().filter(|(_, v)| !v.is_zero()) {
                gauge
                    .with_label_values(&[
                        namespace,
                        &pod.metadata.name,
                        node,
                        scheduler,
                        &priority,
                        resource,
                        unit(resource),
                    ])
                    .set(value.as_approximate_f64());
            }
        }
    }

    registry.gather()
}

/// The `promhttp` response for `pods`, stamped with the process start
/// (`processStartedAt`, component-base/metrics/http.go).
fn scrape(pods: &[Pod], request: &HeaderMap, started: i64) -> Response {
    let accept = request
        .get(header::ACCEPT)
        .and_then(|h| h.to_str().ok())
        .unwrap_or_default();
    let (content_type, mut body) = match promhttp::encode(&gather(pods), accept) {
        Ok(encoded) => encoded,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("An error has occurred while serving metrics:\n\n{e}\n"),
            )
                .into_response()
        }
    };
    let gzip = promhttp::wants_gzip(
        request
            .get_all(header::ACCEPT_ENCODING)
            .iter()
            .filter_map(|h| h.to_str().ok()),
    );
    if gzip {
        body = promhttp::gzip(&body);
    }
    let mut response = (
        [
            ("Content-Type", content_type),
            ("Process-Start-Time-Unix", started.to_string()),
        ],
        body,
    )
        .into_response();
    if gzip {
        response
            .headers_mut()
            .insert(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
    }
    response
}

/// The `/metrics/resources` route of `installMetricHandler`: only the leader
/// reports, the others answer with an empty body. `DELETE` answers as
/// `metrics.HandlerWithReset` does; there is no state to reset.
pub fn router(
    is_leader: Arc<dyn Fn() -> bool + Send + Sync>,
    pods: Arc<dyn Fn() -> Vec<Pod> + Send + Sync>,
) -> Router {
    let started = kubernetes_rs_common::slis::process_start_time()
        .map_or_else(|| chrono::Utc::now().timestamp(), |s| s as i64);
    Router::new().route(
        "/metrics/resources",
        axum::routing::any(move |method: Method, headers: HeaderMap| {
            let response = if !is_leader() {
                StatusCode::OK.into_response()
            } else if method == Method::DELETE {
                "metrics reset\n".into_response()
            } else {
                scrape(&pods(), &headers, started)
            };
            async move { response }
        }),
    )
}

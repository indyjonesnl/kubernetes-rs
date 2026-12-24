//! Port of `pkg/scheduler/metrics/resources/resources_test.go`.

use axum::body::Body;
use axum::http::Request;
use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_scheduler::metrics_resources::{collect, router};
use serde_json::{json, Value};
use std::sync::Arc;
use tower::ServiceExt;

const LIMIT_HEADER: &str = "# HELP kube_pod_resource_limit [STABLE] Resources limit for workloads on the cluster, broken down by pod. This shows the resource usage the scheduler and kubelet expect per pod for resources along with the unit for the resource if any.\n# TYPE kube_pod_resource_limit gauge\n";
const REQUEST_HEADER: &str = "# HELP kube_pod_resource_request [STABLE] Resources requested by workloads on the cluster, broken down by pod. This shows the resource usage the scheduler and kubelet expect per pod for resources along with the unit for the resource if any.\n# TYPE kube_pod_resource_request gauge\n";

fn pod(name: &str, spec: Value, status: Value) -> Pod {
    serde_json::from_value(json!({
        "metadata": {"namespace": "test", "name": name},
        "spec": spec,
        "status": status,
    }))
    .unwrap()
}

fn container(requests: Value, limits: Value) -> Value {
    json!({"name": "c", "image": "i", "resources": {"requests": requests, "limits": limits}})
}

fn line(kind: &str, node: &str, pod: &str, resource: &str, unit: &str, value: &str) -> String {
    format!(
        "kube_pod_resource_{kind}{{namespace=\"test\",node=\"{node}\",pod=\"{pod}\",priority=\"\",resource=\"{resource}\",scheduler=\"\",unit=\"{unit}\"}} {value}\n"
    )
}

/// `Test_podResourceCollector_Handler`.
#[test]
fn reports_requests_and_limits_per_resource() {
    let p = pod(
        "foo",
        json!({
            "nodeName": "node-one",
            "initContainers": [container(
                json!({"cpu": "2", "custom": "3"}), json!({"memory": "1G", "custom": "5"}))],
            "containers": [container(
                json!({"cpu": "1", "custom": "0"}), json!({"memory": "2.5Gi", "custom": "6"}))],
        }),
        json!({}),
    );
    let expected = [
        LIMIT_HEADER.to_string(),
        line("limit", "node-one", "foo", "custom", "", "6"),
        line("limit", "node-one", "foo", "memory", "bytes", "2684354560"),
        REQUEST_HEADER.to_string(),
        line("request", "node-one", "foo", "cpu", "cores", "2"),
        line("request", "node-one", "foo", "custom", "", "3"),
    ]
    .concat();
    assert_eq!(collect(&[p]), expected);
}

/// "terminal pods are excluded": the phase only counts once a node is set.
#[test]
fn excludes_terminal_pods() {
    let cpu = json!({"containers": [container(json!({"cpu": "1"}), json!({}))]});
    let bound = json!({"nodeName": "node-one", "containers": cpu["containers"]});
    let pods = [
        pod("unscheduled", cpu.clone(), json!({"phase": "Succeeded"})),
        pod("succeeded", bound.clone(), json!({"phase": "Succeeded"})),
        pod("failed", bound.clone(), json!({"phase": "Failed"})),
        pod("unknown", bound, json!({"phase": "Unknown"})),
    ];
    let expected = [
        REQUEST_HEADER.to_string(),
        line("request", "", "unscheduled", "cpu", "cores", "1"),
        line("request", "node-one", "unknown", "cpu", "cores", "1"),
    ]
    .concat();
    assert_eq!(collect(&pods), expected);
}

/// "zero resource should be excluded", "optional field labels" and the units
/// of the remaining resource names.
#[test]
fn labels_units_and_zero_values() {
    assert_eq!(collect(&[]), "");
    let zero = json!({"containers": [container(json!({"cpu": "0"}), json!({"cpu": "0"}))]});
    assert_eq!(collect(&[pod("z", zero, json!({}))]), "");

    let p = pod(
        "foo",
        json!({
            "schedulerName": "default-scheduler", "priority": 0, "nodeName": "node-one",
            "containers": [container(json!({
                "ephemeral-storage": "1", "hugepages-2Mi": "2Mi",
                "attachable-volumes-x": "3", "storage": "4",
            }), json!({}))],
        }),
        json!({}),
    );
    let body = collect(&[p]);
    for (resource, unit, value) in [
        ("attachable-volumes-x", "integer", "3"),
        ("ephemeral-storage", "bytes", "1"),
        ("hugepages-2Mi", "bytes", "2097152"),
        ("storage", "bytes", "4"),
    ] {
        let want = format!(
            "kube_pod_resource_request{{namespace=\"test\",node=\"node-one\",pod=\"foo\",priority=\"0\",resource=\"{resource}\",scheduler=\"default-scheduler\",unit=\"{unit}\"}} {value}\n"
        );
        assert!(body.contains(&want), "missing {want} in {body}");
    }
}

/// `installMetricHandler` (server.go:361-366): a follower answers nothing.
#[tokio::test]
async fn only_the_leader_reports() {
    let cpu = json!({"containers": [container(json!({"cpu": "1"}), json!({}))]});
    let pods = vec![pod("foo", cpu, json!({}))];
    for leader in [true, false] {
        let pods = pods.clone();
        let app = router(Arc::new(move || leader), Arc::new(move || pods.clone()));
        let response = app
            .oneshot(
                Request::get("/metrics/resources")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(
            body.starts_with(b"# HELP kube_pod_resource_request"),
            leader
        );
        assert_eq!(body.is_empty(), !leader);
    }
}

/// `metrics.HandlerWithReset`: a DELETE resets instead of reporting.
#[tokio::test]
async fn delete_answers_metrics_reset() {
    let app = router(Arc::new(|| true), Arc::new(Vec::new));
    let response = app
        .oneshot(
            Request::delete("/metrics/resources")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(&body[..], b"metrics reset\n");
}

/// `metrics.HandlerWithReset` is a `promhttp` handler: it negotiates the
/// format and the compression, and stamps the process start time.
#[tokio::test]
async fn negotiates_format_and_compression_like_promhttp() {
    let cpu = json!({"containers": [container(json!({"cpu": "1"}), json!({}))]});
    let pods = vec![pod("foo", cpu, json!({}))];
    let app = router(Arc::new(|| true), Arc::new(move || pods.clone()));
    let response = app
        .oneshot(
            Request::get("/metrics/resources")
                .header(
                    "Accept",
                    "application/vnd.google.protobuf; proto=io.prometheus.client.MetricFamily; encoding=delimited",
                )
                .header("Accept-Encoding", "gzip")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let headers = response.headers().clone();
    assert!(headers["content-type"]
        .to_str()
        .unwrap()
        .starts_with("application/vnd.google.protobuf;"));
    assert_eq!(headers["content-encoding"], "gzip");
    assert!(headers.contains_key("process-start-time-unix"));
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(&body[..2], &[0x1f, 0x8b]);
}

/// `processStartedAt` (component-base/metrics/http.go `init`): the header
/// carries when the process started, not when the handler was set up.
#[tokio::test]
async fn process_start_header_predates_the_router() {
    tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
    let built = chrono::Utc::now().timestamp();
    let app = router(Arc::new(|| true), Arc::new(Vec::new));
    let response = app
        .oneshot(
            Request::get("/metrics/resources")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let started: i64 = response.headers()["process-start-time-unix"]
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(started < built, "{started} is not before {built}");
}

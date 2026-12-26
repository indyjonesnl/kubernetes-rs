//! The conditions `reconcileAutoscaler` sets (horizontal.go, `setCondition`).

use crate::pods::{readings, seed_pods};
use kubernetes_rs_common::resources::{Deployment, HorizontalPodAutoscaler};
use kubernetes_rs_controller_hpa::hpa::HorizontalPodAutoscalerController;
use kubernetes_rs_controller_hpa::hpa_metrics_client::FakeMetricsClient;
use kubernetes_rs_storage::{build_key, MemoryStorage, Storage};
use serde_json::json;
use std::sync::Arc;

/// Reconciles HPA `web` (cpu utilization 80, 1..=`max`) once over a Deployment
/// `web` of `replicas` and returns it.
async fn reconcile(
    replicas: i32,
    max: i32,
    cpu: Option<i64>,
    behavior: serde_json::Value,
    status: serde_json::Value,
    target: &str,
) -> HorizontalPodAutoscaler {
    let storage = Arc::new(MemoryStorage::new());
    let deployment: Deployment = serde_json::from_value(json!({
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": {"name": "web", "namespace": "default"},
        "spec": {
            "replicas": replicas,
            "selector": {"matchLabels": {"app": "web"}},
            "template": {"metadata": {"labels": {"app": "web"}}, "spec": {"containers": []}}
        }
    }))
    .unwrap();
    storage
        .create(
            &build_key("deployments", Some("default"), "web"),
            &deployment,
        )
        .await
        .unwrap();
    let mut hpa: HorizontalPodAutoscaler = serde_json::from_value(json!({
        "apiVersion": "autoscaling/v2",
        "kind": "HorizontalPodAutoscaler",
        "metadata": {"name": "web", "namespace": "default"},
        "spec": {
            "scaleTargetRef": {"apiVersion": "apps/v1", "kind": "Deployment", "name": target},
            "minReplicas": 1,
            "maxReplicas": max,
            "metrics": [{"type": "Resource", "resource": {"name": "cpu",
                "target": {"type": "Utilization", "averageUtilization": 80}}}]
        }
    }))
    .unwrap();
    hpa.spec.behavior = serde_json::from_value(behavior).unwrap();
    hpa.status = serde_json::from_value(status).unwrap();
    let key = build_key("horizontalpodautoscalers", Some("default"), "web");
    storage.create(&key, &hpa).await.unwrap();

    seed_pods(&storage, replicas as usize).await;
    let mut fake = FakeMetricsClient::new();
    if let Some(cpu) = cpu {
        fake.resource.insert("cpu".to_string(), readings(cpu));
    }
    HorizontalPodAutoscalerController::with_metrics_client(storage.clone(), Arc::new(fake))
        .reconcile_all()
        .await
        .unwrap();
    storage.get(&key).await.unwrap()
}

/// `(type, status, reason)` of each condition, in the order they were set.
fn conditions(hpa: &HorizontalPodAutoscaler) -> Vec<(&str, &str, &str)> {
    hpa.status
        .as_ref()
        .and_then(|s| s.conditions.as_deref())
        .unwrap_or_default()
        .iter()
        .map(|c| {
            (
                c.condition_type.as_str(),
                c.status.as_str(),
                c.reason.as_deref().unwrap_or_default(),
            )
        })
        .collect()
}

fn message<'a>(hpa: &'a HorizontalPodAutoscaler, condition_type: &str) -> &'a str {
    hpa.status
        .as_ref()
        .and_then(|s| s.conditions.as_deref())
        .unwrap_or_default()
        .iter()
        .find(|c| c.condition_type == condition_type)
        .and_then(|c| c.message.as_deref())
        .unwrap_or_default()
}

fn none() -> serde_json::Value {
    serde_json::Value::Null
}

/// horizontal.go:934, :358, :1281 (`ScaleUpLimit`).
#[tokio::test]
async fn a_rescale_capped_by_the_scale_up_limit() {
    let hpa = reconcile(3, 10, Some(400), none(), none(), "web").await;
    assert_eq!(
        conditions(&hpa),
        [
            ("AbleToScale", "True", "SucceededRescale"),
            ("ScalingActive", "True", "ValidMetricFound"),
            ("ScalingLimited", "True", "ScaleUpLimit"),
        ]
    );
    assert_eq!(
        message(&hpa, "AbleToScale"),
        "the HPA controller was able to update the target scale to 6"
    );
    assert_eq!(
        message(&hpa, "ScalingActive"),
        "the HPA was able to successfully calculate a replica count from \
         cpu resource utilization (percentage of request)"
    );
    assert_eq!(
        message(&hpa, "ScalingLimited"),
        "the desired replica count is increasing faster than the maximum scale rate"
    );
}

/// horizontal.go:1005-1009: the recorded initial recommendation holds the
/// count up.
#[tokio::test]
async fn a_held_downscale_is_scale_down_stabilized() {
    let hpa = reconcile(4, 10, Some(10), none(), none(), "web").await;
    assert_eq!(
        conditions(&hpa),
        [
            ("AbleToScale", "True", "ScaleDownStabilized"),
            ("ScalingActive", "True", "ValidMetricFound"),
            ("ScalingLimited", "False", "DesiredWithinRange"),
        ]
    );
    assert_eq!(
        message(&hpa, "AbleToScale"),
        "recent recommendations were higher than current one, \
         applying the highest recent recommendation"
    );
}

/// horizontal.go:1250-1252 (`ScaleDownLimit`).
#[tokio::test]
async fn a_rescale_capped_by_a_scale_down_policy() {
    let behavior = json!({
        "scaleUp": {"stabilizationWindowSeconds": 0, "selectPolicy": "Max",
            "policies": [{"type": "Pods", "value": 4, "periodSeconds": 15}]},
        "scaleDown": {"stabilizationWindowSeconds": 0, "selectPolicy": "Max",
            "policies": [{"type": "Pods", "value": 1, "periodSeconds": 60}]}
    });
    let hpa = reconcile(4, 10, Some(10), behavior, none(), "web").await;
    assert_eq!(
        conditions(&hpa),
        [
            ("AbleToScale", "True", "SucceededRescale"),
            ("ScalingActive", "True", "ValidMetricFound"),
            ("ScalingLimited", "True", "ScaleDownLimit"),
        ]
    );
}

/// horizontal.go:846-848: no metric is consulted, so only `AbleToScale` is set.
#[tokio::test]
async fn above_max_replicas_leaves_the_other_conditions_unset() {
    let hpa = reconcile(12, 10, None, none(), none(), "web").await;
    assert_eq!(
        conditions(&hpa),
        [("AbleToScale", "True", "SucceededRescale")]
    );
}

fn previous_status() -> serde_json::Value {
    json!({
        "currentReplicas": 2,
        "desiredReplicas": 7,
        "conditions": [{"type": "ScalingLimited", "status": "True",
            "reason": "TooManyReplicas"}]
    })
}

/// horizontal.go:783-813: nothing but `AbleToScale` is written.
#[tokio::test]
async fn a_missing_target_sets_only_able_to_scale() {
    let hpa = reconcile(2, 10, None, none(), previous_status(), "absent").await;
    assert_eq!(
        conditions(&hpa),
        [
            ("ScalingLimited", "True", "TooManyReplicas"),
            ("AbleToScale", "False", "FailedGetScale"),
        ]
    );
    assert!(message(&hpa, "AbleToScale")
        .starts_with("the HPA controller was unable to get the target's current scale: "));
    assert_eq!(hpa.status.as_ref().unwrap().desired_replicas, 7);
}

/// horizontal.go:354-357 and :1413-1416: the first invalid metric's condition,
/// the current count of the scale and the previous desired count.
#[tokio::test]
async fn a_failed_metric_keeps_the_desired_count() {
    let hpa = reconcile(3, 10, None, none(), previous_status(), "web").await;
    assert_eq!(
        conditions(&hpa),
        [
            ("ScalingLimited", "True", "TooManyReplicas"),
            ("AbleToScale", "True", "SucceededGetScale"),
            ("ScalingActive", "False", "FailedGetResourceMetric"),
        ]
    );
    assert!(message(&hpa, "ScalingActive").starts_with(
        "the HPA was unable to compute the replica count: failed to get cpu utilization: "
    ));
    let status = hpa.status.as_ref().unwrap();
    assert_eq!((status.current_replicas, status.desired_replicas), (3, 7));
}

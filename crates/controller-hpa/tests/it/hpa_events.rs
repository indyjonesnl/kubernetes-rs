//! `eventRecorder` of pkg/controller/podautoscaler/horizontal.go.

use crate::pods::{readings, seed_pods};
use kubernetes_rs_common::resources::{
    ContainerResourceMetricSource, CrossVersionObjectReference, Deployment, DeploymentSpec, Event,
    HorizontalPodAutoscaler, HorizontalPodAutoscalerSpec, MetricSpec, MetricTarget,
    ResourceMetricSource,
};
use kubernetes_rs_common::types::{LabelSelector, ObjectMeta};
use kubernetes_rs_controller_hpa::hpa::HorizontalPodAutoscalerController;
use kubernetes_rs_controller_hpa::hpa_metrics_client::FakeMetricsClient;
use kubernetes_rs_storage::{build_key, MemoryStorage, Storage};
use std::collections::HashMap;
use std::sync::Arc;

/// Reconciles one HPA on cpu utilization 80 over a Deployment `web` of
/// `replicas` and returns the recorded `(type, reason, message)`, sorted.
async fn events(target: &str, replicas: i32, cpu: Option<i32>) -> Vec<(String, String, String)> {
    events_for(target, replicas, cpu, utilization_80()).await
}

fn utilization_80() -> MetricSpec {
    MetricSpec {
        metric_type: "Resource".to_string(),
        resource: Some(ResourceMetricSource {
            name: "cpu".to_string(),
            target: MetricTarget {
                target_type: "Utilization".to_string(),
                value: None,
                average_value: None,
                average_utilization: Some(80),
            },
        }),
        pods: None,
        object: None,
        external: None,
        container_resource: None,
    }
}

async fn events_for(
    target: &str,
    replicas: i32,
    cpu: Option<i32>,
    metric: MetricSpec,
) -> Vec<(String, String, String)> {
    let storage = Arc::new(MemoryStorage::new());
    let mut deployment = Deployment::new(
        "web",
        DeploymentSpec {
            replicas: Some(replicas),
            selector: Some(LabelSelector {
                match_labels: Some(HashMap::from([("app".to_string(), "web".to_string())])),
                match_expressions: None,
            }),
            ..DeploymentSpec::default()
        },
    );
    deployment.metadata = ObjectMeta::new("web").with_namespace("default");
    storage
        .create(
            &build_key("deployments", Some("default"), "web"),
            &deployment,
        )
        .await
        .unwrap();

    let hpa = HorizontalPodAutoscaler::new(
        "web",
        "default",
        HorizontalPodAutoscalerSpec {
            scale_target_ref: CrossVersionObjectReference {
                kind: "Deployment".to_string(),
                name: target.to_string(),
                api_version: Some("apps/v1".to_string()),
            },
            min_replicas: Some(1),
            max_replicas: 10,
            metrics: Some(vec![metric]),
            behavior: None,
        },
    );
    storage
        .create(
            &build_key("horizontalpodautoscalers", Some("default"), "web"),
            &hpa,
        )
        .await
        .unwrap();

    seed_pods(&storage, replicas as usize).await;
    let mut fake = FakeMetricsClient::new();
    if let Some(cpu) = cpu {
        fake.resource
            .insert("cpu".to_string(), readings(i64::from(cpu)));
    }
    HorizontalPodAutoscalerController::with_metrics_client(storage.clone(), Arc::new(fake))
        .reconcile_all()
        .await
        .unwrap();

    let events: Vec<Event> = storage.list("/registry/events/").await.unwrap();
    let mut out: Vec<_> = events
        .into_iter()
        .map(|e| {
            assert_eq!(e.source.component, "horizontal-pod-autoscaler");
            assert_eq!(
                e.involved_object.kind.as_deref(),
                Some("HorizontalPodAutoscaler")
            );
            (format!("{:?}", e.event_type), e.reason, e.message)
        })
        .collect();
    out.sort();
    out
}

fn event(kind: &str, reason: &str, message: &str) -> (String, String, String) {
    (kind.to_string(), reason.to_string(), message.to_string())
}

#[tokio::test]
async fn a_rescale_above_target_records_successful_rescale() {
    assert_eq!(
        events("web", 2, Some(160)).await,
        vec![event(
            "Normal",
            "SuccessfulRescale",
            "New size: 4; reason: cpu resource utilization (percentage of request) above target"
        )]
    );
}

#[tokio::test]
async fn a_rescale_to_the_bounds_names_the_bound() {
    assert_eq!(
        events("web", 20, None).await,
        vec![event(
            "Normal",
            "SuccessfulRescale",
            "New size: 10; reason: Current number of replicas above Spec.MaxReplicas"
        )]
    );
}

#[tokio::test]
async fn a_failed_metric_records_both_warnings() {
    let got = events("web", 2, None).await;
    let reasons: Vec<_> = got
        .iter()
        .map(|(t, r, _)| (t.as_str(), r.as_str()))
        .collect();
    assert_eq!(
        reasons,
        vec![
            ("Warning", "FailedComputeMetricsReplicas"),
            ("Warning", "FailedGetResourceMetric"),
        ]
    );
    assert!(
        got[0].2.starts_with(
            "invalid metrics (1 invalid out of 1), first error is: \
             failed to get cpu resource metric value: failed to get cpu utilization: "
        ),
        "{}",
        got[0].2
    );
    assert!(
        got[1].2.starts_with("failed to get cpu utilization: "),
        "{}",
        got[1].2
    );
}

#[tokio::test]
async fn a_missing_target_records_failed_get_scale() {
    let got = events("absent", 2, Some(80)).await;
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(
        (got[0].0.as_str(), got[0].1.as_str()),
        ("Warning", "FailedGetScale")
    );
}

#[tokio::test]
async fn an_average_value_target_is_named_for_the_raw_resource() {
    let expected = vec![event(
        "Normal",
        "SuccessfulRescale",
        "New size: 4; reason: cpu resource above target",
    )];
    let target = MetricTarget {
        target_type: "AverageValue".to_string(),
        value: None,
        average_value: Some("100m".to_string()),
        average_utilization: None,
    };

    let mut resource = utilization_80();
    resource.resource.as_mut().unwrap().target = target.clone();
    assert_eq!(events_for("web", 2, Some(160), resource).await, expected);

    let container = MetricSpec {
        metric_type: "ContainerResource".to_string(),
        resource: None,
        container_resource: Some(ContainerResourceMetricSource {
            name: "cpu".to_string(),
            container: "c".to_string(),
            target,
        }),
        ..utilization_80()
    };
    assert_eq!(events_for("web", 2, Some(160), container).await, expected);
}

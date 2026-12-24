//! Unit tests moved from `src/controllers/hpa.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use anyhow::Result;
    pub use chrono::Utc;
    pub use kubernetes_rs_common::resources::autoscaling::ResourceMetricStatus;
    pub use kubernetes_rs_common::resources::{
        Deployment, HorizontalPodAutoscaler, HorizontalPodAutoscalerCondition,
        HorizontalPodAutoscalerStatus, MetricSpec, MetricStatus, MetricValueStatus, ReplicaSet,
        StatefulSet,
    };
    pub use kubernetes_rs_controller_core::worker_pool::spawn_workers;
    pub use kubernetes_rs_controller_hpa::hpa_metrics_client::{
        format_milli_quantity, FakeMetricsClient, HttpMetricsClient, HttpMetricsConfig,
        MetricsClient, PodMetricsInfo,
    };
    pub use kubernetes_rs_controller_hpa::hpa_replica_calculator as calc;
    pub use kubernetes_rs_storage::{build_key, build_prefix, extract_key, Storage, WorkQueue};
    pub use std::sync::Arc;
    pub use tracing::{debug, error, info, warn};
}

mod tests {
    use super::__parent::*;
    use crate::pods::{readings, seed_pods};
    use kubernetes_rs_common::resources::{
        CrossVersionObjectReference, DeploymentSpec, HorizontalPodAutoscalerSpec, MetricSpec,
        MetricTarget, ResourceMetricSource,
    };
    use kubernetes_rs_common::types::{LabelSelector, ObjectMeta};
    use kubernetes_rs_controller_hpa::hpa::*;
    use kubernetes_rs_controller_hpa::hpa_metrics_client::FakeMetricsClient;
    use kubernetes_rs_storage::MemoryStorage;
    use std::collections::HashMap;
    use std::sync::Arc;

    fn controller_with_cpu_util(
        storage: std::sync::Arc<MemoryStorage>,
        utilization: i32,
    ) -> HorizontalPodAutoscalerController<MemoryStorage> {
        let mut fake = FakeMetricsClient::new();
        fake.resource
            .insert("cpu".to_string(), readings(i64::from(utilization)));
        HorizontalPodAutoscalerController::with_metrics_client(storage, std::sync::Arc::new(fake))
    }

    /// Storage holding the `Deployment` the tests' `scaleTargetRef` points at.
    /// `calculate_replicas_for_metric` reads the target's selector, and a
    /// target that cannot be read is an error (horizontal.go:807-815), so it must exist.
    async fn seeded_storage(pods: usize) -> std::sync::Arc<MemoryStorage> {
        let storage = std::sync::Arc::new(MemoryStorage::new());
        let mut deployment = Deployment::new(
            "web-app",
            DeploymentSpec {
                selector: Some(LabelSelector {
                    match_labels: Some(HashMap::from([("app".to_string(), "web".to_string())])),
                    match_expressions: None,
                }),
                ..DeploymentSpec::default()
            },
        );
        deployment.metadata = ObjectMeta::new("web-app").with_namespace("default");
        storage
            .create(
                &build_key("deployments", Some("default"), "web-app"),
                &deployment,
            )
            .await
            .unwrap();
        seed_pods(&storage, pods).await;
        storage
    }

    #[tokio::test]
    async fn test_get_current_replicas_deployment() {
        let storage = Arc::new(MemoryStorage::new());
        let controller = HorizontalPodAutoscalerController::new(storage.clone());

        // Create a deployment
        let mut deployment = Deployment {
            type_meta: kubernetes_rs_common::types::TypeMeta {
                kind: "Deployment".to_string(),
                api_version: "apps/v1".to_string(),
            },
            metadata: ObjectMeta::new("web-app").with_namespace("default"),
            spec: DeploymentSpec {
                replicas: Some(3),
                selector: Some(kubernetes_rs_common::types::LabelSelector {
                    match_labels: Some(HashMap::from([("app".to_string(), "web".to_string())])),
                    match_expressions: None,
                }),
                template: kubernetes_rs_common::resources::PodTemplateSpec {
                    metadata: Some(ObjectMeta::new("web-pod")),
                    spec: kubernetes_rs_common::resources::PodSpec {
                        containers: vec![],
                        init_containers: None,
                        restart_policy: None,
                        node_selector: None,
                        node_name: None,
                        volumes: None,
                        affinity: None,
                        tolerations: None,
                        service_account_name: None,
                        service_account: None,
                        priority: None,
                        priority_class_name: None,
                        hostname: None,
                        subdomain: None,
                        host_network: None,
                        host_pid: None,
                        host_ipc: None,
                        automount_service_account_token: None,
                        ephemeral_containers: None,
                        overhead: None,
                        scheduler_name: None,
                        topology_spread_constraints: None,
                        resource_claims: None,
                        active_deadline_seconds: None,
                        dns_policy: None,
                        dns_config: None,
                        security_context: None,
                        image_pull_secrets: None,
                        share_process_namespace: None,
                        readiness_gates: None,
                        runtime_class_name: None,
                        enable_service_links: None,
                        preemption_policy: None,
                        host_users: None,
                        set_hostname_as_fqdn: None,
                        termination_grace_period_seconds: None,
                        host_aliases: None,
                        os: None,
                        scheduling_gates: None,
                        resources: None,
                        ..Default::default()
                    },
                },
                strategy: None,
                min_ready_seconds: None,
                revision_history_limit: None,
                paused: None,
                progress_deadline_seconds: None,
            },
            status: None,
        };
        deployment.metadata.ensure_uid();
        deployment.metadata.ensure_creation_timestamp();

        let key = build_key("deployments", Some("default"), "web-app");
        storage.create(&key, &deployment).await.unwrap();

        let target_ref = CrossVersionObjectReference {
            kind: "Deployment".to_string(),
            name: "web-app".to_string(),
            api_version: Some("apps/v1".to_string()),
        };

        let replicas = controller
            .get_current_replicas("default", &target_ref)
            .await
            .unwrap();
        assert_eq!(replicas, 3);
    }

    #[tokio::test]
    async fn test_calculate_desired_replicas_with_bounds() {
        let storage = seeded_storage(1).await;
        let controller = controller_with_cpu_util(storage, 85);

        let spec = HorizontalPodAutoscalerSpec {
            scale_target_ref: CrossVersionObjectReference {
                kind: "Deployment".to_string(),
                name: "web-app".to_string(),
                api_version: Some("apps/v1".to_string()),
            },
            min_replicas: Some(2),
            max_replicas: 10,
            metrics: Some(vec![MetricSpec {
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
            }]),
            behavior: None,
        };

        let hpa = HorizontalPodAutoscaler::new("test-hpa", "default", spec);

        // Test with current replicas = 1 (below min)
        let (desired, _) = controller
            .calculate_desired_replicas(&hpa, 1, "default")
            .await
            .unwrap();
        assert!(
            desired >= 2,
            "Desired replicas should be at least min_replicas (2), got {}",
            desired
        );

        // Test with current replicas = 20 (above max)
        let (desired, _) = controller
            .calculate_desired_replicas(&hpa, 20, "default")
            .await
            .unwrap();
        assert!(
            desired <= 10,
            "Desired replicas should be at most max_replicas (10), got {}",
            desired
        );
    }

    fn utilization_metric(name: &str, target: i32) -> MetricSpec {
        MetricSpec {
            metric_type: "Resource".to_string(),
            resource: Some(ResourceMetricSource {
                name: name.to_string(),
                target: MetricTarget {
                    target_type: "Utilization".to_string(),
                    value: None,
                    average_value: None,
                    average_utilization: Some(target),
                },
            }),
            pods: None,
            object: None,
            external: None,
            container_resource: None,
        }
    }

    /// Desired replicas for a cpu reading of `utilization`% against 80%, plus
    /// the metrics named in `metrics`, with the downscale window `window_s`.
    async fn desired(
        utilization: i32,
        metrics: &[&str],
        current: i32,
        window_s: u64,
    ) -> Result<i32> {
        let window = std::time::Duration::from_secs(window_s);
        let controller =
            controller_with_cpu_util(seeded_storage(current as usize).await, utilization)
                .with_timing(window, window, window);
        let mut hpa = hpa_with_metric(utilization_metric("cpu", 80));
        hpa.spec.metrics = Some(metrics.iter().map(|m| utilization_metric(m, 80)).collect());
        controller
            .calculate_desired_replicas(&hpa, current, "default")
            .await
            .map(|(replicas, _)| replicas)
    }

    /// `computeReplicasForMetrics`: the highest proposal wins, even when it is
    /// below the current count.
    #[tokio::test]
    async fn metrics_below_target_scale_down() {
        assert_eq!(desired(40, &["cpu"], 4, 0).await.unwrap(), 2);
    }

    /// `recordInitialRecommendation`: the count first observed holds for the
    /// downscale stabilization window.
    #[tokio::test]
    async fn first_observed_count_holds_for_the_downscale_window() {
        assert_eq!(desired(40, &["cpu"], 4, 300).await.unwrap(), 4);
    }

    /// An invalid metric is skipped unless the rest would scale down.
    #[tokio::test]
    async fn invalid_metrics_only_block_scale_down() {
        // "memory" has no samples.
        assert_eq!(desired(160, &["memory", "cpu"], 4, 0).await.unwrap(), 8);
        let err = desired(40, &["memory", "cpu"], 4, 0).await.unwrap_err();
        assert!(
            err.to_string()
                .starts_with("invalid metrics (1 invalid out of 2), first error is: "),
            "{err}"
        );
        assert!(desired(40, &["memory"], 4, 0).await.is_err());
    }

    /// `statuses[i]` belongs to `spec.metrics[i]`: a failed metric leaves its
    /// slot empty.
    #[tokio::test]
    async fn metric_statuses_keep_their_spec_positions() {
        let controller = controller_with_cpu_util(seeded_storage(4).await, 160);
        let mut hpa = hpa_with_metric(utilization_metric("memory", 80));
        hpa.spec.metrics = Some(vec![
            utilization_metric("memory", 80),
            utilization_metric("cpu", 80),
        ]);
        let (_, statuses) = controller
            .calculate_desired_replicas(&hpa, 4, "default")
            .await
            .unwrap();
        let names: Vec<_> = statuses
            .iter()
            .map(|s| s.resource.as_ref().map(|r| r.name.as_str()))
            .collect();
        assert_eq!(names, [None, Some("cpu")]);
    }

    /// `reconcileAutoscaler`: outside the bounds, or scaled to zero, no metric
    /// is consulted.
    #[tokio::test]
    async fn replica_bounds_are_applied_without_metrics() {
        assert_eq!(desired(40, &["memory"], 0, 0).await.unwrap(), 0);
        assert_eq!(desired(40, &["memory"], 200, 0).await.unwrap(), 100);
    }

    /// `convertDesiredReplicasWithRules`: without `spec.behavior` one step at
    /// most doubles the count, with a floor of 4 (`calculateScaleUpLimit`).
    #[tokio::test]
    async fn scale_up_without_behavior_is_limited_per_step() {
        assert_eq!(desired(800, &["cpu"], 1, 0).await.unwrap(), 4);
        assert_eq!(desired(800, &["cpu"], 5, 0).await.unwrap(), 10);
    }

    /// A target scaled to zero reports `ScalingDisabled`.
    #[tokio::test]
    async fn target_scaled_to_zero_disables_scaling() {
        let storage = seeded_storage(1).await;
        let key = build_key("deployments", Some("default"), "web-app");
        let mut deployment: Deployment = storage.get(&key).await.unwrap();
        deployment.spec.replicas = Some(0);
        storage.update(&key, &deployment).await.unwrap();
        let hpa = hpa_with_metric(utilization_metric("cpu", 80));
        let hpa_key = build_key("horizontalpodautoscalers", Some("default"), "test-hpa");
        storage.create(&hpa_key, &hpa).await.unwrap();
        controller_with_cpu_util(storage.clone(), 40)
            .reconcile_all()
            .await
            .unwrap();
        let got: HorizontalPodAutoscaler = storage.get(&hpa_key).await.unwrap();
        let active = got
            .status
            .unwrap()
            .conditions
            .unwrap()
            .into_iter()
            .find(|c| c.condition_type == "ScalingActive")
            .unwrap();
        assert_eq!(
            (active.status.as_str(), active.reason.as_deref()),
            ("False", Some("ScalingDisabled"))
        );
        let deployment: Deployment = storage.get(&key).await.unwrap();
        assert_eq!(deployment.spec.replicas, Some(0));
    }

    fn hpa_with_metric(metric: MetricSpec) -> HorizontalPodAutoscaler {
        let spec = HorizontalPodAutoscalerSpec {
            scale_target_ref: CrossVersionObjectReference {
                kind: "Deployment".to_string(),
                name: "web-app".to_string(),
                api_version: Some("apps/v1".to_string()),
            },
            min_replicas: Some(1),
            max_replicas: 100,
            metrics: Some(vec![metric]),
            behavior: None,
        };
        HorizontalPodAutoscaler::new("test-hpa", "default", spec)
    }

    /// `--horizontal-pod-autoscaler-tolerance`: a 40% over-target ratio scales
    /// at the default 0.1 tolerance but is held at 0.5 (replica_calculator.go).
    #[tokio::test]
    async fn controller_wide_tolerance_flag_suppresses_small_scale_ups() {
        use kubernetes_rs_common::resources::ContainerResourceMetricSource;
        let metric = MetricSpec {
            metric_type: "ContainerResource".to_string(),
            resource: None,
            pods: None,
            object: None,
            external: None,
            container_resource: Some(ContainerResourceMetricSource {
                name: "cpu".to_string(),
                container: "app".to_string(),
                target: MetricTarget {
                    target_type: "Utilization".to_string(),
                    value: None,
                    average_value: None,
                    average_utilization: Some(50),
                },
            }),
        };
        let hpa = hpa_with_metric(metric.clone());
        for (tolerance, want) in [(0.1, 3), (0.5, 2)] {
            let mut fake = FakeMetricsClient::new();
            fake.resource.insert("cpu/app".to_string(), readings(70));
            let controller = HorizontalPodAutoscalerController::with_metrics_client(
                seeded_storage(2).await,
                Arc::new(fake),
            )
            .with_tolerance(tolerance);
            let (replicas, _) = controller
                .calculate_replicas_for_metric(&metric, 2, "default", &hpa)
                .await
                .unwrap();
            assert_eq!(replicas, want, "tolerance {tolerance}");
        }
    }

    /// horizontal.go tolerancesForHpa: `Tolerances{a.tolerance, a.tolerance}`
    /// then each direction's `spec.behavior.<dir>.tolerance` overrides the
    /// controller-wide flag, for that direction only.
    #[tokio::test]
    async fn behavior_tolerance_overrides_controller_wide_flag_per_direction() {
        use kubernetes_rs_common::resources::{
            ContainerResourceMetricSource, HPAScalingRules, HorizontalPodAutoscalerBehavior,
        };
        let metric = MetricSpec {
            metric_type: "ContainerResource".to_string(),
            resource: None,
            pods: None,
            object: None,
            external: None,
            container_resource: Some(ContainerResourceMetricSource {
                name: "cpu".to_string(),
                container: "app".to_string(),
                target: MetricTarget {
                    target_type: "Utilization".to_string(),
                    value: None,
                    average_value: None,
                    average_utilization: Some(50),
                },
            }),
        };
        let rules = |tolerance: &str| HPAScalingRules {
            stabilization_window_seconds: None,
            select_policy: None,
            policies: None,
            tolerance: Some(tolerance.to_string()),
        };
        // (usage %, current, behavior, expected). Flag is 0.5 throughout.
        let cases: Vec<(i32, i32, Option<HorizontalPodAutoscalerBehavior>, bool)> = vec![
            // ratio 1.4, no override: held by the flag.
            (70, 2, None, false),
            // scaleUp.tolerance=0.1 overrides the flag: scales up.
            (
                70,
                2,
                Some(HorizontalPodAutoscalerBehavior {
                    scale_up: Some(rules("0.1")),
                    scale_down: None,
                }),
                true,
            ),
            // scaleDown override does not affect the scale-up direction.
            (
                70,
                2,
                Some(HorizontalPodAutoscalerBehavior {
                    scale_up: None,
                    scale_down: Some(rules("0.1")),
                }),
                false,
            ),
            // ratio 0.6, no override: held by the flag.
            (30, 10, None, false),
            // scaleDown.tolerance=0.1 overrides the flag: scales down.
            (
                30,
                10,
                Some(HorizontalPodAutoscalerBehavior {
                    scale_up: None,
                    scale_down: Some(rules("0.1")),
                }),
                true,
            ),
            // scaleUp override does not affect the scale-down direction.
            (
                30,
                10,
                Some(HorizontalPodAutoscalerBehavior {
                    scale_up: Some(rules("0.1")),
                    scale_down: None,
                }),
                false,
            ),
        ];
        for (i, (usage, current, behavior, scales)) in cases.into_iter().enumerate() {
            let mut hpa = hpa_with_metric(metric.clone());
            hpa.spec.behavior = behavior;
            let mut fake = FakeMetricsClient::new();
            fake.resource
                .insert("cpu/app".to_string(), readings(i64::from(usage)));
            let controller = HorizontalPodAutoscalerController::with_metrics_client(
                seeded_storage(current as usize).await,
                Arc::new(fake),
            )
            .with_tolerance(0.5);
            let (replicas, _) = controller
                .calculate_replicas_for_metric(&metric, current, "default", &hpa)
                .await
                .unwrap();
            assert_eq!(replicas != current, scales, "case {i}: got {replicas}");
        }
    }

    #[tokio::test]
    async fn container_resource_metric_scales_on_container_utilization() {
        use kubernetes_rs_common::resources::ContainerResourceMetricSource;
        let storage = seeded_storage(2).await;
        let mut fake = FakeMetricsClient::new();
        // Keyed "{resource}/{container}" — 100% util vs 50% target -> ratio 2.
        fake.resource.insert("cpu/app".to_string(), readings(100));
        let controller =
            HorizontalPodAutoscalerController::with_metrics_client(storage, Arc::new(fake));

        let metric = MetricSpec {
            metric_type: "ContainerResource".to_string(),
            resource: None,
            pods: None,
            object: None,
            external: None,
            container_resource: Some(ContainerResourceMetricSource {
                name: "cpu".to_string(),
                container: "app".to_string(),
                target: MetricTarget {
                    target_type: "Utilization".to_string(),
                    value: None,
                    average_value: None,
                    average_utilization: Some(50),
                },
            }),
        };
        let hpa = hpa_with_metric(metric.clone());
        let (replicas, status) = controller
            .calculate_replicas_for_metric(&metric, 2, "default", &hpa)
            .await
            .unwrap();
        assert_eq!(replicas, 4, "100% vs 50% target on 2 replicas -> 4");
        let cr = status
            .container_resource
            .expect("container_resource status");
        assert_eq!(cr.container, "app");
        assert_eq!(cr.current.average_utilization, Some(100));
    }

    /// `%+v` of a `*metav1.LabelSelector` is the generated `String()`
    /// (generated.pb.go:3157-3182), so the external-metric error text matches.
    #[test]
    fn go_label_selector_string_matches_generated_string() {
        assert_eq!(go_label_selector_string(None), "nil");
        let sel = kubernetes_rs_common::types::LabelSelector {
            match_labels: Some(
                [
                    ("b".to_string(), "2".to_string()),
                    ("a".to_string(), "1".to_string()),
                ]
                .into(),
            ),
            match_expressions: Some(vec![
                kubernetes_rs_common::types::LabelSelectorRequirement {
                    key: "k".into(),
                    operator: "In".into(),
                    values: Some(vec!["x".into(), "y".into()]),
                },
            ]),
        };
        assert_eq!(
            go_label_selector_string(Some(&sel)),
            "&LabelSelector{MatchLabels:map[string]string{a: 1,b: 2,},MatchExpressions:[]LabelSelectorRequirement{LabelSelectorRequirement{Key:k,Operator:In,Values:[x y],},},}"
        );
    }

    #[tokio::test]
    async fn external_status_reports_sum_over_replicas() {
        use kubernetes_rs_common::resources::{ExternalMetricSource, MetricIdentifier};
        let storage = seeded_storage(1).await;
        let mut fake = FakeMetricsClient::new();
        set_status_replicas(&storage, 3).await;
        fake.external.insert("queue".to_string(), vec![90_000]);
        let controller =
            HorizontalPodAutoscalerController::with_metrics_client(storage, Arc::new(fake));

        let metric = MetricSpec {
            metric_type: "External".to_string(),
            resource: None,
            pods: None,
            object: None,
            external: Some(ExternalMetricSource {
                metric: MetricIdentifier {
                    name: "queue".to_string(),
                    selector: None,
                },
                target: MetricTarget {
                    target_type: "AverageValue".to_string(),
                    value: None,
                    average_value: Some("30".to_string()),
                    average_utilization: None,
                },
            }),
            container_resource: None,
        };
        let hpa = hpa_with_metric(metric.clone());
        let (_replicas, status) = controller
            .calculate_replicas_for_metric(&metric, 3, "default", &hpa)
            .await
            .unwrap();
        let ext = status.external.expect("external status");
        // sum 90 / 3 replicas = 30, not the raw sum 90.
        assert_eq!(ext.current.average_value.as_deref(), Some("30"));
    }

    /// Replicas and current value of one `Resource` metric over two replicas
    /// whose pods each read `value` against a 100m request.
    async fn resource_metric_of(
        name: &str,
        value: i64,
        target: MetricTarget,
        container: Option<&str>,
    ) -> (i32, MetricValueStatus) {
        let mut fake = FakeMetricsClient::new();
        fake.resource.insert(name.to_string(), readings(value));
        let controller = HorizontalPodAutoscalerController::with_metrics_client(
            seeded_storage(2).await,
            Arc::new(fake),
        );
        let mut metric = utilization_metric(name, 80);
        metric.resource.as_mut().unwrap().target = target.clone();
        if let Some(container) = container {
            metric.metric_type = "ContainerResource".to_string();
            metric.resource = None;
            metric.container_resource = Some(
                serde_json::from_value(serde_json::json!({
                    "name": name, "container": container, "target": target
                }))
                .unwrap(),
            );
        }
        let hpa = hpa_with_metric(metric.clone());
        let (replicas, status) = controller
            .calculate_replicas_for_metric(&metric, 2, "default", &hpa)
            .await
            .unwrap();
        let current = match container {
            Some(_) => status.container_resource.unwrap().current,
            None => status.resource.unwrap().current,
        };
        (replicas, current)
    }

    fn average_value_target(value: &str) -> MetricTarget {
        MetricTarget {
            target_type: "AverageValue".to_string(),
            value: None,
            average_value: Some(value.to_string()),
            average_utilization: None,
        }
    }

    /// Set `status.replicas` of the target, which `averageValue` targets of
    /// `Object` and `External` metrics divide over.
    async fn set_status_replicas(storage: &MemoryStorage, replicas: i32) {
        let key = build_key("deployments", Some("default"), "web-app");
        let mut deployment: Deployment = storage.get(&key).await.unwrap();
        deployment.status = serde_json::from_value(serde_json::json!({
            "replicas": replicas
        }))
        .unwrap();
        storage.update(&key, &deployment).await.unwrap();
    }

    /// Replicas and current value of an `External` or `Object` metric over a
    /// target with `status_replicas` replicas, two of them pods.
    async fn single_value_metric_of(
        kind: &str,
        target: serde_json::Value,
        status_replicas: i32,
    ) -> Result<(i32, MetricValueStatus)> {
        let storage = seeded_storage(2).await;
        set_status_replicas(&storage, status_replicas).await;
        let mut fake = FakeMetricsClient::new();
        fake.external.insert("hits".to_string(), vec![200_000]);
        fake.object.insert("hits".to_string(), 200_000);
        let controller =
            HorizontalPodAutoscalerController::with_metrics_client(storage, Arc::new(fake));
        let metric: MetricSpec = serde_json::from_value(if kind == "External" {
            serde_json::json!({
                "type": kind,
                "external": {"metric": {"name": "hits"}, "target": target}
            })
        } else {
            serde_json::json!({
                "type": kind,
                "object": {
                    "describedObject": {"kind": "Service", "name": "web"},
                    "metric": {"name": "hits"},
                    "target": target
                }
            })
        })
        .unwrap();
        let hpa = hpa_with_metric(metric.clone());
        let (replicas, status) = controller
            .calculate_replicas_for_metric(&metric, 2, "default", &hpa)
            .await?;
        let current = match status.external {
            Some(external) => external.current,
            None => status.object.unwrap().current,
        };
        Ok((replicas, current))
    }

    /// `computeStatusForObjectMetric` / `computeStatusForExternalMetric`
    /// (horizontal.go:545-749).
    #[tokio::test]
    async fn object_and_external_targets_pick_their_calculator() {
        for kind in ["Object", "External"] {
            let value = serde_json::json!({"type": "Value", "value": "100"});
            let (replicas, current) = single_value_metric_of(kind, value, 4).await.unwrap();
            assert_eq!(replicas, 4, "{kind}: ratio 2 over 2 ready pods");
            assert_eq!(current.value.as_deref(), Some("200"));
            assert_eq!(current.average_value, None);

            let average = serde_json::json!({"type": "AverageValue", "averageValue": "50"});
            let (replicas, current) = single_value_metric_of(kind, average, 4).await.unwrap();
            assert_eq!(
                replicas, 4,
                "{kind}: 200 over 4 status replicas is on target"
            );
            assert_eq!(current.average_value.as_deref(), Some("50"));
            assert_eq!(current.value, None);

            let none = serde_json::json!({"type": "Value"});
            let err = single_value_metric_of(kind, none, 4).await.unwrap_err();
            assert_eq!(
                err.to_string(),
                format!(
                    "invalid {} metric source: neither a value target nor an average value target was set",
                    kind.to_lowercase()
                )
            );
        }
    }

    /// `computeStatusForResourceMetricGeneric` (horizontal.go:612-622):
    /// `GetRawResourceReplicas` compares the raw usage, whatever the requests.
    #[tokio::test]
    async fn average_value_resource_target_compares_raw_usage() {
        for container in [None, Some("c")] {
            let (replicas, current) =
                resource_metric_of("cpu", 200, average_value_target("100m"), container).await;
            assert_eq!(replicas, 4);
            assert_eq!(current.average_value.as_deref(), Some("200m"));
            assert_eq!(current.average_utilization, None);
        }
        // `buildQuantity` (horizontal.go:653-661): memory is BinarySI.
        let (replicas, current) = resource_metric_of(
            "memory",
            (200 << 20) * 1000,
            average_value_target("100Mi"),
            None,
        )
        .await;
        assert_eq!(replicas, 4);
        assert_eq!(current.average_value.as_deref(), Some("200Mi"));
        // The target keeps its fraction of a byte: 3 bytes against 1.5.
        let (replicas, _) =
            resource_metric_of("memory", 3000, average_value_target("1500m"), None).await;
        assert_eq!(replicas, 4);
    }

    /// horizontal.go:640-649: a utilization status carries the raw usage too.
    #[tokio::test]
    async fn utilization_resource_status_reports_the_raw_usage() {
        let target = utilization_metric("cpu", 80).resource.unwrap().target;
        let (_, current) = resource_metric_of("cpu", 80, target, None).await;
        assert_eq!(current.average_utilization, Some(80));
        assert_eq!(current.average_value.as_deref(), Some("80m"));
    }

    /// horizontal.go:625-628.
    #[tokio::test]
    async fn resource_target_without_a_target_value_is_an_error() {
        let storage = seeded_storage(2).await;
        let controller = controller_with_cpu_util(storage, 80);
        let mut metric = utilization_metric("cpu", 80);
        metric.resource.as_mut().unwrap().target.average_utilization = None;
        let hpa = hpa_with_metric(metric.clone());
        let error = controller
            .calculate_replicas_for_metric(&metric, 2, "default", &hpa)
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "invalid resource metric source: neither an average utilization target \
             nor an average value (usage) target was set"
        );
    }

    #[tokio::test]
    async fn object_average_value_target_reports_average_value() {
        use kubernetes_rs_common::resources::{MetricIdentifier, ObjectMetricSource};
        let storage = seeded_storage(1).await;
        let mut fake = FakeMetricsClient::new();
        set_status_replicas(&storage, 2).await;
        fake.object.insert("hits".to_string(), 200_000);
        let controller =
            HorizontalPodAutoscalerController::with_metrics_client(storage, Arc::new(fake));

        let metric = MetricSpec {
            metric_type: "Object".to_string(),
            resource: None,
            pods: None,
            object: Some(ObjectMetricSource {
                described_object: CrossVersionObjectReference {
                    kind: "Service".to_string(),
                    name: "web".to_string(),
                    api_version: Some("v1".to_string()),
                },
                metric: MetricIdentifier {
                    name: "hits".to_string(),
                    selector: None,
                },
                target: MetricTarget {
                    target_type: "AverageValue".to_string(),
                    value: None,
                    average_value: Some("100".to_string()),
                    average_utilization: None,
                },
            }),
            external: None,
            container_resource: None,
        };
        let hpa = hpa_with_metric(metric.clone());
        let (_replicas, status) = controller
            .calculate_replicas_for_metric(&metric, 2, "default", &hpa)
            .await
            .unwrap();
        let obj = status.object.expect("object status");
        // AverageValue target -> averageValue = value/replicas = 200/2 = 100;
        // the `value` field stays unset.
        assert_eq!(obj.current.average_value.as_deref(), Some("100"));
        assert!(obj.current.value.is_none());
    }

    #[tokio::test]
    async fn test_scale_target_deployment() {
        let storage = Arc::new(MemoryStorage::new());
        let controller = HorizontalPodAutoscalerController::new(storage.clone());

        // Create a deployment
        let mut deployment = Deployment {
            type_meta: kubernetes_rs_common::types::TypeMeta {
                kind: "Deployment".to_string(),
                api_version: "apps/v1".to_string(),
            },
            metadata: ObjectMeta::new("web-app").with_namespace("default"),
            spec: DeploymentSpec {
                replicas: Some(2),
                selector: Some(kubernetes_rs_common::types::LabelSelector {
                    match_labels: Some(HashMap::from([("app".to_string(), "web".to_string())])),
                    match_expressions: None,
                }),
                template: kubernetes_rs_common::resources::PodTemplateSpec {
                    metadata: Some(ObjectMeta::new("web-pod")),
                    spec: kubernetes_rs_common::resources::PodSpec {
                        containers: vec![],
                        init_containers: None,
                        restart_policy: None,
                        node_selector: None,
                        node_name: None,
                        volumes: None,
                        affinity: None,
                        tolerations: None,
                        service_account_name: None,
                        service_account: None,
                        priority: None,
                        priority_class_name: None,
                        hostname: None,
                        subdomain: None,
                        host_network: None,
                        host_pid: None,
                        host_ipc: None,
                        automount_service_account_token: None,
                        ephemeral_containers: None,
                        overhead: None,
                        scheduler_name: None,
                        topology_spread_constraints: None,
                        resource_claims: None,
                        active_deadline_seconds: None,
                        dns_policy: None,
                        dns_config: None,
                        security_context: None,
                        image_pull_secrets: None,
                        share_process_namespace: None,
                        readiness_gates: None,
                        runtime_class_name: None,
                        enable_service_links: None,
                        preemption_policy: None,
                        host_users: None,
                        set_hostname_as_fqdn: None,
                        termination_grace_period_seconds: None,
                        host_aliases: None,
                        os: None,
                        scheduling_gates: None,
                        resources: None,
                        ..Default::default()
                    },
                },
                strategy: None,
                min_ready_seconds: None,
                revision_history_limit: None,
                paused: None,
                progress_deadline_seconds: None,
            },
            status: None,
        };
        deployment.metadata.ensure_uid();
        deployment.metadata.ensure_creation_timestamp();

        let key = build_key("deployments", Some("default"), "web-app");
        storage.create(&key, &deployment).await.unwrap();

        let target_ref = CrossVersionObjectReference {
            kind: "Deployment".to_string(),
            name: "web-app".to_string(),
            api_version: Some("apps/v1".to_string()),
        };

        // Scale to 5 replicas
        controller
            .scale_target("default", &target_ref, 5)
            .await
            .unwrap();

        // Verify the deployment was scaled
        let updated_deployment: Deployment = storage.get(&key).await.unwrap();
        assert_eq!(updated_deployment.spec.replicas, Some(5));
    }

    /// Regression test: `update_hpa_status_success` must not rewrite the HPA on
    /// successive reconciles when nothing has changed. Without preservation of
    /// each condition's `last_transition_time`, every reconcile cycle stamped
    /// `Utc::now()` into the conditions and re-wrote the HPA — emitting a
    /// MODIFIED watch event per interval and a downstream churn loop.
    #[tokio::test]
    async fn test_update_hpa_status_idempotent_when_nothing_changes() {
        let storage = Arc::new(MemoryStorage::new());
        let controller = controller_with_cpu_util(storage.clone(), 85);

        // Minimal Deployment with replicas matching what the HPA will compute.
        let mut deployment_spec = DeploymentSpec {
            replicas: Some(3),
            selector: Some(kubernetes_rs_common::types::LabelSelector {
                match_labels: Some(HashMap::from([("app".to_string(), "web".to_string())])),
                match_expressions: None,
            }),
            template: kubernetes_rs_common::resources::PodTemplateSpec {
                metadata: Some(ObjectMeta::new("web-pod")),
                spec: kubernetes_rs_common::resources::PodSpec::default(),
            },
            strategy: None,
            min_ready_seconds: None,
            revision_history_limit: None,
            paused: None,
            progress_deadline_seconds: None,
        };
        deployment_spec.replicas = Some(3);

        let mut deployment = Deployment::new("web-app", deployment_spec);
        deployment.metadata = ObjectMeta::new("web-app").with_namespace("default");
        deployment.metadata.ensure_uid();
        deployment.metadata.ensure_creation_timestamp();
        storage
            .create(
                &build_key("deployments", Some("default"), "web-app"),
                &deployment,
            )
            .await
            .unwrap();

        // HPA targeting that Deployment, with min/max wide enough to leave
        // ScalingLimited=False so we exercise the within-range branch.
        let spec = HorizontalPodAutoscalerSpec {
            scale_target_ref: CrossVersionObjectReference {
                kind: "Deployment".to_string(),
                name: "web-app".to_string(),
                api_version: Some("apps/v1".to_string()),
            },
            min_replicas: Some(1),
            max_replicas: 10,
            metrics: None,
            behavior: None,
        };
        let hpa = HorizontalPodAutoscaler::new("test-hpa", "default", spec);
        let hpa_key = build_key("horizontalpodautoscalers", Some("default"), "test-hpa");
        storage.create(&hpa_key, &hpa).await.unwrap();

        // First reconcile establishes the HPA status + conditions.
        controller.reconcile_all().await.unwrap();
        let after_first: HorizontalPodAutoscaler = storage.get(&hpa_key).await.unwrap();
        let first_v: serde_json::Value = serde_json::to_value(after_first.status.as_ref()).unwrap();

        // Sleep enough that any Utc::now() on a re-write would differ from the
        // timestamps captured above (chrono::Utc has sub-millisecond resolution
        // but in tight CI the two calls could otherwise coincide).
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;

        // Second reconcile over the unchanged cluster must NOT mutate the HPA.
        controller.reconcile_all().await.unwrap();
        let after_second: HorizontalPodAutoscaler = storage.get(&hpa_key).await.unwrap();
        let second_v: serde_json::Value =
            serde_json::to_value(after_second.status.as_ref()).unwrap();

        assert_eq!(
            first_v, second_v,
            "HPA status (incl. condition.last_transition_time fields) must be \
             semantically equal after a no-op reconcile — otherwise the controller \
             produces a MODIFIED event every interval (controller hot-loop)."
        );
    }
}

mod stabilization_default {
    //! `stabilizeRecommendation` (horizontal.go:977): max over the window.
    use chrono::{Duration, Utc};
    use kubernetes_rs_controller_hpa::hpa_behavior::stabilize_recommendation_default;

    #[test]
    fn holds_recent_high_and_ignores_expired() {
        let now = Utc::now();
        let recs = vec![
            (now - Duration::minutes(6), 10),
            (now - Duration::minutes(2), 7),
        ];
        assert_eq!(
            stabilize_recommendation_default(3, Duration::minutes(5), &recs, now),
            7
        );
        assert_eq!(
            stabilize_recommendation_default(9, Duration::minutes(5), &recs, now),
            9
        );
        assert_eq!(
            stabilize_recommendation_default(3, Duration::minutes(1), &recs, now),
            3
        );
    }
}

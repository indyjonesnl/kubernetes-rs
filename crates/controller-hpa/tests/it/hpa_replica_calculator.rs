//! Unit tests moved from `src/controllers/hpa_replica_calculator.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use kubernetes_rs_common::resources::pod::Pod;
    pub use kubernetes_rs_common::types::Phase;
    pub use kubernetes_rs_controller_hpa::hpa_metrics_client::PodMetricsInfo;
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_controller_hpa::hpa_metrics_client::FakeMetricsClient;
    use kubernetes_rs_controller_hpa::hpa_replica_calculator::*;

    /// Pod `p<i>` requesting `request` milli cpu, started `age` seconds ago and
    /// in `ready` since ten seconds after that.
    fn pod(i: usize, phase: &str, ready: &str, age: i64, request: i64) -> Pod {
        let start = chrono::Utc::now() - chrono::Duration::seconds(age);
        serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": format!("p{i}"), "namespace": "default"},
            "spec": {"containers": [{
                "name": "app",
                "image": "img",
                "resources": {"requests": {"cpu": format!("{request}m")}}
            }]},
            "status": {
                "phase": phase,
                "startTime": start,
                "conditions": [{
                    "type": "Ready",
                    "status": ready,
                    "lastTransitionTime": start + chrono::Duration::seconds(10)
                }]
            }
        }))
        .unwrap()
    }

    /// Running, ready, long-started pods, one per request.
    fn ready_pods(requests: &[i64]) -> Vec<Pod> {
        let pods = requests.iter().enumerate();
        pods.map(|(i, r)| pod(i, "Running", "True", 3600, *r))
            .collect()
    }

    /// Sample `i` belongs to pod `p<i>`; `None` is a missing sample.
    fn samples(values: &[Option<i64>]) -> PodMetricsInfo {
        let names: Vec<String> = (0..values.len()).map(|i| format!("p{i}")).collect();
        let present: Vec<(&str, i64)> = names
            .iter()
            .zip(values)
            .filter_map(|(n, v)| v.map(|v| (n.as_str(), v)))
            .collect();
        FakeMetricsClient::pods_info(&present)
    }

    fn cpu_replicas(
        pods: &[Pod],
        metrics: PodMetricsInfo,
        current: i32,
        target: i32,
        tolerances: Tolerances,
    ) -> anyhow::Result<(i32, i32, i64)> {
        get_resource_replicas(
            metrics,
            pods,
            current,
            target,
            "cpu",
            None,
            tolerances,
            ReadinessWindows::default(),
        )
    }

    /// `GetResourceReplicas` with ready pods requesting a core each, unless
    /// `pods` says otherwise: `(replicas, utilization)`.
    fn utilization(pods: &[Pod], values: &[Option<i64>], current: i32, target: i32) -> (i32, i32) {
        let got = cpu_replicas(pods, samples(values), current, target, Default::default()).unwrap();
        (got.0, got.1)
    }

    // replica_calculator_test.go TestReplicaCalcScaleUpUnreadyLessScale and
    // TestReplicaCalcScaleUpHotCpuLessScale.
    #[test]
    fn unready_pods_damp_a_scale_up() {
        let values = [Some(300), Some(500), Some(700)];
        let pods = [
            pod(0, "Running", "False", 3600, 1000),
            pod(1, "Running", "True", 3600, 1000),
            pod(2, "Running", "True", 3600, 1000),
        ];
        assert_eq!(utilization(&pods, &values, 3, 30), (4, 60));
        let pods = [
            pod(0, "Running", "True", 1, 1000),
            pod(1, "Running", "True", 3600, 1000),
            pod(2, "Running", "True", 3600, 1000),
        ];
        assert_eq!(utilization(&pods, &values, 3, 30), (4, 60));
    }

    // TestReplicaCalcScaleUpIgnoresFailedPods / ...IgnoresDeletionPods.
    #[test]
    fn failed_and_deleted_pods_are_ignored() {
        let mut pods = ready_pods(&[1000; 4]);
        pods[2].status.as_mut().unwrap().phase = Some(Phase::Failed);
        pods[3].metadata.deletion_timestamp = Some(chrono::Utc::now());
        let values = [Some(500), Some(700)];
        assert_eq!(utilization(&pods, &values, 2, 30), (4, 60));
    }

    // TestReplicaCalcMissingMetricsNoChange{Eq,Gt,Lt}.
    #[test]
    fn a_missing_sample_can_cancel_the_change() {
        let pods = ready_pods(&[1000; 2]);
        for (value, percentage) in [(1000, 100), (1900, 190), (600, 60)] {
            assert_eq!(
                utilization(&pods, &[Some(value)], 2, 100),
                (2, percentage),
                "{value}"
            );
        }
    }

    // TestReplicaCalcMissingMetrics{Unready,HotCpu}ScaleUp,
    // ...UnreadyScaleDown and ...ScaleDownTargetOver100.
    #[test]
    fn missing_samples_are_assumed_against_the_scale_direction() {
        let mut pods = ready_pods(&[1000; 3]);
        pods[0] = pod(0, "Running", "False", 3600, 1000);
        let values = [Some(100), Some(2000)];
        assert_eq!(utilization(&pods, &values, 3, 50), (4, 200));

        let mut pods = ready_pods(&[1000; 4]);
        pods[0] = pod(0, "Running", "False", 3600, 1000);
        let values = [Some(100); 3];
        assert_eq!(utilization(&pods, &values, 4, 50), (3, 10));

        let mut pods = ready_pods(&[1000, 1000, 2000, 2000]);
        pods[0] = pod(0, "Running", "False", 3600, 1000);
        let values = [Some(200), Some(100), Some(100)];
        assert_eq!(utilization(&pods, &values, 4, 300), (2, 6));
    }

    // groupPods: a `Pending` pod is unready, so it counts as 0 on a scale-up.
    #[test]
    fn metrics_of_no_measurable_pod_are_an_error() {
        let pods = [pod(0, "Pending", "False", 1, 1000)];
        let err = cpu_replicas(&pods, samples(&[Some(1)]), 1, 50, Default::default()).unwrap_err();
        assert_eq!(
            err.to_string(),
            "did not receive metrics for targeted pods (pods might be unready)"
        );
        let err = cpu_replicas(&[], samples(&[Some(1)]), 1, 50, Default::default()).unwrap_err();
        assert_eq!(
            err.to_string(),
            "no pods returned by selector while calculating replica count"
        );
    }

    // calculateRequests (replica_calculator.go:491-575).
    #[test]
    fn requests_are_required_of_every_container() {
        let mut pods = ready_pods(&[1000]);
        assert_eq!(
            calculate_requests(&pods, Some("app"), "cpu").unwrap()["p0"],
            1000
        );
        assert_eq!(
            calculate_requests(&pods, Some("other"), "cpu")
                .unwrap_err()
                .to_string(),
            "container other not found in Pod p0"
        );
        assert_eq!(
            calculate_requests(&pods, None, "memory")
                .unwrap_err()
                .to_string(),
            "missing request for memory in container app of Pod p0"
        );
        // A restartable init container counts; a plain one does not.
        let spec = pods[0].spec.as_mut().unwrap();
        let mut sidecar = spec.containers[0].clone();
        sidecar.name = "sidecar".to_string();
        sidecar.restart_policy = Some("Always".to_string());
        let mut init = spec.containers[0].clone();
        init.name = "init".to_string();
        spec.init_containers = Some(vec![sidecar, init]);
        assert_eq!(calculate_requests(&pods, None, "cpu").unwrap()["p0"], 2000);
        // Pod-level requests win, unless a container is named.
        pods[0].spec.as_mut().unwrap().resources = serde_json::from_value(serde_json::json!({
            "requests": {"cpu": "3"}
        }))
        .unwrap();
        assert_eq!(calculate_requests(&pods, None, "cpu").unwrap()["p0"], 3000);
        assert_eq!(
            calculate_requests(&pods, Some("app"), "cpu").unwrap()["p0"],
            1000
        );
    }

    fn plain(
        pods: &[Pod],
        values: &[Option<i64>],
        current: i32,
        target: i64,
    ) -> anyhow::Result<(i32, i64)> {
        calc_plain_metric_replicas(
            samples(values),
            pods,
            current,
            target,
            "",
            Default::default(),
            ReadinessWindows::default(),
        )
    }

    // TestReplicaCalcScaleUpCM, ...ScaleDownCM and
    // ...ScaleUpCMUnreadyHotCpuNoLessScale.
    #[test]
    fn custom_metrics_count_ready_pods() {
        let pods = ready_pods(&[1000; 3]);
        let values = [Some(20000), Some(10000), Some(30000)];
        assert_eq!(plain(&pods, &values, 3, 15000).unwrap(), (4, 20000));
        let pods = ready_pods(&[1000; 5]);
        assert_eq!(
            plain(&pods, &[Some(12000); 5], 5, 20000).unwrap(),
            (3, 12000)
        );
        // Readiness only matters for cpu.
        let pods = [
            pod(0, "Running", "True", 3600, 1000),
            pod(1, "Running", "True", 3600, 1000),
            pod(2, "Running", "False", 1, 1000),
        ];
        let values = [Some(50000), Some(10000), Some(30000)];
        assert_eq!(plain(&pods, &values, 3, 15000).unwrap(), (6, 30000));
    }

    #[test]
    fn a_pod_without_a_custom_sample_keeps_the_count() {
        // 200 against 100 with the other pod assumed at 0 is exactly on target.
        let pods = ready_pods(&[1000; 2]);
        assert_eq!(plain(&pods, &[Some(200), None], 2, 100).unwrap(), (2, 200));
        // Scaling down, it is assumed to use the target: (40 + 100) / 2.
        assert_eq!(plain(&pods, &[Some(40), None], 2, 100).unwrap(), (2, 40));
    }

    // TestReplicaCalcScaleUpCMObject, ...ScaleDownCMObject,
    // ...ScaleUpCMObjectIgnoresUnreadyPods and the External twins.
    #[test]
    fn value_targets_multiply_the_ready_pods() {
        let t = Tolerances::default();
        let pods = ready_pods(&[1000; 3]);
        assert_eq!(
            get_object_metric_replicas(20000, 3, 15000, t, &pods).unwrap(),
            (4, 20000)
        );
        let pods = ready_pods(&[1000; 5]);
        assert_eq!(
            get_object_metric_replicas(12000, 5, 20000, t, &pods)
                .unwrap()
                .0,
            3
        );
        let mut pods = ready_pods(&[1000; 3]);
        pods[2] = pod(2, "Running", "False", 3600, 1000);
        assert_eq!(
            get_object_metric_replicas(20000, 3, 10000, t, &pods)
                .unwrap()
                .0,
            4
        );
        assert_eq!(
            get_external_metric_replicas(&[8600, 4400], 3, 4300, t, &ready_pods(&[1000; 3]))
                .unwrap(),
            (10, 13000)
        );
        // Positive overflow is capped, negative overflow wraps.
        let sum = |values: &[i64]| {
            get_external_metric_replicas(values, 0, 100, t, &[])
                .unwrap()
                .1
        };
        assert_eq!(sum(&[i64::MAX, 1]), i64::MAX);
        assert_eq!(sum(&[i64::MIN, -1]), i64::MAX);
        // Within tolerance, and from zero, no pod is needed.
        assert_eq!(
            get_object_metric_replicas(100, 3, 100, t, &[]).unwrap().0,
            3
        );
        assert_eq!(
            get_external_metric_replicas(&[250], 0, 100, t, &[])
                .unwrap()
                .0,
            3
        );
        assert_eq!(
            get_object_metric_replicas(200, 3, 100, t, &[])
                .unwrap_err()
                .to_string(),
            "unable to calculate ready pods: no pods returned by selector while calculating replica count"
        );
    }

    // TestReplicaCalcScaleUpCMPerPodObject, ...ScaleDownPerPodCMObject and
    // ...ScaleUpPerPodCMExternal.
    #[test]
    fn average_value_targets_divide_over_the_status_replicas() {
        let t = Tolerances::default();
        assert_eq!(
            get_object_per_pod_metric_replicas(40000, 3, 10000, t),
            (4, 13334)
        );
        assert_eq!(
            get_object_per_pod_metric_replicas(6000, 5, 2000, t),
            (3, 1200)
        );
        assert_eq!(
            get_external_per_pod_metric_replicas(&[8600], 3, 2150, t),
            (4, 2867)
        );
        assert_eq!(
            get_external_per_pod_metric_replicas(&[i64::MAX, 1], 3, 1, t).0,
            i32::MAX
        );
    }

    // Port of TestReplicaCalcConfigurableTolerance (replica_calculator_test.go:1336).
    fn resource_case(util: i32, tol: Tolerances) -> i32 {
        let pods: Vec<_> = (0..3)
            .map(|i| pod(i, "Running", "True", 3600, 1000))
            .collect();
        let samples = samples(&[Some(i64::from(util) * 10); 3]);
        cpu_replicas(&pods, samples, 3, 100, tol).unwrap().0
    }

    #[test]
    fn hpa_tolerance_configurable_resource() {
        let d = TOLERANCE;
        let t = |down, up| Tolerances {
            scale_down: down,
            scale_up: up,
        };
        assert_eq!(resource_case(101, t(0., 0.)), 4, "outside 0% tolerance");
        assert_eq!(resource_case(190, t(d, 2.)), 3, "within 200% scale-up");
        assert_eq!(resource_case(109, t(2., 0.08)), 4, "outside 8% scale-up");
        assert_eq!(resource_case(65, t(0.36, d)), 3, "within 36% scale-down");
        assert_eq!(resource_case(65, t(0.34, d)), 2, "outside 34% scale-down");
    }

    #[test]
    fn hpa_tolerance_external_per_pod() {
        let per_pod = |target, t| get_external_per_pod_metric_replicas(&[90], 3, target, t).0;
        // ratio 90/(30*3) = 1.0 is within.
        let t = Tolerances::default();
        assert_eq!(per_pod(30, t), 3);
        // ratio 1.5 outside the default band -> ceil(90/20) = 5.
        assert_eq!(per_pod(20, t), 5);
        // ... but within a 60% scale-up tolerance.
        let wide = Tolerances {
            scale_down: 0.1,
            scale_up: 0.6,
        };
        assert_eq!(per_pod(20, wide), 3);
    }

    #[test]
    fn hpa_tolerance_for_hpa_behavior_overrides() {
        use kubernetes_rs_common::resources::{HPAScalingRules, HorizontalPodAutoscalerBehavior};
        let rules = |tol: &str| HPAScalingRules {
            stabilization_window_seconds: None,
            select_policy: None,
            policies: None,
            tolerance: Some(tol.to_string()),
        };
        // No behavior: controller-wide default both ways (horizontal.go:1460).
        assert_eq!(
            tolerances_for_hpa(None, 0.2),
            Tolerances {
                scale_down: 0.2,
                scale_up: 0.2
            }
        );
        let b = HorizontalPodAutoscalerBehavior {
            scale_up: Some(rules("0.9")),
            scale_down: Some(rules("10m")),
        };
        assert_eq!(
            tolerances_for_hpa(Some(&b), 0.1),
            Tolerances {
                scale_down: 0.01,
                scale_up: 0.9
            }
        );
        // Unset direction falls back to the default.
        let b = HorizontalPodAutoscalerBehavior {
            scale_up: Some(rules("0.05")),
            scale_down: None,
        };
        assert_eq!(
            tolerances_for_hpa(Some(&b), 0.1),
            Tolerances {
                scale_down: 0.1,
                scale_up: 0.05
            }
        );
    }
}

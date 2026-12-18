//! `plugin/pkg/admission/limitranger/limitranger_test.go` cases for pods
//! (`TestPodLimitFunc` and the init container / ratio / Pod-total rows).
#![allow(unused_imports, dead_code)]

mod tests {
    use kubernetes_rs_api_server::admission::limitranger::*;
    use kubernetes_rs_common::resources::{LimitRange, Pod};

    const LIMIT_RANGER_ANNOTATION: &str = "kubernetes.io/limit-ranger";

    fn lr(items: serde_json::Value) -> LimitRange {
        serde_json::from_value(serde_json::json!({
            "metadata": {"name": "lr"},
            "spec": {"limits": items}
        }))
        .unwrap()
    }

    fn pod(spec: serde_json::Value) -> Pod {
        serde_json::from_value(serde_json::json!({"metadata": {"name": "p"}, "spec": spec}))
            .unwrap()
    }

    #[test]
    fn init_containers_are_defaulted_and_annotated() {
        // mergePodResourceRequirements (admission.go:289-313).
        let l = lr(
            serde_json::json!([{"type": "Container", "default": {"cpu": "1"}, "defaultRequest": {"cpu": "100m"}}]),
        );
        let mut p = pod(
            serde_json::json!({"containers": [{"name": "c", "image": "i"}], "initContainers": [{"name": "i0", "image": "i"}]}),
        );
        limit_ranger_admit(&mut p, &[l]);
        let spec = p.spec.unwrap();
        let init = spec.init_containers.unwrap();
        assert_eq!(
            init[0].resources.as_ref().unwrap().limits.as_ref().unwrap()["cpu"],
            "1"
        );
        assert_eq!(
            p.metadata.annotations.unwrap()[LIMIT_RANGER_ANNOTATION],
            "LimitRanger plugin set: cpu request for container c; cpu limit for container c; cpu request for init container i0; cpu limit for init container i0"
        );
    }

    #[test]
    fn ratio_needs_request_and_limit() {
        // limitRequestRatioConstraint (admission.go:379-407).
        let l =
            lr(serde_json::json!([{"type": "Container", "maxLimitRequestRatio": {"cpu": "2"}}]));
        let p = pod(
            serde_json::json!({"containers": [{"name": "c", "image": "i", "resources": {"limits": {"cpu": "1"}}}]}),
        );
        assert_eq!(
            limit_ranger_validate(&p, std::slice::from_ref(&l)).unwrap(),
            "cpu max limit to request ratio per Container is 2, but no request is specified or request is 0"
        );
        let p = pod(
            serde_json::json!({"containers": [{"name": "c", "image": "i", "resources": {"requests": {"cpu": "100m"}, "limits": {"cpu": "1"}}}]}),
        );
        assert_eq!(
            limit_ranger_validate(&p, &[l]).unwrap(),
            "cpu max limit to request ratio per Container is 2, but provided ratio is 10.000000"
        );
    }

    #[test]
    fn pod_totals_take_init_max() {
        // podRequests (admission.go:569-620).
        let l = lr(serde_json::json!([{"type": "Pod", "max": {"cpu": "1"}}]));
        let p = pod(serde_json::json!({
            "containers": [{"name": "c", "image": "i", "resources": {"requests": {"cpu": "100m"}, "limits": {"cpu": "100m"}}}],
            "initContainers": [{"name": "i0", "image": "i", "resources": {"requests": {"cpu": "2"}, "limits": {"cpu": "2"}}}]
        }));
        assert_eq!(
            limit_ranger_validate(&p, &[l]).unwrap(),
            "maximum cpu usage per Pod is 1, but limit is 2"
        );
    }
    #[test]
    fn sidecar_init_containers_are_summed_into_later_init_containers() {
        // podRequests / podLimits (admission.go:569-684): a restartable init
        // container is summed into the pod total and carried into the init
        // containers after it; an ordinary one takes the max.
        let l = lr(serde_json::json!([{"type": "Pod", "max": {"cpu": "400m"}}]));
        let r = |cpu: &str| serde_json::json!({"requests": {"cpu": cpu}, "limits": {"cpu": cpu}});
        let p = pod(serde_json::json!({
            "containers": [{"name": "c", "image": "i", "resources": r("100m")}],
            "initContainers": [
                {"name": "side", "image": "i", "restartPolicy": "Always", "resources": r("200m")},
                {"name": "init", "image": "i", "resources": r("300m")}
            ]
        }));
        // containers 100m + sidecar 200m = 300m; init: 300m + sidecar 200m = 500m.
        assert_eq!(
            limit_ranger_validate(&p, &[l]).unwrap(),
            "maximum cpu usage per Pod is 400m, but limit is 500m"
        );
    }

    #[test]
    #[serial_test::serial]
    fn pod_level_resources_override_only_when_the_gate_is_on() {
        use kubernetes_rs_common::feature_gates::{with_feature, Feature};
        let l = lr(serde_json::json!([{"type": "Pod", "max": {"cpu": "1"}}]));
        // Pod-level requests only; the container limits stay aggregated.
        let p = pod(serde_json::json!({
            "resources": {"requests": {"cpu": "2"}},
            "containers": [{"name": "c", "image": "i",
                "resources": {"requests": {"cpu": "100m"}, "limits": {"cpu": "100m"}}}]
        }));
        {
            let _g = with_feature(Feature::PodLevelResources, false);
            assert_eq!(limit_ranger_validate(&p, std::slice::from_ref(&l)), None);
        }
        let _g = with_feature(Feature::PodLevelResources, true);
        assert_eq!(
            limit_ranger_validate(&p, std::slice::from_ref(&l)).unwrap(),
            "maximum cpu usage per Pod is 1, but request is 2"
        );
        // Pod-level limits override the aggregated limits independently.
        let p = pod(serde_json::json!({
            "resources": {"limits": {"cpu": "3"}},
            "containers": [{"name": "c", "image": "i",
                "resources": {"requests": {"cpu": "100m"}, "limits": {"cpu": "100m"}}}]
        }));
        assert_eq!(
            limit_ranger_validate(&p, &[l]).unwrap(),
            "maximum cpu usage per Pod is 1, but limit is 3"
        );
    }

    #[tokio::test]
    async fn a_failed_limit_range_list_is_an_error_not_an_empty_list() {
        // GetLimitRanges (admission.go:160-164).
        let storage = kubernetes_rs_storage::MemoryStorage::new();
        kubernetes_rs_storage::Storage::create(
            &storage,
            "/registry/limitranges/ns/bad",
            &serde_json::json!("not a limit range"),
        )
        .await
        .unwrap();
        let err = kubernetes_rs_api_server::admission::get_limit_ranges(
            &storage,
            "ns",
            "CREATE",
            "/v1, Resource=pods",
        )
        .await
        .unwrap_err();
        assert_eq!(
            err,
            "unable to CREATE /v1, Resource=pods at this time because there was an error enforcing limit ranges"
        );
        assert!(kubernetes_rs_api_server::admission::get_limit_ranges(
            &storage, "other", "CREATE", "x"
        )
        .await
        .unwrap()
        .is_empty());
    }
    #[test]
    fn supports_attributes_follows_upstream() {
        // SupportsAttributes (admission.go:418-440).
        let s = supports_attributes;
        assert!(s(true, false, None, false)); // pod create
        assert!(!s(true, false, None, true)); // pod update
        assert!(s(true, false, Some("resize"), true)); // pod resize
        assert!(!s(true, false, Some("status"), true));
        assert!(!s(true, false, Some("resize"), false));
        assert!(s(false, true, None, false)); // pvc create
        assert!(s(false, true, None, true)); // pvc update
        assert!(!s(false, true, Some("status"), true)); // pvc status
        assert!(!s(false, true, Some("resize"), true)); // not a pod
        assert!(!s(false, false, None, false)); // other kinds
    }
}

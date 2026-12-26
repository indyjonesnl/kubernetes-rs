//! Unit tests moved from `src/queue/scheduling_gates.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use kubernetes_rs_common::resources::Pod;
    pub use kubernetes_rs_scheduler::framework_runtime::{names, ExtensionPoint};
    pub use kubernetes_rs_scheduler::profile::Profile;
    pub use kubernetes_rs_scheduler::queue::scheduling_queue::{
        PreEnqueuePlugin, PreEnqueuePluginMap,
    };
    pub use std::sync::Arc;
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_common::resources::pod::PodSchedulingGate;
    use kubernetes_rs_common::resources::PodSpec;
    use kubernetes_rs_scheduler::queue::scheduling_gates::*;

    fn pod_with_gates(gates: Option<&[&str]>) -> Pod {
        let spec = PodSpec {
            scheduling_gates: gates.map(|g| {
                g.iter()
                    .map(|n| PodSchedulingGate {
                        name: n.to_string(),
                    })
                    .collect()
            }),
            ..Default::default()
        };
        Pod::new("p", spec)
    }

    /// `TestPreEnqueue` (scheduling_gates_test.go:32-64).
    #[test]
    fn test_pre_enqueue() {
        let pl = SchedulingGates;
        assert!(pl.pre_enqueue(&pod_with_gates(None)).is_success());
        assert_eq!(
            pl.pre_enqueue(&pod_with_gates(Some(&["foo", "bar"]))),
            kubernetes_rs_scheduler::fwk::Status::new(
                kubernetes_rs_scheduler::fwk::Code::UnschedulableAndUnresolvable,
                vec!["waiting for scheduling gates: [foo bar]".to_string()]
            )
        );
        // An empty (non-nil) list carries no gates.
        assert!(pl.pre_enqueue(&pod_with_gates(Some(&[]))).is_success());
    }

    /// `profile.PreEnqueuePlugins()` over the default plugin set.
    #[test]
    fn default_profile_enables_scheduling_gates() {
        let profile = Profile::named("default-scheduler");
        let map = build_pre_enqueue_plugin_map([&profile]);
        let plugins = &map["default-scheduler"];
        assert_eq!(plugins.len(), 1);
        assert_eq!(plugins[0].name(), "SchedulingGates");
    }

    /// End to end through the queue: a gated pod never reaches activeQ
    /// (`runPreEnqueuePlugins` in `moveToActiveQ`) and is released by the
    /// `UpdatePodSchedulingGatesEliminated` event once its gates are gone.
    #[tokio::test]
    async fn gated_pod_stays_out_of_active_q_until_ungated() {
        use kubernetes_rs_scheduler::queue::hints::build_queueing_hint_map_per_profile;
        use kubernetes_rs_scheduler::queue::scheduling_queue::{
            priority_sort_less, PriorityQueue, PriorityQueueOptions,
        };
        let profile = Profile::named("default-scheduler");
        let queue = PriorityQueue::new(
            priority_sort_less(),
            PriorityQueueOptions {
                queueing_hint_map: build_queueing_hint_map_per_profile(
                    [&profile],
                    &Default::default(),
                    &Default::default(),
                ),
                pre_enqueue_plugin_map: build_pre_enqueue_plugin_map([&profile]),
                ..Default::default()
            },
        );
        let mut gated = pod_with_gates(Some(&["foo"]));
        gated.metadata.uid = "uid".to_string();
        queue.add(gated.clone());
        assert!(queue.pods_in_active_q().is_empty());
        assert_eq!(queue.unschedulable_pods().len(), 1);

        let mut ungated = pod_with_gates(Some(&[]));
        ungated.metadata.uid = "uid".to_string();
        queue.update(Some(&gated), &ungated);
        assert_eq!(queue.pods_in_active_q().len(), 1);
        assert!(queue.unschedulable_pods().is_empty());
    }

    /// `DynamicResources.PreEnqueue` (dynamicresources.go:246-259): a pod whose
    /// ResourceClaim does not exist stays out of activeQ until the claim is
    /// added.
    #[tokio::test]
    async fn pod_with_a_missing_claim_is_gated_until_the_claim_exists() {
        use kubernetes_rs_common::resources::ResourceClaim;
        use kubernetes_rs_scheduler::queue::dra_hints::ResourceClaimCache;
        use kubernetes_rs_scheduler::queue::events::{ActionType, ClusterEvent, EventResource};
        use kubernetes_rs_scheduler::queue::hints::build_queueing_hint_map_per_profile;
        use kubernetes_rs_scheduler::queue::scheduling_queue::{
            priority_sort_less, PriorityQueue, PriorityQueueOptions,
        };
        let profile = Profile::named("default-scheduler");
        let claims = ResourceClaimCache::default();
        let queue = PriorityQueue::new(
            priority_sort_less(),
            PriorityQueueOptions {
                queueing_hint_map: build_queueing_hint_map_per_profile(
                    [&profile],
                    &claims,
                    &Default::default(),
                ),
                pre_enqueue_plugin_map: build_pre_enqueue_plugin_map_with_state(
                    [&profile],
                    None,
                    Some(&claims),
                ),
                ..Default::default()
            },
        );
        let pod: Pod = serde_json::from_value(serde_json::json!({
            "metadata": {"name": "p", "namespace": "default", "uid": "uid"},
            "spec": {"containers": [{"name": "c"}],
                     "resourceClaims": [{"name": "r", "resourceClaimName": "c"}]}
        }))
        .unwrap();
        queue.add(pod);
        assert!(queue.pods_in_active_q().is_empty());
        assert_eq!(queue.unschedulable_pods().len(), 1);

        let claim: ResourceClaim = serde_json::from_value(serde_json::json!({
            "metadata": {"name": "c", "namespace": "default", "uid": "claim-uid"},
            "spec": {"devices": {}}
        }))
        .unwrap();
        claims.insert(claim.clone());
        queue.move_all_to_active_or_backoff_queue(
            &ClusterEvent::new(EventResource::ResourceClaim, ActionType::ADD),
            None,
            Some(std::sync::Arc::new(claim)),
            None,
        );
        assert_eq!(queue.pods_in_active_q().len(), 1);
        assert!(queue.unschedulable_pods().is_empty());
    }

    /// The ResourceClaimTemplate flow: the pod is gated until the controller
    /// has recorded the generated claim in its status
    /// (`UpdatePodGeneratedResourceClaim`), the claim already existing.
    #[tokio::test]
    async fn pod_with_a_template_claim_is_released_by_its_status_update() {
        use kubernetes_rs_common::resources::ResourceClaim;
        use kubernetes_rs_scheduler::queue::dra_hints::ResourceClaimCache;
        use kubernetes_rs_scheduler::queue::hints::build_queueing_hint_map_per_profile;
        use kubernetes_rs_scheduler::queue::scheduling_queue::{
            priority_sort_less, PriorityQueue, PriorityQueueOptions,
        };
        let profile = Profile::named("default-scheduler");
        let claims = ResourceClaimCache::default();
        let claim: ResourceClaim = serde_json::from_value(serde_json::json!({
            "metadata": {"name": "p-r-abc", "namespace": "default", "uid": "claim-uid",
                "ownerReferences": [{"apiVersion": "v1", "kind": "Pod", "name": "p",
                    "uid": "uid", "controller": true}]},
            "spec": {"devices": {}}
        }))
        .unwrap();
        claims.insert(claim);
        let queue = PriorityQueue::new(
            priority_sort_less(),
            PriorityQueueOptions {
                queueing_hint_map: build_queueing_hint_map_per_profile(
                    [&profile],
                    &claims,
                    &Default::default(),
                ),
                pre_enqueue_plugin_map: build_pre_enqueue_plugin_map_with_state(
                    [&profile],
                    None,
                    Some(&claims),
                ),
                ..Default::default()
            },
        );
        let pod: Pod = serde_json::from_value(serde_json::json!({
            "metadata": {"name": "p", "namespace": "default", "uid": "uid"},
            "spec": {"containers": [{"name": "c"}],
                     "resourceClaims": [{"name": "r", "resourceClaimTemplateName": "t"}]}
        }))
        .unwrap();
        queue.add(pod.clone());
        assert!(queue.pods_in_active_q().is_empty());

        let mut updated = pod.clone();
        updated.status = Some(
            serde_json::from_value(serde_json::json!({
                "resourceClaimStatuses": [{"name": "r", "resourceClaimName": "p-r-abc"}]
            }))
            .unwrap(),
        );
        queue.update(Some(&pod), &updated);
        assert_eq!(queue.pods_in_active_q().len(), 1);
    }
}

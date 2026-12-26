//! Unit tests moved from `src/scheduler.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use chrono::Utc;
    pub use kubernetes_rs_common::{
        resources::{EventSource, EventType, Node, ObjectReference, Pod, PriorityClass},
        types::Phase,
    };
    pub use kubernetes_rs_scheduler::advanced::{
        check_host_port_conflicts, check_node_affinity, check_pod_affinity,
        check_pod_anti_affinity, check_taints_tolerations, check_topology_spread_constraints,
        parse_resource_quantity,
    };
    pub use kubernetes_rs_scheduler::data_plane::{ApiBackend, DataPlane};
    pub use kubernetes_rs_scheduler::diagnosis::{fit_error_message, Diagnosis};
    pub use kubernetes_rs_scheduler::framework_runtime::{names, ExtensionPoint};
    pub use kubernetes_rs_scheduler::profile::DEFAULT_SCHEDULER_NAME;
    pub use kubernetes_rs_scheduler::queue::{
        hints, node_scheduling_properties_change, pod_scheduling_properties_change,
        priority_sort_less, ActionType, ClusterEvent, EventObject, EventResource, NominatingInfo,
        PriorityQueue, PriorityQueueOptions, QueuedPodInfo, EVENT_ASSIGNED_POD_ADD,
        EVENT_ASSIGNED_POD_DELETE,
    };
    pub use kubernetes_rs_scheduler::volume_binding::{self, PreFilterOutcome};
    pub use kubernetes_rs_storage::{
        build_key, build_prefix, EventRecorder, Storage, StorageBackend, WatchEvent,
    };
    pub use std::sync::atomic::{AtomicUsize, Ordering};
    pub use std::{collections::HashMap, sync::Arc, time::Duration};
    pub use tracing::{debug, error, info, warn};
}

// Unit tests for the DisruptionTarget condition are verified inline:
mod tests {
    fn test_queue() -> Arc<PriorityQueue> {
        PriorityQueue::new(priority_sort_less(), PriorityQueueOptions::default())
    }

    use super::__parent::*;
    use kubernetes_rs_common::resources::{Container, PodSpec, PodStatus};
    use kubernetes_rs_common::types::ObjectMeta;
    use kubernetes_rs_scheduler::scheduler::*;
    use kubernetes_rs_storage::{MemoryStorage, WatchStream};

    fn make_node(name: &str) -> Node {
        Node {
            type_meta: kubernetes_rs_common::types::TypeMeta {
                kind: "Node".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: {
                let mut m = ObjectMeta::new(name);
                m.labels = Some({
                    let mut labels = HashMap::new();
                    labels.insert("kubernetes.io/os".to_string(), "linux".to_string());
                    labels.insert("kubernetes.io/arch".to_string(), "amd64".to_string());
                    labels.insert("kubernetes.io/hostname".to_string(), name.to_string());
                    labels
                });
                m
            },
            spec: None,
            status: Some(kubernetes_rs_common::resources::NodeStatus {
                conditions: Some(vec![kubernetes_rs_common::resources::NodeCondition {
                    condition_type: "Ready".to_string(),
                    status: "True".to_string(),
                    reason: Some("KubeletReady".to_string()),
                    message: Some("kubelet is posting ready status".to_string()),
                    last_heartbeat_time: Some(Utc::now()),
                    last_transition_time: Some(Utc::now()),
                }]),
                capacity: Some({
                    let mut m = HashMap::new();
                    m.insert("cpu".to_string(), "4".to_string());
                    m.insert("memory".to_string(), "8Gi".to_string());
                    m.insert("pods".to_string(), "110".to_string());
                    m
                }),
                allocatable: Some({
                    let mut m = HashMap::new();
                    m.insert("cpu".to_string(), "4".to_string());
                    m.insert("memory".to_string(), "8Gi".to_string());
                    m.insert("pods".to_string(), "110".to_string());
                    m
                }),
                addresses: None,
                daemon_endpoints: None,
                node_info: None,
                images: None,
                volumes_in_use: None,
                volumes_attached: None,
                config: None,
                runtime_handlers: None,
                features: None,
                declared_features: None,
                ..Default::default()
            }),
        }
    }

    fn make_pending_pod(name: &str, ns: &str) -> Pod {
        Pod {
            type_meta: kubernetes_rs_common::types::TypeMeta {
                kind: "Pod".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: {
                let mut m = ObjectMeta::new(name);
                m.namespace = Some(ns.to_string());
                m
            },
            spec: Some(PodSpec {
                containers: vec![kubernetes_rs_common::resources::Container {
                    name: "main".to_string(),
                    image: "busybox".to_string(),
                    command: None,
                    args: None,
                    working_dir: None,
                    ports: None,
                    env: None,
                    env_from: None,
                    resources: None,
                    volume_mounts: None,
                    volume_devices: None,
                    liveness_probe: None,
                    readiness_probe: None,
                    startup_probe: None,
                    lifecycle: None,
                    termination_message_path: None,
                    termination_message_policy: None,
                    image_pull_policy: None,
                    security_context: None,
                    stdin: None,
                    stdin_once: None,
                    tty: None,
                    resize_policy: None,
                    restart_policy: None,
                    ..Default::default()
                }],
                scheduler_name: Some("default-scheduler".to_string()),
                init_containers: None,
                ephemeral_containers: None,
                restart_policy: None,
                termination_grace_period_seconds: None,
                dns_policy: None,
                node_selector: None,
                service_account_name: None,
                service_account: None,
                automount_service_account_token: None,
                node_name: None,
                host_network: None,
                host_pid: None,
                host_ipc: None,
                security_context: None,
                image_pull_secrets: None,
                hostname: None,
                subdomain: None,
                affinity: None,
                tolerations: None,
                host_aliases: None,
                priority_class_name: None,
                priority: None,
                preemption_policy: None,
                overhead: None,
                topology_spread_constraints: None,
                volumes: None,
                active_deadline_seconds: None,
                dns_config: None,
                enable_service_links: None,
                readiness_gates: None,
                runtime_class_name: None,
                os: None,
                set_hostname_as_fqdn: None,
                share_process_namespace: None,
                scheduling_gates: None,
                resource_claims: None,
                host_users: None,
                resources: None,
                ..Default::default()
            }),
            status: Some(PodStatus {
                phase: Some(Phase::Pending),
                message: None,
                reason: None,
                host_ip: None,
                pod_ip: None,
                conditions: None,
                container_statuses: None,
                init_container_statuses: None,
                ephemeral_container_statuses: None,
                start_time: None,
                qos_class: None,
                nominated_node_name: None,
                host_i_ps: None,
                pod_i_ps: None,
                resize: None,
                resource_claim_statuses: None,
                observed_generation: None,
                ..Default::default()
            }),
        }
    }

    #[tokio::test]
    async fn test_scheduler_assigns_pod_to_node() {
        let storage = Arc::new(MemoryStorage::new());
        let scheduler =
            Scheduler::new_with_name(storage.clone(), 1, "default-scheduler".to_string());

        // Create two nodes
        let node1 = make_node("node-1");
        let node2 = make_node("node-2");
        storage
            .create("/registry/nodes/node-1", &node1)
            .await
            .unwrap();
        storage
            .create("/registry/nodes/node-2", &node2)
            .await
            .unwrap();

        // Create a pending pod
        let pod = make_pending_pod("test-pod", "default");
        storage
            .create("/registry/pods/default/test-pod", &pod)
            .await
            .unwrap();

        // Run one scheduling cycle
        scheduler.schedule_pending_pods().await.unwrap();

        // Pod should now have a node name assigned
        let scheduled_pod: Pod = storage
            .get("/registry/pods/default/test-pod")
            .await
            .unwrap();
        let node_name = scheduled_pod
            .spec
            .as_ref()
            .and_then(|s| s.node_name.as_ref());
        assert!(
            node_name.is_some(),
            "Pod should be assigned to a node after scheduling"
        );
        let node_name = node_name.unwrap();
        assert!(
            node_name == "node-1" || node_name == "node-2",
            "Pod should be on node-1 or node-2, got: {}",
            node_name
        );

        // Pod should have PodScheduled condition
        let conditions = scheduled_pod
            .status
            .as_ref()
            .and_then(|s| s.conditions.as_ref());
        assert!(conditions.is_some(), "Pod should have conditions");
        let has_scheduled = conditions
            .unwrap()
            .iter()
            .any(|c| c.condition_type == "PodScheduled" && c.status == "True");
        assert!(has_scheduled, "Pod should have PodScheduled=True condition");
    }

    /// VolumeBinding wiring (#3017): a pod whose PVC does not exist is
    /// UnschedulableAndUnresolvable; once a bound PVC whose PV fits only
    /// `node-2` exists, the pod lands on `node-2`.
    #[tokio::test]
    async fn test_volume_binding_filters_nodes_by_pv_affinity() {
        let storage = Arc::new(MemoryStorage::new());
        let scheduler =
            Scheduler::new_with_name(storage.clone(), 1, "default-scheduler".to_string());
        for n in ["node-1", "node-2"] {
            let mut node = make_node(n);
            node.metadata.labels =
                Some(HashMap::from([("kubernetes.io/hostname".into(), n.into())]));
            storage
                .create(&format!("/registry/nodes/{n}"), &node)
                .await
                .unwrap();
        }
        let mut pod = make_pending_pod("vol-pod", "default");
        pod.spec.as_mut().unwrap().volumes = Some(vec![serde_json::from_value(
            serde_json::json!({"name": "v", "persistentVolumeClaim": {"claimName": "claim"}}),
        )
        .unwrap()]);
        storage
            .create("/registry/pods/default/vol-pod", &pod)
            .await
            .unwrap();

        scheduler.schedule_pending_pods().await.unwrap();
        let p: Pod = storage.get("/registry/pods/default/vol-pod").await.unwrap();
        assert!(
            p.spec.as_ref().and_then(|s| s.node_name.as_ref()).is_none(),
            "pod with a missing PVC must not be scheduled"
        );

        let pvc: kubernetes_rs_common::resources::PersistentVolumeClaim =
            serde_json::from_value(serde_json::json!({
                "apiVersion": "v1", "kind": "PersistentVolumeClaim",
                "metadata": {"name": "claim", "namespace": "default",
                    "annotations": {"pv.kubernetes.io/bind-completed": "yes"}},
                "spec": {"volumeName": "pv1", "storageClassName": "std",
                    "resources": {"requests": {"storage": "1Gi"}}},
                "status": {"phase": "Bound"}
            }))
            .unwrap();
        storage
            .create("/registry/persistentvolumeclaims/default/claim", &pvc)
            .await
            .unwrap();
        let pv: kubernetes_rs_common::resources::PersistentVolume =
            serde_json::from_value(serde_json::json!({
                "apiVersion": "v1", "kind": "PersistentVolume",
                "metadata": {"name": "pv1"},
                "spec": {"capacity": {"storage": "1Gi"}, "accessModes": ["ReadWriteOnce"],
                    "storageClassName": "std", "hostPath": {"path": "/x"},
                    "nodeAffinity": {"required": {"nodeSelectorTerms": [{"matchExpressions": [
                        {"key": "kubernetes.io/hostname", "operator": "In", "values": ["node-2"]}]}]}}},
                "status": {"phase": "Bound"}
            }))
            .unwrap();
        storage
            .create("/registry/persistentvolumes/pv1", &pv)
            .await
            .unwrap();

        scheduler.schedule_pending_pods().await.unwrap();
        let p: Pod = storage.get("/registry/pods/default/vol-pod").await.unwrap();
        assert_eq!(
            p.spec.as_ref().and_then(|s| s.node_name.as_deref()),
            Some("node-2")
        );
    }

    /// VolumeBinding Score wiring (#3036), StorageCapacityScoring on: with the
    /// default shape (utilization 0 -> 100, 100 -> 0) the node whose static
    /// PV leaves more room wins even though `node-1` would win the tie-break.
    // `serial`: it flips a process-global feature gate that
    // `scheduler_config::tests::wired_into_validate_profiles` (also serial)
    // resets; unserialised, plain `cargo test` raced them.
    #[tokio::test]
    #[serial_test::serial]
    async fn test_volume_binding_score_prefers_node_with_more_free_capacity() {
        let _gate = kubernetes_rs_common::feature_gates::with_feature(
            kubernetes_rs_common::feature_gates::Feature::StorageCapacityScoring,
            true,
        );
        let storage = Arc::new(MemoryStorage::new());
        let scheduler =
            Scheduler::new_with_name(storage.clone(), 1, "default-scheduler".to_string());
        for n in ["node-1", "node-2"] {
            let mut node = make_node(n);
            node.metadata.labels =
                Some(HashMap::from([("kubernetes.io/hostname".into(), n.into())]));
            storage
                .create(&format!("/registry/nodes/{n}"), &node)
                .await
                .unwrap();
        }
        let class: kubernetes_rs_common::resources::StorageClass =
            serde_json::from_value(serde_json::json!({
                "apiVersion": "storage.k8s.io/v1", "kind": "StorageClass",
                "metadata": {"name": "wait"},
                "provisioner": "kubernetes.io/no-provisioner",
                "volumeBindingMode": "WaitForFirstConsumer"
            }))
            .unwrap();
        storage
            .create("/registry/storageclasses/wait", &class)
            .await
            .unwrap();
        let pvc: kubernetes_rs_common::resources::PersistentVolumeClaim =
            serde_json::from_value(serde_json::json!({
                "apiVersion": "v1", "kind": "PersistentVolumeClaim",
                "metadata": {"name": "claim", "namespace": "default"},
                "spec": {"storageClassName": "wait",
                    "resources": {"requests": {"storage": "1Gi"}}},
                "status": {"phase": "Pending"}
            }))
            .unwrap();
        storage
            .create("/registry/persistentvolumeclaims/default/claim", &pvc)
            .await
            .unwrap();
        for (node, size) in [("node-1", "1Gi"), ("node-2", "10Gi")] {
            let pv: kubernetes_rs_common::resources::PersistentVolume =
                serde_json::from_value(serde_json::json!({
                    "apiVersion": "v1", "kind": "PersistentVolume",
                    "metadata": {"name": format!("pv-{node}")},
                    "spec": {"capacity": {"storage": size}, "accessModes": ["ReadWriteOnce"],
                        "storageClassName": "wait", "hostPath": {"path": "/x"},
                        "nodeAffinity": {"required": {"nodeSelectorTerms": [{"matchExpressions": [
                            {"key": "kubernetes.io/hostname", "operator": "In", "values": [node]}]}]}}},
                    "status": {"phase": "Available"}
                }))
                .unwrap();
            storage
                .create(&format!("/registry/persistentvolumes/pv-{node}"), &pv)
                .await
                .unwrap();
        }
        let mut pod = make_pending_pod("score-pod", "default");
        pod.spec.as_mut().unwrap().volumes = Some(vec![serde_json::from_value(
            serde_json::json!({"name": "v", "persistentVolumeClaim": {"claimName": "claim"}}),
        )
        .unwrap()]);
        storage
            .create("/registry/pods/default/score-pod", &pod)
            .await
            .unwrap();

        scheduler.schedule_pending_pods().await.unwrap();
        let p: Pod = storage
            .get("/registry/pods/default/score-pod")
            .await
            .unwrap();
        assert_eq!(
            p.spec.as_ref().and_then(|s| s.node_name.as_deref()),
            Some("node-2")
        );
    }

    /// Fixture: two nodes, a WaitForFirstConsumer class, an unbound claim and
    /// one static PV on node-2, plus a pod using the claim.
    async fn wffc_fixture(storage: &Arc<MemoryStorage>) {
        for n in ["node-1", "node-2"] {
            let mut node = make_node(n);
            node.metadata.labels =
                Some(HashMap::from([("kubernetes.io/hostname".into(), n.into())]));
            storage
                .create(&format!("/registry/nodes/{n}"), &node)
                .await
                .unwrap();
        }
        let class: kubernetes_rs_common::resources::StorageClass =
            serde_json::from_value(serde_json::json!({
                "apiVersion": "storage.k8s.io/v1", "kind": "StorageClass",
                "metadata": {"name": "wait"},
                "provisioner": "kubernetes.io/no-provisioner",
                "volumeBindingMode": "WaitForFirstConsumer"
            }))
            .unwrap();
        storage
            .create("/registry/storageclasses/wait", &class)
            .await
            .unwrap();
        let pvc: kubernetes_rs_common::resources::PersistentVolumeClaim =
            serde_json::from_value(serde_json::json!({
                "apiVersion": "v1", "kind": "PersistentVolumeClaim",
                "metadata": {"name": "claim", "namespace": "default", "uid": "claim-uid"},
                "spec": {"storageClassName": "wait",
                    "resources": {"requests": {"storage": "1Gi"}}},
                "status": {"phase": "Pending"}
            }))
            .unwrap();
        storage
            .create("/registry/persistentvolumeclaims/default/claim", &pvc)
            .await
            .unwrap();
        let pv: kubernetes_rs_common::resources::PersistentVolume =
            serde_json::from_value(serde_json::json!({
                "apiVersion": "v1", "kind": "PersistentVolume",
                "metadata": {"name": "pv-node-2"},
                "spec": {"capacity": {"storage": "1Gi"}, "accessModes": ["ReadWriteOnce"],
                    "storageClassName": "wait", "hostPath": {"path": "/x"},
                    "nodeAffinity": {"required": {"nodeSelectorTerms": [{"matchExpressions": [
                        {"key": "kubernetes.io/hostname", "operator": "In", "values": ["node-2"]}]}]}}},
                "status": {"phase": "Available"}
            }))
            .unwrap();
        storage
            .create("/registry/persistentvolumes/pv-node-2", &pv)
            .await
            .unwrap();
        let mut pod = make_pending_pod("wffc-pod", "default");
        pod.spec.as_mut().unwrap().volumes = Some(vec![serde_json::from_value(
            serde_json::json!({"name": "v", "persistentVolumeClaim": {"claimName": "claim"}}),
        )
        .unwrap()]);
        storage
            .create("/registry/pods/default/wffc-pod", &pod)
            .await
            .unwrap();
    }

    /// Reserve -> PreBind -> Bind (schedule_one.go:211, :327, :332): the pod is
    /// only bound once PreBind has written the PV claimRef and the PV
    /// controller (simulated here) has completed the PVC binding.
    #[tokio::test]
    async fn test_try_schedule_pod_prebinds_volumes_before_binding_pod() {
        let storage = Arc::new(MemoryStorage::new());
        let mut scheduler =
            Scheduler::new_with_name(storage.clone(), 1, "default-scheduler".to_string());
        scheduler
            .profiles
            .get_mut("default-scheduler")
            .unwrap()
            .volume_bind_timeout = Duration::from_secs(10);
        scheduler.volume_bind_poll = Duration::from_millis(20);
        wffc_fixture(&storage).await;

        // PV controller: once the scheduler has set claimRef, bind the PVC.
        let st = storage.clone();
        let controller = tokio::spawn(async move {
            for _ in 0..250 {
                tokio::time::sleep(Duration::from_millis(20)).await;
                let pv: kubernetes_rs_common::resources::PersistentVolume = st
                    .get("/registry/persistentvolumes/pv-node-2")
                    .await
                    .unwrap();
                if pv.spec.claim_ref.is_some() {
                    let mut pvc: kubernetes_rs_common::resources::PersistentVolumeClaim = st
                        .get("/registry/persistentvolumeclaims/default/claim")
                        .await
                        .unwrap();
                    pvc.spec.volume_name = Some("pv-node-2".into());
                    pvc.metadata
                        .annotations
                        .get_or_insert_with(HashMap::new)
                        .insert("pv.kubernetes.io/bind-completed".into(), "yes".into());
                    st.update("/registry/persistentvolumeclaims/default/claim", &pvc)
                        .await
                        .unwrap();
                    return;
                }
            }
        });

        scheduler
            .try_schedule_pod(&test_queue(), "pods/default/wffc-pod")
            .await
            .unwrap();
        controller.await.unwrap();

        let pv: kubernetes_rs_common::resources::PersistentVolume = storage
            .get("/registry/persistentvolumes/pv-node-2")
            .await
            .unwrap();
        let cr = pv.spec.claim_ref.expect("PreBind must set the PV claimRef");
        assert_eq!(cr.name.as_deref(), Some("claim"));
        let p: Pod = storage
            .get("/registry/pods/default/wffc-pod")
            .await
            .unwrap();
        assert_eq!(
            p.spec.as_ref().and_then(|s| s.node_name.as_deref()),
            Some("node-2")
        );
        // `assume` (schedule_one.go:955) and `FinishBinding` (:1011): the
        // bound pod stays assumed until the informer's Add event confirms it.
        assert_eq!(scheduler.cache.assumed_count(), 1);
        assert_eq!(scheduler.cache.pods_on_node("node-2").len(), 1);
    }

    /// A PreBind failure (BindTimeoutSeconds elapsed without the PV controller
    /// binding) must leave the pod unscheduled and return an error so the
    /// work queue retries (handleBindingCycleError, schedule_one.go:356-368).
    #[tokio::test]
    async fn test_try_schedule_pod_prebind_timeout_leaves_pod_unbound() {
        let storage = Arc::new(MemoryStorage::new());
        let mut scheduler =
            Scheduler::new_with_name(storage.clone(), 1, "default-scheduler".to_string());
        scheduler
            .profiles
            .get_mut("default-scheduler")
            .unwrap()
            .volume_bind_timeout = Duration::from_millis(200);
        scheduler.volume_bind_poll = Duration::from_millis(20);
        wffc_fixture(&storage).await;

        let r = scheduler
            .try_schedule_pod(&test_queue(), "pods/default/wffc-pod")
            .await;
        assert!(r.is_err(), "PreBind timeout must surface as an error");
        // `ForgetPod` after a binding failure (schedule_one.go:369).
        assert_eq!(
            scheduler.cache.pod_count(),
            0,
            "failed binding is forgotten"
        );
        assert_eq!(scheduler.cache.assumed_count(), 0);
        let p: Pod = storage
            .get("/registry/pods/default/wffc-pod")
            .await
            .unwrap();
        assert!(p.spec.as_ref().and_then(|s| s.node_name.as_ref()).is_none());
    }

    /// `bindingCycle` (schedule_one.go:281-299) under
    /// `NominatedNodeNameForExpectation`: a PreBind that will work (here
    /// VolumeBinding's) nominates the pod to the chosen node before it runs,
    /// and the pod stays nominated when PreBind then fails.
    #[tokio::test]
    #[serial_test::serial]
    async fn test_try_schedule_pod_nominates_before_a_prebind_that_will_work() {
        let storage = Arc::new(MemoryStorage::new());
        let mut scheduler =
            Scheduler::new_with_name(storage.clone(), 1, "default-scheduler".to_string());
        scheduler
            .profiles
            .get_mut("default-scheduler")
            .unwrap()
            .volume_bind_timeout = Duration::from_millis(100);
        scheduler.volume_bind_poll = Duration::from_millis(20);
        wffc_fixture(&storage).await;
        let _ = scheduler
            .try_schedule_pod(&test_queue(), "pods/default/wffc-pod")
            .await;
        let p: Pod = storage
            .get("/registry/pods/default/wffc-pod")
            .await
            .unwrap();
        assert!(p.spec.as_ref().and_then(|s| s.node_name.as_ref()).is_none());
        assert_eq!(
            p.status
                .as_ref()
                .and_then(|s| s.nominated_node_name.as_deref()),
            Some("node-2")
        );
    }

    /// With the gate off the PreFlights do not run and nothing is nominated.
    #[tokio::test]
    #[serial_test::serial]
    async fn test_try_schedule_pod_does_not_nominate_without_the_gate() {
        kubernetes_rs_common::feature_gates::set_from_str("NominatedNodeNameForExpectation=false")
            .unwrap();
        let storage = Arc::new(MemoryStorage::new());
        let mut scheduler =
            Scheduler::new_with_name(storage.clone(), 1, "default-scheduler".to_string());
        scheduler
            .profiles
            .get_mut("default-scheduler")
            .unwrap()
            .volume_bind_timeout = Duration::from_millis(100);
        scheduler.volume_bind_poll = Duration::from_millis(20);
        wffc_fixture(&storage).await;
        let _ = scheduler
            .try_schedule_pod(&test_queue(), "pods/default/wffc-pod")
            .await;
        kubernetes_rs_common::feature_gates::reset_to_defaults();
        let p: Pod = storage
            .get("/registry/pods/default/wffc-pod")
            .await
            .unwrap();
        assert!(p
            .status
            .as_ref()
            .and_then(|s| s.nominated_node_name.as_ref())
            .is_none());
    }

    /// `ClearingNominatedNodeNameAfterBinding`: a pod that ends up bound has
    /// no nomination, whether it was nominated by preemption or by the
    /// PreFlight path.
    #[tokio::test]
    #[serial_test::serial]
    async fn test_bind_clears_the_nomination() {
        let storage = Arc::new(MemoryStorage::new());
        let scheduler =
            Scheduler::new_with_name(storage.clone(), 1, "default-scheduler".to_string());
        nominated_fixture(&storage, serde_json::json!({}), true).await;
        // A node with room for the pod, which is nominated to a full one.
        let free: Node = serde_json::from_value(serde_json::json!({
            "metadata": {"name": "node-2"},
            "status": {"allocatable": {"cpu": "4", "memory": "10Gi", "pods": "10"}}
        }))
        .unwrap();
        storage
            .create("/registry/nodes/node-2", &free)
            .await
            .unwrap();
        scheduler
            .try_schedule_pod(&test_queue(), "pods/default/nominated")
            .await
            .unwrap();
        let p: Pod = storage
            .get("/registry/pods/default/nominated")
            .await
            .unwrap();
        assert!(p.spec.as_ref().and_then(|s| s.node_name.as_ref()).is_some());
        assert!(p
            .status
            .as_ref()
            .and_then(|s| s.nominated_node_name.as_ref())
            .is_none());
    }

    /// DynamicResources PreBind through `try_schedule_pod` (storage mode): the
    /// pod that binds with an allocated claim is recorded in its `reservedFor`.
    #[tokio::test]
    async fn test_try_schedule_pod_reserves_allocated_claims() {
        let storage = Arc::new(MemoryStorage::new());
        let scheduler =
            Scheduler::new_with_name(storage.clone(), 1, "default-scheduler".to_string());
        storage
            .create("/registry/nodes/node-1", &make_node("node-1"))
            .await
            .unwrap();
        let claim: kubernetes_rs_common::resources::ResourceClaim =
            serde_json::from_value(serde_json::json!({
                "metadata": {"name": "c", "namespace": "default"},
                "spec": {"devices": {}},
                "status": {"allocation": {"devices": {}}}
            }))
            .unwrap();
        storage
            .create("/registry/resourceclaims/default/c", &claim)
            .await
            .unwrap();
        let mut pod = make_pending_pod("p", "default");
        pod.metadata.uid = "p-uid".to_string();
        pod.spec.as_mut().unwrap().resource_claims = Some(
            serde_json::from_value(serde_json::json!([
                {"name": "r", "resourceClaimName": "c"}
            ]))
            .unwrap(),
        );
        storage
            .create("/registry/pods/default/p", &pod)
            .await
            .unwrap();
        scheduler
            .try_schedule_pod(&test_queue(), "pods/default/p")
            .await
            .unwrap();
        let bound: Pod = storage.get("/registry/pods/default/p").await.unwrap();
        assert_eq!(
            bound.spec.as_ref().and_then(|s| s.node_name.as_deref()),
            Some("node-1")
        );
        let claim: kubernetes_rs_common::resources::ResourceClaim = storage
            .get("/registry/resourceclaims/default/c")
            .await
            .unwrap();
        let reserved = claim.status.unwrap().reserved_for;
        assert_eq!(reserved.len(), 1);
        assert_eq!(reserved[0].uid, "p-uid");
        assert_eq!(reserved[0].resource, "pods");
    }

    /// A pod nominated to a node by an earlier preemption, whose cycle now fails.
    async fn nominated_fixture(
        storage: &MemoryStorage,
        pod_spec: serde_json::Value,
        with_node: bool,
    ) {
        if with_node {
            let node: Node = serde_json::from_value(serde_json::json!({
                "metadata": {"name": "node-1"},
                "status": {"allocatable": {"cpu": "1", "memory": "10Gi", "pods": "10"}}
            }))
            .unwrap();
            storage
                .create("/registry/nodes/node-1", &node)
                .await
                .unwrap();
            let held = stored_pod(storage, "held", "node-1", 0, None).await;
            let mut held = held;
            held.spec.as_mut().unwrap().containers[0].resources =
                Some(kubernetes_rs_common::types::ResourceRequirements {
                    requests: Some(HashMap::from([("cpu".to_string(), "1".to_string())])),
                    limits: None,
                    claims: None,
                });
            storage
                .update("/registry/pods/default/held", &held)
                .await
                .unwrap();
        }
        let mut p = stored_pod(storage, "nominated", "", 1000, Some("node-1")).await;
        {
            let spec = p.spec.as_mut().unwrap();
            spec.containers[0].resources =
                Some(kubernetes_rs_common::types::ResourceRequirements {
                    requests: Some(HashMap::from([("cpu".to_string(), "1".to_string())])),
                    limits: None,
                    claims: None,
                });
            for (k, v) in pod_spec.as_object().unwrap() {
                match k.as_str() {
                    "preemptionPolicy" => spec.preemption_policy = v.as_str().map(str::to_string),
                    "nodeSelector" => {
                        spec.node_selector = serde_json::from_value(v.clone()).unwrap()
                    }
                    _ => unreachable!(),
                }
            }
        }
        storage
            .update("/registry/pods/default/nominated", &p)
            .await
            .unwrap();
    }

    async fn nominated_node_of(storage: &MemoryStorage) -> Option<String> {
        let p: Pod = storage
            .get("/registry/pods/default/nominated")
            .await
            .unwrap();
        p.status.and_then(|s| s.nominated_node_name)
    }

    /// `PostFilterResult` with `NominatedNodeName: ""` when preemption cannot
    /// help (preemption.go:309-312), applied by `handleSchedulingFailure`
    /// (schedule_one.go:1103-1105, `updatePod`): the stale nomination goes, in
    /// the nominator and on the pod.
    #[tokio::test]
    async fn test_failed_preemption_clears_the_nomination() {
        let storage = Arc::new(MemoryStorage::new());
        let scheduler =
            Scheduler::new_with_name(storage.clone(), 1, "default-scheduler".to_string());
        // The node is full for the pod, but its nodeSelector can never match:
        // UnschedulableAndUnresolvable, so no candidate.
        nominated_fixture(
            &storage,
            serde_json::json!({"nodeSelector": {"disk": "ssd"}}),
            true,
        )
        .await;
        let queue = test_queue();
        let pod: Pod = storage
            .get("/registry/pods/default/nominated")
            .await
            .unwrap();
        queue.add_nominated_pod(
            &pod,
            Some(&kubernetes_rs_scheduler::queue::nominator::NominatingInfo::noop()),
        );
        assert_eq!(
            queue
                .nominated_nodes()
                .get("nominated-uid")
                .map(String::as_str),
            Some("node-1")
        );

        scheduler
            .try_schedule_pod(&queue, "pods/default/nominated")
            .await
            .unwrap();

        assert_eq!(nominated_node_of(&storage).await, None);
        assert_ne!(
            queue
                .nominated_nodes()
                .get("nominated-uid")
                .map(String::as_str),
            Some("node-1")
        );
    }

    /// A nil PostFilter result (not eligible: `preemptionPolicy: Never`) leaves
    /// the nomination as it is (`ModeNoop`).
    #[tokio::test]
    async fn test_ineligible_pod_keeps_its_nomination() {
        let storage = Arc::new(MemoryStorage::new());
        let scheduler =
            Scheduler::new_with_name(storage.clone(), 1, "default-scheduler".to_string());
        nominated_fixture(
            &storage,
            serde_json::json!({"preemptionPolicy": "Never"}),
            true,
        )
        .await;
        scheduler
            .try_schedule_pod(&test_queue(), "pods/default/nominated")
            .await
            .unwrap();
        assert_eq!(nominated_node_of(&storage).await.as_deref(), Some("node-1"));
    }

    /// `ErrNoNodesAvailable` returns `clearNominatedNode` (schedule_one.go:155-157).
    #[tokio::test]
    async fn test_no_nodes_clears_the_nomination() {
        let storage = Arc::new(MemoryStorage::new());
        let scheduler =
            Scheduler::new_with_name(storage.clone(), 1, "default-scheduler".to_string());
        nominated_fixture(&storage, serde_json::json!({}), false).await;
        scheduler
            .try_schedule_pod(&test_queue(), "pods/default/nominated")
            .await
            .unwrap();
        assert_eq!(nominated_node_of(&storage).await, None);
    }

    #[tokio::test]
    async fn test_scheduler_emits_event_for_unschedulable_pod() {
        let storage = Arc::new(MemoryStorage::new());
        let scheduler =
            Scheduler::new_with_name(storage.clone(), 1, "default-scheduler".to_string());

        // Create a node with a label
        let node1 = make_node("node-1");
        storage
            .create("/registry/nodes/node-1", &node1)
            .await
            .unwrap();

        // Create a pod with a nodeSelector that doesn't match any node
        let mut pod = make_pending_pod("unsched-pod", "default");
        if let Some(ref mut spec) = pod.spec {
            spec.node_selector = Some({
                let mut m = HashMap::new();
                m.insert("disktype".to_string(), "ssd".to_string());
                m
            });
        }
        storage
            .create("/registry/pods/default/unsched-pod", &pod)
            .await
            .unwrap();

        // Run scheduling
        scheduler.schedule_pending_pods().await.unwrap();

        // Pod should NOT have a node name
        let unsched_pod: Pod = storage
            .get("/registry/pods/default/unsched-pod")
            .await
            .unwrap();
        assert!(
            unsched_pod
                .spec
                .as_ref()
                .and_then(|s| s.node_name.as_ref())
                .is_none(),
            "Unschedulable pod should not be assigned to a node"
        );

        // Pod should have PodScheduled=False condition
        let conditions = unsched_pod
            .status
            .as_ref()
            .and_then(|s| s.conditions.as_ref());
        assert!(conditions.is_some(), "Pod should have conditions");
        let has_unschedulable = conditions.unwrap().iter().any(|c| {
            c.condition_type == "PodScheduled"
                && c.status == "False"
                && c.reason.as_deref() == Some("Unschedulable")
        });
        assert!(
            has_unschedulable,
            "Pod should have PodScheduled=False with Unschedulable reason"
        );

        // Should have a FailedScheduling event
        // The recorder writes in the background.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let events: Vec<serde_json::Value> = storage
            .list("/registry/events/default/")
            .await
            .unwrap_or_default();
        let has_failed_event = events.iter().any(|e| {
            e.get("reason")
                .and_then(|r| r.as_str())
                .map(|r| r == "FailedScheduling")
                .unwrap_or(false)
        });
        assert!(
            has_failed_event,
            "Should have a FailedScheduling event for unschedulable pod"
        );
    }

    #[tokio::test]
    async fn test_scheduler_emits_scheduled_event_via_recorder() {
        use kubernetes_rs_common::resources::{Event, EventType};

        let storage = Arc::new(MemoryStorage::new());
        let scheduler =
            Scheduler::new_with_name(storage.clone(), 1, "default-scheduler".to_string());

        let node1 = make_node("node-1");
        storage
            .create("/registry/nodes/node-1", &node1)
            .await
            .unwrap();

        let mut pod = make_pending_pod("sched-pod", "default");
        pod.metadata.uid = "sched-pod-uid-1234".to_string();
        storage
            .create("/registry/pods/default/sched-pod", &pod)
            .await
            .unwrap();

        scheduler.schedule_pending_pods().await.unwrap();

        // Pod must be bound.
        let bound: Pod = storage
            .get("/registry/pods/default/sched-pod")
            .await
            .unwrap();
        assert_eq!(
            bound.spec.as_ref().and_then(|s| s.node_name.as_deref()),
            Some("node-1"),
            "pod should be bound to node-1"
        );

        // `GenerateEventName`: `<regarding name>.<unix nanos>`.
        // The recorder writes in the background.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let ev: Event = storage
            .list::<Event>("/registry/events/default/")
            .await
            .expect("list events")
            .into_iter()
            .find(|e| e.reason == "Scheduled")
            .expect("Scheduled event must be stored");
        assert!(ev.metadata.name.starts_with("sched-pod."));
        assert_eq!(ev.action.as_deref(), Some("Binding"));
        assert_eq!(ev.reporting_component.as_deref(), Some("default-scheduler"));
        assert!(ev
            .reporting_instance
            .as_deref()
            .is_some_and(|i| i.starts_with("default-scheduler-")));

        assert_eq!(ev.reason, "Scheduled");
        assert!(matches!(ev.event_type, EventType::Normal));
        assert_eq!(ev.source.component, "");
        assert_eq!(
            ev.message,
            "Successfully assigned default/sched-pod to node-1"
        );
    }

    /// #3346: with several profiles the scheduler schedules every pod whose
    /// `spec.schedulerName` names a profile (`responsibleForPod`,
    /// eventhandlers.go:474-476), reports each Scheduled event under that
    /// profile's name (`NewRecorderFactory`, profile.go:85-90), and leaves pods
    /// of unknown scheduler names alone.
    #[tokio::test]
    async fn test_multi_profile_routes_pods_by_scheduler_name() {
        use kubernetes_rs_common::resources::Event;
        let storage = Arc::new(MemoryStorage::new());
        let profiles = kubernetes_rs_scheduler::profile::Map::new_map(vec![
            kubernetes_rs_scheduler::profile::Profile::named("default-scheduler"),
            kubernetes_rs_scheduler::profile::Profile::named("my-sched"),
        ])
        .unwrap();
        let scheduler = Scheduler::new_with_profiles(storage.clone(), 1, profiles);
        storage
            .create("/registry/nodes/node-1", &make_node("node-1"))
            .await
            .unwrap();
        for (name, sn) in [
            ("p-default", "default-scheduler"),
            ("p-mine", "my-sched"),
            ("p-other", "other-sched"),
        ] {
            let mut pod = make_pending_pod(name, "default");
            pod.metadata.uid = format!("{name}-uid");
            pod.spec.as_mut().unwrap().scheduler_name = Some(sn.to_string());
            storage
                .create(&format!("/registry/pods/default/{name}"), &pod)
                .await
                .unwrap();
        }
        scheduler.schedule_pending_pods().await.unwrap();
        let node_of = |name: &'static str| {
            let storage = storage.clone();
            async move {
                storage
                    .get::<Pod>(&format!("/registry/pods/default/{name}"))
                    .await
                    .unwrap()
                    .spec
                    .and_then(|s| s.node_name)
            }
        };
        assert_eq!(node_of("p-default").await.as_deref(), Some("node-1"));
        assert_eq!(node_of("p-mine").await.as_deref(), Some("node-1"));
        assert_eq!(node_of("p-other").await, None);
        // The recorder writes in the background.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let events = storage
            .list::<Event>("/registry/events/default/")
            .await
            .unwrap();
        for (name, comp) in [("p-default", "default-scheduler"), ("p-mine", "my-sched")] {
            let ev = events
                .iter()
                .find(|e| {
                    e.reason == "Scheduled" && e.involved_object.name.as_deref() == Some(name)
                })
                .unwrap_or_else(|| panic!("no Scheduled event for {name}"));
            assert_eq!(ev.reporting_component.as_deref(), Some(comp), "{name}");
        }
    }

    /// #3346: the `VolumeBinding` bind timeout is read from the pod's own
    /// profile (each profile has its own framework + plugin args).
    #[tokio::test]
    async fn test_profile_for_pod_resolves_per_profile_args() {
        let mut slow = kubernetes_rs_scheduler::profile::Profile::named("slow");
        slow.volume_bind_timeout = Duration::from_secs(7);
        let profiles = kubernetes_rs_scheduler::profile::Map::new_map(vec![
            kubernetes_rs_scheduler::profile::Profile::named("default-scheduler"),
            slow,
        ])
        .unwrap();
        let scheduler = Scheduler::new_with_profiles(Arc::new(MemoryStorage::new()), 1, profiles);
        let mut pod = make_pending_pod("x", "default");
        pod.spec.as_mut().unwrap().scheduler_name = Some("slow".to_string());
        assert_eq!(
            scheduler.profile_for(&pod).unwrap().volume_bind_timeout,
            Duration::from_secs(7)
        );
        pod.spec.as_mut().unwrap().scheduler_name = Some("nope".to_string());
        assert_eq!(
            scheduler.profile_for(&pod).unwrap_err(),
            "profile not found for scheduler name \"nope\""
        );
    }

    // schedule_one_test.go TestNumFeasibleNodesToFind.
    #[test]
    fn test_num_feasible_nodes_to_find() {
        // (global, profile, numAllNodes) -> want
        for (global, profile, all, want) in [
            (0, None, 10, 10),
            (0, Some(40), 10, 10),
            (0, None, 1000, 420),
            (0, Some(40), 1000, 400),
            (100, Some(40), 1000, 400),
            (40, None, 1000, 400),
            (0, None, 6000, 300),
            (0, Some(40), 6000, 2400),
        ] {
            assert_eq!(
                num_feasible_nodes_to_find(profile, global, all),
                want,
                "global={global} profile={profile:?} nodes={all}"
            );
        }
    }

    /// schedule_one_test.go TestFairEvaluationForNodes: with 500 nodes and
    /// `percentageOfNodesToScore: 30` every cycle finds 150 feasible nodes and
    /// `nextStartNodeIndex` advances by exactly that, wrapping around.
    #[tokio::test]
    async fn test_fair_evaluation_for_nodes() {
        let num_all_nodes = 500usize;
        let mut profiles = kubernetes_rs_scheduler::profile::Map::new_map(vec![
            kubernetes_rs_scheduler::profile::Profile::named(DEFAULT_SCHEDULER_NAME),
        ])
        .unwrap();
        profiles.percentage_of_nodes_to_score = 30;
        let scheduler = Scheduler::new_with_profiles(Arc::new(MemoryStorage::new()), 1, profiles);
        let nodes: Vec<Node> = (0..num_all_nodes)
            .map(|i| make_node(&format!("n-{i:03}")))
            .collect();
        let pod = make_pending_pod("p", "default");
        let nodes_to_find = num_feasible_nodes_to_find(None, 30, num_all_nodes as i32) as usize;
        assert_eq!(nodes_to_find, 150);
        for i in 0..2 * (num_all_nodes / nodes_to_find + 1) {
            let mut diag = Diagnosis::default();
            let picked = scheduler
                .select_node_inner(&pod, &nodes, &[], &HashMap::new(), &mut diag)
                .await;
            assert!(picked.is_some());
            assert_eq!(
                scheduler.next_start_node_index.load(Ordering::Relaxed),
                (i + 1) * nodes_to_find % num_all_nodes,
                "cycle {i}"
            );
        }
    }

    /// schedule_one_test.go TestPreferNominatedNodeFilterCallCounts, observed
    /// through `nextStartNodeIndex`: a nominated node that passes every filter
    /// is chosen without the node search (schedule_one.go:518-530), so the
    /// search cursor does not advance; one that fails falls through to the
    /// full search, which does advance it.
    #[tokio::test]
    async fn test_prefer_nominated_node() {
        // 300 nodes so the search stops early (141 feasible) and the cursor
        // visibly moves.
        let nodes: Vec<Node> = (0..300).map(|i| make_node(&format!("node{i}"))).collect();
        for (nominated, unschedulable, want_node, want_cursor_advanced) in [
            (Some("node250"), None, Some("node250"), false),
            (None, None, None, true),
            // nominated node cannot pass the filters: full search.
            (Some("node1"), Some("node1"), None, true),
            // nominated node is not in the snapshot: logged, full search.
            (Some("gone"), None, None, true),
        ] {
            let mut nodes = nodes.clone();
            if let Some(u) = unschedulable {
                for n in nodes.iter_mut().filter(|n| n.metadata.name == u) {
                    n.spec = Some(
                        serde_json::from_value(serde_json::json!({"unschedulable": true})).unwrap(),
                    );
                }
            }
            let scheduler = Scheduler::new_with_name(
                Arc::new(MemoryStorage::new()),
                1,
                DEFAULT_SCHEDULER_NAME.to_string(),
            );
            let mut pod = make_pending_pod("p", "default");
            if let Some(n) = nominated {
                pod.status
                    .get_or_insert_with(Default::default)
                    .nominated_node_name = Some(n.to_string());
            }
            let mut diag = Diagnosis::default();
            let picked = scheduler
                .select_node_inner(&pod, &nodes, &[], &HashMap::new(), &mut diag)
                .await
                .expect("a node fits");
            if let Some(w) = want_node {
                assert_eq!(picked.0.metadata.name, w, "nominated={nominated:?}");
            }
            if nominated == Some("node1") {
                assert_ne!(picked.0.metadata.name, "node1");
            }
            let cursor = scheduler.next_start_node_index.load(Ordering::Relaxed);
            assert_eq!(
                cursor != 0,
                want_cursor_advanced,
                "nominated={nominated:?} cursor={cursor}"
            );
        }
    }

    fn pod_pinned_to(names: &[&str]) -> Pod {
        let mut pod = make_pending_pod("p", "default");
        pod.spec.as_mut().unwrap().affinity = Some(
            serde_json::from_value(serde_json::json!({"nodeAffinity": {
                "requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": [
                    {"matchFields": [{"key": "metadata.name", "operator": "In", "values": names}]}
                ]}
            }}))
            .unwrap(),
        );
        pod
    }

    /// `findNodesThatFitPod` (schedule_one.go:549-562): the NodeAffinity
    /// PreFilterResult restricts the search to the named node, and the
    /// restricting plugin is an unschedulable plugin of the cycle.
    #[tokio::test]
    async fn pre_filter_result_restricts_the_search() {
        let nodes: Vec<Node> = (0..5).map(|i| make_node(&format!("node{i}"))).collect();
        let scheduler = Scheduler::new_with_name(
            Arc::new(MemoryStorage::new()),
            1,
            DEFAULT_SCHEDULER_NAME.to_string(),
        );
        let mut diag = Diagnosis::default();
        let picked = scheduler
            .select_node_inner(
                &pod_pinned_to(&["node3"]),
                &nodes,
                &[],
                &HashMap::new(),
                &mut diag,
            )
            .await
            .expect("node3 fits");
        assert_eq!(picked.0.metadata.name, "node3");
        assert!(diag.unschedulable_plugins.contains("NodeAffinity"));
    }

    /// A PreFilterResult naming no node of the snapshot leaves every node
    /// absent: "node(s) didn't satisfy plugin(s) [NodeAffinity]".
    #[tokio::test]
    async fn pre_filter_result_with_no_existing_node_is_unschedulable() {
        let nodes: Vec<Node> = (0..3).map(|i| make_node(&format!("node{i}"))).collect();
        let scheduler = Scheduler::new_with_name(
            Arc::new(MemoryStorage::new()),
            1,
            DEFAULT_SCHEDULER_NAME.to_string(),
        );
        let mut diag = Diagnosis::default();
        let picked = scheduler
            .select_node_inner(
                &pod_pinned_to(&["gone"]),
                &nodes,
                &[],
                &HashMap::new(),
                &mut diag,
            )
            .await;
        assert!(picked.is_none());
        assert_eq!(
            kubernetes_rs_scheduler::diagnosis::fit_error_message(nodes.len(), &diag),
            "0/3 nodes are available: 3 node(s) didn't satisfy plugin(s) [NodeAffinity]."
        );
        assert!(diag.unschedulable_plugins.contains("NodeAffinity"));
    }

    /// Conflicting `metadata.name` requirements are rejected by PreFilter
    /// itself, with the plugin recorded and no per-node reasons.
    #[tokio::test]
    async fn conflicting_pre_filter_rejects_the_pod() {
        let nodes: Vec<Node> = (0..3).map(|i| make_node(&format!("node{i}"))).collect();
        let scheduler = Scheduler::new_with_name(
            Arc::new(MemoryStorage::new()),
            1,
            DEFAULT_SCHEDULER_NAME.to_string(),
        );
        let mut pod = pod_pinned_to(&["node1"]);
        pod.spec
            .as_mut()
            .unwrap()
            .affinity
            .as_mut()
            .unwrap()
            .node_affinity
            .as_mut()
            .unwrap()
            .required_during_scheduling_ignored_during_execution
            .as_mut()
            .unwrap()
            .node_selector_terms[0]
            .match_fields
            .as_mut()
            .unwrap()
            .push(
                serde_json::from_value(serde_json::json!(
                    {"key": "metadata.name", "operator": "In", "values": ["node2"]}
                ))
                .unwrap(),
            );
        let mut diag = Diagnosis::default();
        assert!(scheduler
            .select_node_inner(&pod, &nodes, &[], &HashMap::new(), &mut diag)
            .await
            .is_none());
        assert_eq!(diag.pre_filter_msg, "pod affinity terms conflict");
        assert!(diag.unschedulable_plugins.contains("NodeAffinity"));
        assert!(diag.node_reasons.is_empty());
    }

    fn running_pod(name: &str, node: &str, cpu: &str, priority: i32) -> Pod {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": name, "namespace": "default", "uid": format!("{name}-uid")},
            "spec": {
                "nodeName": node,
                "priority": priority,
                "containers": [{
                    "name": "c", "image": "busybox",
                    "resources": {"requests": {"cpu": cpu}}
                }]
            },
            "status": {"phase": "Running"}
        }))
        .unwrap()
    }

    /// `findNodesThatPassFilters` records each rejected node's status in
    /// `Diagnosis.NodeToStatus` (schedule_one.go:660-690), and `findCandidates`
    /// only dry-runs the Unschedulable ones (preemption.go:343-356): a node
    /// that is full can gain room, a cordoned one cannot.
    #[tokio::test]
    async fn test_cycle_records_node_codes_for_preemption() {
        let node = |name: &str, unschedulable: bool| -> Node {
            serde_json::from_value(serde_json::json!({
                "metadata": {"name": name},
                "spec": {"unschedulable": unschedulable},
                "status": {"allocatable": {"cpu": "2", "memory": "10Gi", "pods": "10"}}
            }))
            .unwrap()
        };
        let nodes = vec![node("full", false), node("cordoned", true)];
        let all_pods = vec![running_pod("a", "full", "2", 0)];
        let mut preemptor = make_pending_pod("hi", "default");
        preemptor.spec.as_mut().unwrap().priority = Some(1000);
        preemptor.spec.as_mut().unwrap().containers[0].resources =
            Some(kubernetes_rs_common::types::ResourceRequirements {
                requests: Some(HashMap::from([("cpu".to_string(), "1".to_string())])),
                limits: None,
                claims: None,
            });
        let scheduler = Scheduler::new_with_name(
            Arc::new(MemoryStorage::new()),
            1,
            "default-scheduler".to_string(),
        );
        let mut diag = kubernetes_rs_scheduler::diagnosis::Diagnosis::default();
        let picked = scheduler
            .select_node_inner(&preemptor, &nodes, &all_pods, &HashMap::new(), &mut diag)
            .await;
        assert!(picked.is_none());
        use kubernetes_rs_scheduler::fwk::Code;
        assert_eq!(diag.node_code("full"), Code::Unschedulable);
        assert_eq!(
            diag.node_code("cordoned"),
            Code::UnschedulableAndUnresolvable
        );
        // A node the cycle never saw is absent: UnschedulableAndUnresolvable.
        assert_eq!(diag.node_code("other"), Code::UnschedulableAndUnresolvable);

        let preempted = scheduler
            .try_preempt(&preemptor, &nodes, &all_pods, &HashMap::new(), &[], &diag)
            .await
            .map(|(node, victims)| (node, victims.len()));
        assert_eq!(preempted, Some(("full".to_string(), 1)));
        // With every node unresolvable, preemption is not attempted.
        let none = kubernetes_rs_scheduler::diagnosis::Diagnosis::default();
        assert!(scheduler
            .try_preempt(&preemptor, &nodes, &all_pods, &HashMap::new(), &[], &none)
            .await
            .is_none());
    }

    /// `PodEligibleToPreemptOthers` (default_preemption.go:326-329) gets the
    /// nominated node's status from the failed cycle: a pod whose nominated node
    /// is now unresolvable does not wait for that node's terminating victim.
    #[tokio::test]
    async fn test_try_preempt_ignores_victims_on_an_unresolvable_nominated_node() {
        use kubernetes_rs_scheduler::fwk::Code;
        let node = |name: &str| -> Node {
            serde_json::from_value(serde_json::json!({
                "metadata": {"name": name},
                "status": {"allocatable": {"cpu": "2", "memory": "10Gi", "pods": "10"}}
            }))
            .unwrap()
        };
        let nodes = vec![node("full"), node("gone")];
        let mut dying = running_pod("dying", "gone", "2", 0);
        dying.metadata.deletion_timestamp = Some(chrono::Utc::now());
        dying.status.as_mut().unwrap().conditions =
            Some(vec![serde_json::from_value(serde_json::json!({
                "type": "DisruptionTarget", "status": "True", "reason": "PreemptionByScheduler"
            }))
            .unwrap()]);
        let all_pods = vec![running_pod("a", "full", "2", 0), dying];
        let mut preemptor = make_pending_pod("hi", "default");
        {
            let spec = preemptor.spec.as_mut().unwrap();
            spec.priority = Some(1000);
            spec.containers[0].resources =
                Some(kubernetes_rs_common::types::ResourceRequirements {
                    requests: Some(HashMap::from([("cpu".to_string(), "1".to_string())])),
                    limits: None,
                    claims: None,
                });
        }
        preemptor.status = Some(kubernetes_rs_common::resources::PodStatus {
            nominated_node_name: Some("gone".to_string()),
            ..Default::default()
        });
        let scheduler = Scheduler::new_with_name(
            Arc::new(MemoryStorage::new()),
            1,
            "default-scheduler".to_string(),
        );
        let run = |gone: Code| {
            let mut diag = kubernetes_rs_scheduler::diagnosis::Diagnosis::default();
            diag.set_node_code("full", Code::Unschedulable);
            diag.set_node_code("gone", gone);
            let (scheduler, preemptor, nodes, all_pods) =
                (&scheduler, &preemptor, &nodes, &all_pods);
            async move {
                scheduler
                    .try_preempt(preemptor, nodes, all_pods, &HashMap::new(), &[], &diag)
                    .await
                    .map(|(node, victims)| (node, victims.len()))
            }
        };
        // Still Unschedulable: wait for the room already being made.
        assert_eq!(run(Code::Unschedulable).await, None);
        // Unresolvable: preempt again, on the node that can still gain room.
        assert_eq!(
            run(Code::UnschedulableAndUnresolvable).await,
            Some(("full".to_string(), 1))
        );
    }

    /// default_preemption_test.go TestCalculateNumCandidates /
    /// TestDryRunPreemption shape: with `minCandidateNodesPercentage: 0` and
    /// `minCandidateNodesAbsolute: 1` the dry run stops at the first candidate
    /// found from the offset (here n1, two victims); the default args
    /// (10% / 100) examine every node and pick the node with the fewest victims.
    #[tokio::test]
    async fn test_preemption_stops_after_min_candidate_nodes() {
        assert_eq!(calculate_num_candidates(5, 10, 100), 5);
        assert_eq!(calculate_num_candidates(1000, 10, 100), 100);
        assert_eq!(calculate_num_candidates(1000, 50, 100), 500);
        assert_eq!(calculate_num_candidates(1000, 0, 1), 1);

        let nodes = vec![make_node("n1"), make_node("n2"), make_node("n3")];
        let all_pods = vec![
            running_pod("a", "n1", "2", 0),
            running_pod("b", "n1", "2", 0),
            running_pod("c", "n2", "4", 0),
            running_pod("d", "n3", "4", 0),
        ];
        let mut preemptor = make_pending_pod("hi", "default");
        {
            let spec = preemptor.spec.as_mut().unwrap();
            spec.priority = Some(1000);
            spec.containers[0].resources =
                Some(kubernetes_rs_common::types::ResourceRequirements {
                    requests: Some(HashMap::from([("cpu".to_string(), "4".to_string())])),
                    limits: None,
                    claims: None,
                });
        }
        let run = |doc: &'static str| {
            let nodes = nodes.clone();
            let all_pods = all_pods.clone();
            let preemptor = preemptor.clone();
            async move {
                let profiles =
                    kubernetes_rs_scheduler::scheduler_config::profiles_from_config(doc, false)
                        .unwrap();
                let scheduler =
                    Scheduler::new_with_profiles(Arc::new(MemoryStorage::new()), 1, profiles);
                scheduler
                    .preemption_offset_override
                    .store(0, Ordering::Relaxed);
                scheduler
                    .try_preempt(
                        &preemptor,
                        &nodes,
                        &all_pods,
                        &HashMap::new(),
                        &[],
                        &kubernetes_rs_scheduler::diagnosis::Diagnosis {
                            // As after a PreFilter rejection: every node is Unschedulable.
                            absent_nodes_code: Some(
                                kubernetes_rs_scheduler::fwk::Code::Unschedulable,
                            ),
                            ..Default::default()
                        },
                    )
                    .await
                    .map(|(node, victims)| (node, victims.len()))
            }
        };
        assert_eq!(run("").await, Some(("n2".to_string(), 1)));
        let one_candidate = "profiles:\n- schedulerName: default-scheduler\n  pluginConfig:\n  - name: DefaultPreemption\n    args:\n      minCandidateNodesPercentage: 0\n      minCandidateNodesAbsolute: 1\n";
        assert_eq!(run(one_candidate).await, Some(("n1".to_string(), 2)));
    }

    #[tokio::test]
    async fn test_scheduler_does_not_reschedule_already_scheduled_pod() {
        let storage = Arc::new(MemoryStorage::new());
        let scheduler =
            Scheduler::new_with_name(storage.clone(), 1, "default-scheduler".to_string());

        let node1 = make_node("node-1");
        storage
            .create("/registry/nodes/node-1", &node1)
            .await
            .unwrap();

        // Create a pod that is already scheduled
        let mut pod = make_pending_pod("scheduled-pod", "default");
        if let Some(ref mut spec) = pod.spec {
            spec.node_name = Some("node-1".to_string());
        }
        storage
            .create("/registry/pods/default/scheduled-pod", &pod)
            .await
            .unwrap();

        // Run scheduling — should not touch already-scheduled pod
        scheduler.schedule_pending_pods().await.unwrap();

        let result_pod: Pod = storage
            .get("/registry/pods/default/scheduled-pod")
            .await
            .unwrap();
        assert_eq!(
            result_pod
                .spec
                .as_ref()
                .and_then(|s| s.node_name.as_deref()),
            Some("node-1"),
            "Already-scheduled pod should remain on its node"
        );
    }

    /// Preemption should set deletionTimestamp and DisruptionTarget condition
    /// on evicted pods, but NOT delete them from storage. The kubelet handles
    /// actual cleanup. The conformance test needs to observe the condition.
    #[tokio::test]
    async fn test_preemption_sets_disruption_target_condition() {
        let storage = Arc::new(MemoryStorage::new());
        let scheduler =
            Scheduler::new_with_name(storage.clone(), 2, "default-scheduler".to_string());

        // Create a node
        let node = make_node("node-1");
        storage
            .create("/registry/nodes/node-1", &node)
            .await
            .unwrap();

        // Create a low-priority pod already scheduled on node-1
        let mut low_pod = make_pending_pod("low-pod", "default");
        low_pod.spec.as_mut().unwrap().node_name = Some("node-1".to_string());
        low_pod.metadata.generation = Some(3);
        low_pod.spec.as_mut().unwrap().priority = Some(0);
        low_pod.status = Some(PodStatus {
            phase: Some(Phase::Running),
            message: None,
            reason: None,
            host_ip: None,
            pod_ip: None,
            conditions: None,
            container_statuses: None,
            init_container_statuses: None,
            ephemeral_container_statuses: None,
            start_time: None,
            qos_class: None,
            nominated_node_name: None,
            host_i_ps: None,
            pod_i_ps: None,
            resize: None,
            resource_claim_statuses: None,
            observed_generation: None,
            ..Default::default()
        });
        storage
            .create("/registry/pods/default/low-pod", &low_pod)
            .await
            .unwrap();

        // Evict the pod (private method, accessible from within the module)
        let mut preemptor = make_pending_pod("high-pod", "default");
        preemptor.spec.as_mut().unwrap().scheduler_name = Some("my-sched".to_string());
        scheduler.evict_pod(&preemptor, &low_pod).await.unwrap();

        // The pod should still exist in storage with:
        // 1. deletionTimestamp set
        // 2. DisruptionTarget condition
        // 3. Phase = Failed
        let evicted: Pod = storage
            .get("/registry/pods/default/low-pod")
            .await
            .expect("Evicted pod should still exist in storage (not hard-deleted)");

        assert!(
            evicted.metadata.deletion_timestamp.is_some(),
            "Evicted pod should have deletionTimestamp set"
        );

        let status = evicted.status.as_ref().expect("Should have status");
        assert_eq!(
            status.phase,
            Some(Phase::Failed),
            "Evicted pod phase should be Failed"
        );
        assert_eq!(
            status.reason.as_deref(),
            Some("Preempted"),
            "Evicted pod reason should be Preempted"
        );

        let conditions = status.conditions.as_ref().expect("Should have conditions");
        let disruption = conditions
            .iter()
            .find(|c| c.condition_type == "DisruptionTarget");
        assert!(
            disruption.is_some(),
            "Evicted pod must have DisruptionTarget condition"
        );
        // `CalculatePodConditionObservedGeneration` of the victim
        // (preemption.go:188).
        assert_eq!(disruption.unwrap().observed_generation, Some(3));
        let dt = disruption.unwrap();
        assert_eq!(dt.status, "True");
        // preemption.go:191: the PREEMPTOR's scheduler name, not a global one.
        assert_eq!(
            dt.message.as_deref(),
            Some("my-sched: preempting to accommodate a higher priority pod")
        );
        assert_eq!(dt.reason.as_deref(), Some("PreemptionByScheduler"));
    }

    /// preemption.go:216: `Eventf(victim, preemptor, ..)` - the preemptor is
    /// the event's `related` object.
    #[tokio::test]
    async fn test_preempted_event_names_the_preemptor_as_related() {
        use kubernetes_rs_common::resources::Event;
        let storage = Arc::new(MemoryStorage::new());
        let scheduler =
            Scheduler::new_with_name(storage.clone(), 2, "default-scheduler".to_string());
        let victim = make_pending_pod("low-pod", "default");
        storage
            .create("/registry/pods/default/low-pod", &victim)
            .await
            .unwrap();
        let preemptor = make_pending_pod("high-pod", "default");

        scheduler
            .preempt_pod(&preemptor, "node-1", &victim)
            .await
            .unwrap();

        // The recorder writes in the background.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let events: Vec<Event> = storage.list("/registry/events/default/").await.unwrap();
        let event = events
            .iter()
            .find(|e| e.reason == "Preempted")
            .expect("a Preempted event");
        let related = event.related.as_ref().expect("related object");
        assert_eq!(related.kind.as_deref(), Some("Pod"));
        assert_eq!(related.api_version.as_deref(), Some("v1"));
        assert_eq!(related.namespace.as_deref(), Some("default"));
        assert_eq!(related.name.as_deref(), Some("high-pod"));
        assert_eq!(
            related.uid.as_deref(),
            Some(preemptor.metadata.uid.as_str())
        );
        assert_eq!(event.involved_object.name.as_deref(), Some("low-pod"));
    }

    async fn stored_pod(
        storage: &MemoryStorage,
        name: &str,
        node: &str,
        priority: i32,
        nominated: Option<&str>,
    ) -> Pod {
        let mut p = make_pending_pod(name, "default");
        p.metadata.uid = format!("{name}-uid");
        let spec = p.spec.as_mut().unwrap();
        spec.node_name = (!node.is_empty()).then(|| node.to_string());
        spec.priority = Some(priority);
        p.status = Some(PodStatus {
            nominated_node_name: nominated.map(str::to_string),
            ..Default::default()
        });
        storage
            .create(&format!("/registry/pods/default/{name}"), &p)
            .await
            .unwrap();
        p
    }

    /// `prepareCandidate` (preemption.go:464-500): every victim is evicted, in
    /// parallel batches of at most 16 (more victims than workers here), except
    /// one whose deletion already started, which gets no API call.
    #[tokio::test]
    async fn test_prepare_candidate_evicts_every_victim_but_terminating_ones() {
        let storage = Arc::new(MemoryStorage::new());
        let scheduler =
            Scheduler::new_with_name(storage.clone(), 1, "default-scheduler".to_string());
        let mut victims = Vec::new();
        for i in 0..40 {
            victims.push(stored_pod(&storage, &format!("v{i}"), "node-1", 1, None).await);
        }
        let mut dying = stored_pod(&storage, "dying", "node-1", 1, None).await;
        // Whole seconds: that is what survives serialization.
        let stamp =
            chrono::DateTime::from_timestamp(chrono::Utc::now().timestamp() - 60, 0).unwrap();
        dying.metadata.deletion_timestamp = Some(stamp);
        victims.push(dying.clone());
        storage
            .update("/registry/pods/default/dying", &dying)
            .await
            .unwrap();

        let preemptor = make_pending_pod("high-pod", "default");
        scheduler
            .prepare_candidate(None, &preemptor, "node-1", &victims)
            .await
            .unwrap();

        for i in 0..40 {
            let v: Pod = storage
                .get(&format!("/registry/pods/default/v{i}"))
                .await
                .unwrap();
            assert!(v.metadata.deletion_timestamp.is_some(), "v{i} evicted");
            assert!(
                v.status
                    .as_ref()
                    .and_then(|s| s.conditions.as_ref())
                    .is_some_and(|c| c.iter().any(|c| c.condition_type == "DisruptionTarget")),
                "v{i} carries DisruptionTarget"
            );
        }
        let untouched: Pod = storage.get("/registry/pods/default/dying").await.unwrap();
        assert_eq!(untouched.metadata.deletion_timestamp, Some(stamp));
        assert!(
            untouched
                .status
                .as_ref()
                .and_then(|s| s.conditions.as_ref())
                .is_none(),
            "a victim already terminating gets no second eviction"
        );
    }

    /// `PreemptionVictims.Observe(len(c.Victims().Pods))` (preemption.go:487)
    /// counts every victim, terminating ones included.
    #[tokio::test]
    async fn test_prepare_candidate_scheduler_metrics_preemption_victims() {
        let storage = Arc::new(MemoryStorage::new());
        let scheduler =
            Scheduler::new_with_name(storage.clone(), 1, "default-scheduler".to_string());
        let mut victims = Vec::new();
        for i in 0..3 {
            victims.push(stored_pod(&storage, &format!("m{i}"), "node-1", 1, None).await);
        }
        let h = &kubernetes_rs_scheduler::metrics::metrics().preemption_victims;
        let (c0, s0) = (h.get_sample_count(), h.get_sample_sum());
        scheduler
            .prepare_candidate(
                None,
                &make_pending_pod("high-pod", "default"),
                "node-1",
                &victims,
            )
            .await
            .unwrap();
        // Unlabelled histogram shared with concurrent tests: at least ours.
        assert!(h.get_sample_count() > c0);
        assert!(h.get_sample_sum() >= s0 + 3.0);
    }

    /// `prepareCandidate` clears the nomination of the lower-priority pods
    /// nominated to the node (`getLowerPriorityNominatedPods`, :746-761), in
    /// the queue's nominator and on the pod; others keep theirs.
    #[tokio::test]
    async fn test_prepare_candidate_clears_lower_priority_nominations() {
        let storage = Arc::new(MemoryStorage::new());
        let scheduler =
            Scheduler::new_with_name(storage.clone(), 1, "default-scheduler".to_string());
        let queue = test_queue();
        let victim = stored_pod(&storage, "victim", "node-1", 1, None).await;
        let low = stored_pod(&storage, "low", "", 5, Some("node-1")).await;
        let high = stored_pod(&storage, "high", "", 5000, Some("node-1")).await;
        let other_node = stored_pod(&storage, "other", "", 5, Some("node-2")).await;
        // The queue holds the real pods, as in the scheduler: the nominator
        // only keeps a reference, so priority and status come from the queue.
        for p in [&low, &high, &other_node] {
            queue.add(p.clone());
        }

        let mut preemptor = make_pending_pod("preemptor", "default");
        preemptor.spec.as_mut().unwrap().priority = Some(1000);
        scheduler
            .prepare_candidate(Some(&queue), &preemptor, "node-1", &[victim])
            .await
            .unwrap();

        let nominated = |name: &str| {
            let storage = storage.clone();
            let name = name.to_string();
            async move {
                let p: Pod = storage
                    .get(&format!("/registry/pods/default/{name}"))
                    .await
                    .unwrap();
                p.status.and_then(|s| s.nominated_node_name)
            }
        };
        assert_eq!(nominated("low").await, None);
        assert_eq!(nominated("high").await.as_deref(), Some("node-1"));
        assert_eq!(nominated("other").await.as_deref(), Some("node-2"));
        let noms = queue.nominated_nodes();
        assert_ne!(noms.get("low-uid").map(String::as_str), Some("node-1"));
        assert_eq!(noms.get("high-uid").map(String::as_str), Some("node-1"));
    }

    /// #2477: evicting a victim deletes that namespace's pod only. Upstream
    /// `util.DeletePod` deletes `Pods(pod.Namespace)` / `pod.Name`
    /// (pkg/scheduler/util/utils.go:137-138); a name-only scan evicted the
    /// same-named pod in every namespace.
    #[tokio::test]
    async fn test_evict_pod_leaves_same_named_pod_in_other_namespace() {
        let storage = Arc::new(MemoryStorage::new());
        let scheduler =
            Scheduler::new_with_name(storage.clone(), 2, "default-scheduler".to_string());
        for ns in ["ns-a", "ns-b"] {
            let mut p = make_pending_pod("w", ns);
            p.spec.as_mut().unwrap().node_name = Some("node-1".to_string());
            storage
                .create(&format!("/registry/pods/{ns}/w"), &p)
                .await
                .unwrap();
        }
        let victim: Pod = storage.get("/registry/pods/ns-a/w").await.unwrap();

        let preemptor = make_pending_pod("high-pod", "ns-c");
        scheduler.evict_pod(&preemptor, &victim).await.unwrap();

        let a: Pod = storage.get("/registry/pods/ns-a/w").await.unwrap();
        let b: Pod = storage.get("/registry/pods/ns-b/w").await.unwrap();
        assert!(a.metadata.deletion_timestamp.is_some(), "victim evicted");
        assert!(
            b.metadata.deletion_timestamp.is_none(),
            "same-named pod in another namespace must be untouched"
        );
    }

    /// K8s treats nodeName="" the same as nodeName=nil (unscheduled).
    /// Some Go JSON serialization produces "nodeName":"" in pod templates.
    /// The scheduler MUST consider these pods as pending and schedule them.
    /// K8s ref: pkg/scheduler/schedule_one.go — pod is unscheduled if
    /// len(pod.Spec.NodeName) == 0
    #[tokio::test]
    async fn test_empty_node_name_treated_as_unscheduled() {
        let storage = Arc::new(MemoryStorage::new());
        let scheduler =
            Scheduler::new_with_name(storage.clone(), 5, "default-scheduler".to_string());

        // Create a node
        let node = make_node("node-1");
        storage
            .create("/registry/nodes/node-1", &node)
            .await
            .unwrap();

        // Create a pod with nodeName="" (empty string, not None)
        let pod = Pod {
            type_meta: kubernetes_rs_common::types::TypeMeta {
                kind: "Pod".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: ObjectMeta::new("test-pod").with_namespace("default"),
            spec: Some(PodSpec {
                containers: vec![Container {
                    name: "test".to_string(),
                    image: "busybox".to_string(),
                    ..Default::default()
                }],
                // Key: nodeName is Some("") — empty string, not None
                node_name: Some(String::new()),
                ..Default::default()
            }),
            status: Some(PodStatus {
                phase: Some(Phase::Pending),
                ..Default::default()
            }),
        };
        storage
            .create("/registry/pods/default/test-pod", &pod)
            .await
            .unwrap();

        // Schedule
        scheduler.schedule_pending_pods().await.unwrap();

        // Pod should be scheduled to node-1
        let scheduled: Pod = storage
            .get("/registry/pods/default/test-pod")
            .await
            .unwrap();
        assert!(
            scheduled
                .spec
                .as_ref()
                .and_then(|s| s.node_name.as_deref())
                .is_some_and(|n| !n.is_empty()),
            "Pod with nodeName='' must be treated as unscheduled and get assigned a node"
        );
    }
    fn cpu_pod(name: &str, uid: &str, cpu: &str) -> Pod {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": name, "namespace": "default", "uid": uid},
            "spec": {"containers": [{"name": "main", "image": "busybox",
                "resources": {"requests": {"cpu": cpu}}}]},
            "status": {"phase": "Pending"}
        }))
        .unwrap()
    }

    fn cpu_node(name: &str, cpu: &str) -> Node {
        let mut node = make_node(name);
        let st = node.status.as_mut().unwrap();
        st.capacity
            .as_mut()
            .unwrap()
            .insert("cpu".into(), cpu.into());
        st.allocatable
            .as_mut()
            .unwrap()
            .insert("cpu".into(), cpu.into());
        node
    }

    /// `handleSchedulingFailure` copies `fitError.Diagnosis.UnschedulablePlugins`
    /// onto the queued pod (schedule_one.go:1064-1065); the cycle must therefore
    /// report which plugin rejected the pod.
    #[tokio::test]
    async fn try_schedule_pod_reports_rejecting_plugin() {
        let storage = Arc::new(MemoryStorage::new());
        storage
            .create("/registry/nodes/small", &cpu_node("small", "1"))
            .await
            .unwrap();
        storage
            .create(
                "/registry/pods/default/big",
                &cpu_pod("big", "big-uid", "2"),
            )
            .await
            .unwrap();
        let scheduler =
            Scheduler::new_with_name(Arc::clone(&storage), 60, DEFAULT_SCHEDULER_NAME.to_string());
        match scheduler
            .try_schedule_pod(&test_queue(), "pods/default/big")
            .await
            .unwrap()
        {
            ScheduleOutcome::Unschedulable(plugins, _) => assert_eq!(
                plugins,
                std::collections::HashSet::from([names::NODE_RESOURCES_FIT.to_string()])
            ),
            other => panic!("expected an unschedulable outcome, got {other:?}"),
        }
    }

    /// `findNodesThatPassFilters` (schedule_one.go:664-668) + `ScheduleOne`
    /// (:161-164): a Filter `Error` status (csi_test.go "ephemral volume not
    /// owned") aborts the cycle as a scheduling error - not a FitError - so
    /// the pod is neither reported unschedulable nor preempted for.
    #[tokio::test]
    async fn node_volume_limits_filter_error_aborts_cycle() {
        let storage = Arc::new(MemoryStorage::new());
        storage
            .create("/registry/nodes/n1", &cpu_node("n1", "4"))
            .await
            .unwrap();
        let pod: Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "abc", "namespace": "default", "uid": "12345"},
            "spec": {"containers": [{"name": "main", "image": "busybox"}],
                "volumes": [{"name": "xyz", "ephemeral": {}}]},
            "status": {"phase": "Pending"}
        }))
        .unwrap();
        let claim: kubernetes_rs_common::resources::PersistentVolumeClaim =
            serde_json::from_value(serde_json::json!({
                "apiVersion": "v1", "kind": "PersistentVolumeClaim",
                "metadata": {"name": "abc-xyz", "namespace": "default"},
                "spec": {}
            }))
            .unwrap();
        storage
            .create("/registry/pods/default/abc", &pod)
            .await
            .unwrap();
        storage
            .create("/registry/persistentvolumeclaims/default/abc-xyz", &claim)
            .await
            .unwrap();
        // Take VolumeBinding's PreFilter/Filter out so that NodeVolumeLimits
        // is the plugin that sees the un-owned claim (csi_test.go drives the
        // plugin alone).
        let mut profile = kubernetes_rs_scheduler::profile::Profile::named(DEFAULT_SCHEDULER_NAME);
        let mut plugins = profile.plugins.take().unwrap();
        plugins.pre_filter.disabled =
            vec![kubernetes_rs_scheduler::framework_runtime::Plugin::new(
                names::VOLUME_BINDING,
            )];
        plugins.filter.disabled = vec![kubernetes_rs_scheduler::framework_runtime::Plugin::new(
            names::VOLUME_BINDING,
        )];
        profile.plugins = Some(plugins);
        let profiles = kubernetes_rs_scheduler::profile::Map::new_map(vec![profile]).unwrap();
        let scheduler = Scheduler::new_with_profiles(Arc::clone(&storage), 60, profiles);
        let err = scheduler
            .try_schedule_pod(&test_queue(), "pods/default/abc")
            .await
            .expect_err("a filter Error must abort the cycle");
        let msg = err.to_string();
        assert!(
            msg.contains("running \"NodeVolumeLimits\" filter plugin")
                && msg.contains("pod is not owner"),
            "{msg}"
        );
    }

    /// End-to-end through `run()`: a pod rejected by NodeResourcesFit waits in
    /// unschedulablePods; a Node/Add whose node fits it is the only thing that
    /// moves it (the resync is far away), via `isSchedulableAfterNodeChange`
    /// → backoffQ → activeQ → bound.
    #[tokio::test]
    async fn run_requeues_unschedulable_pod_on_node_add_hint() {
        let storage = Arc::new(MemoryStorage::new());
        storage
            .create("/registry/nodes/small", &cpu_node("small", "1"))
            .await
            .unwrap();
        storage
            .create(
                "/registry/pods/default/big",
                &cpu_pod("big", "big-uid", "2"),
            )
            .await
            .unwrap();
        let scheduler = Arc::new(Scheduler::new_with_name(
            Arc::clone(&storage),
            3600, // resync must not be what requeues the pod
            DEFAULT_SCHEDULER_NAME.to_string(),
        ));
        let runner = tokio::spawn(Arc::clone(&scheduler).run());

        // The first cycle rejects the pod; nothing binds it.
        tokio::time::sleep(Duration::from_millis(500)).await;
        let p: Pod = storage.get("/registry/pods/default/big").await.unwrap();
        assert!(
            p.spec
                .as_ref()
                .and_then(|s| s.node_name.as_deref())
                .is_none(),
            "pod must stay unscheduled while no node fits"
        );

        storage
            .create("/registry/nodes/large", &cpu_node("large", "4"))
            .await
            .unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
        loop {
            let p: Pod = storage.get("/registry/pods/default/big").await.unwrap();
            if p.spec.as_ref().and_then(|s| s.node_name.as_deref()) == Some("large") {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "Node/Add should have requeued and bound the pod"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        runner.abort();
    }
    /// A `Storage` that delegates to `MemoryStorage` but fails the n-th `get`
    /// of one key with a transient error (api-server restart, 429, backend
    /// timeout) — the failure mode upstream's informer-cache read cannot have.
    struct FlakyStorage {
        inner: Arc<MemoryStorage>,
        fail_key: String,
        fail_on_nth_get: usize,
        gets: std::sync::atomic::AtomicUsize,
        /// Every `update` of this key fails.
        fail_update_key: String,
    }

    #[async_trait::async_trait]
    impl Storage for FlakyStorage {
        async fn create<T>(&self, key: &str, value: &T) -> kubernetes_rs_common::Result<T>
        where
            T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync,
        {
            self.inner.create(key, value).await
        }

        async fn get<T>(&self, key: &str) -> kubernetes_rs_common::Result<T>
        where
            T: serde::de::DeserializeOwned + Send + Sync,
        {
            if key == self.fail_key {
                let n = self.gets.fetch_add(1, Ordering::SeqCst) + 1;
                if n == self.fail_on_nth_get {
                    return Err(kubernetes_rs_common::Error::Internal(
                        "transient: connection reset".to_string(),
                    ));
                }
            }
            self.inner.get(key).await
        }

        async fn update<T>(&self, key: &str, value: &T) -> kubernetes_rs_common::Result<T>
        where
            T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync,
        {
            if key == self.fail_update_key {
                return Err(kubernetes_rs_common::Error::Internal(
                    "update refused".to_string(),
                ));
            }
            self.inner.update(key, value).await
        }

        async fn update_raw(
            &self,
            key: &str,
            value: &serde_json::Value,
        ) -> kubernetes_rs_common::Result<()> {
            self.inner.update_raw(key, value).await
        }

        async fn delete(&self, key: &str) -> kubernetes_rs_common::Result<()> {
            self.inner.delete(key).await
        }

        async fn list<T>(&self, prefix: &str) -> kubernetes_rs_common::Result<Vec<T>>
        where
            T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync,
        {
            self.inner.list(prefix).await
        }

        async fn list_at_revision<T>(
            &self,
            prefix: &str,
            revision: i64,
        ) -> kubernetes_rs_common::Result<Vec<T>>
        where
            T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync,
        {
            self.inner.list_at_revision(prefix, revision).await
        }

        async fn watch(&self, prefix: &str) -> kubernetes_rs_common::Result<WatchStream> {
            self.inner.watch(prefix).await
        }

        async fn watch_from_revision(
            &self,
            prefix: &str,
            revision: i64,
        ) -> kubernetes_rs_common::Result<WatchStream> {
            self.inner.watch_from_revision(prefix, revision).await
        }

        async fn current_revision(&self) -> kubernetes_rs_common::Result<i64> {
            self.inner.current_revision().await
        }

        async fn is_revision_compacted(&self, revision: i64) -> kubernetes_rs_common::Result<bool> {
            self.inner.is_revision_compacted(revision).await
        }
    }

    /// `errCh.SendErrorWithCancel` cancels the context of the whole
    /// preemption goroutine, so the `PreemptPod` of the last victim cannot
    /// delete it (preemption.go, `prepareCandidateAsync`).
    #[tokio::test]
    async fn prepare_candidate_async_spares_the_last_victim_after_a_failed_eviction() {
        let inner = Arc::new(MemoryStorage::new());
        let failing = stored_pod(&inner, "failing", "node-1", 1, None).await;
        let last = stored_pod(&inner, "last", "node-1", 1, None).await;
        let scheduler = Arc::new(Scheduler::new_with_name(
            Arc::new(FlakyStorage {
                inner: Arc::clone(&inner),
                fail_key: String::new(),
                fail_on_nth_get: 0,
                gets: std::sync::atomic::AtomicUsize::new(0),
                fail_update_key: "/registry/pods/default/failing".to_string(),
            }),
            3600,
            DEFAULT_SCHEDULER_NAME.to_string(),
        ));
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = Arc::clone(&calls);
        *scheduler.before_preempt_pod.lock().unwrap() = Some(Arc::new(move |_: &Pod| {
            counted.fetch_add(1, Ordering::SeqCst);
        }));
        let preemptor = make_pending_pod("preemptor", "default");

        scheduler.prepare_candidate_async(&test_queue(), &preemptor, "node-1", &[failing, last]);

        for _ in 0..200 {
            if scheduler.preemption.preempting().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(scheduler.preemption.preempting().is_empty());
        // `PreemptPod` is still called for the last victim.
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let got: Pod = inner.get("/registry/pods/default/last").await.unwrap();
        assert_eq!(got.metadata.deletion_timestamp, None);
    }

    /// `handleSchedulingFailure` re-reads the pod from the informer cache
    /// (schedule_one.go:1071-1072), which can only fail NotFound. Our re-read
    /// can fail transiently; that must NOT be taken as "pod gone" (which
    /// `Done`s the pod out of every queue for good): the pod is requeued with
    /// the in-flight copy and retried.
    #[tokio::test]
    async fn run_requeues_pod_when_failure_reread_fails_transiently() {
        let inner = Arc::new(MemoryStorage::new());
        inner
            .create("/registry/nodes/small", &cpu_node("small", "1"))
            .await
            .unwrap();
        inner
            .create(
                "/registry/pods/default/big",
                &cpu_pod("big", "big-uid", "2"),
            )
            .await
            .unwrap();
        // get #1: the scheduling cycle; get #2: handleSchedulingFailure's
        // re-read → transient error.
        let storage = Arc::new(FlakyStorage {
            inner,
            fail_key: "/registry/pods/default/big".to_string(),
            fail_on_nth_get: 2,
            gets: std::sync::atomic::AtomicUsize::new(0),
            fail_update_key: String::new(),
        });
        let scheduler = Arc::new(Scheduler::new_with_name(
            Arc::clone(&storage),
            3600, // resync must not be what rescues the pod
            DEFAULT_SCHEDULER_NAME.to_string(),
        ));
        let runner = tokio::spawn(Arc::clone(&scheduler).run());

        // error backoff is 1s; the retry must come on its own.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while storage.gets.load(Ordering::SeqCst) < 3 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "pod must be retried after the transient re-read error (gets = {})",
                storage.gets.load(Ordering::SeqCst)
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        // …and it is back in the queue's bookkeeping: a fitting node binds it.
        storage
            .create("/registry/nodes/large", &cpu_node("large", "4"))
            .await
            .unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
        loop {
            let p: Pod = storage.get("/registry/pods/default/big").await.unwrap();
            if p.spec.as_ref().and_then(|s| s.node_name.as_deref()) == Some("large") {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "pod must be bound once a node fits"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        runner.abort();
    }

    /// Upstream never calls `updatePod` for an unchanged object (informer
    /// resync is 0, `options.go:336`). Our periodic relist must not replay
    /// identical assigned pods through `updateAssignedPodInCache`: the
    /// generic `AssignedPodUpdate` that produces would requeue every pod
    /// rejected by a plugin registered for Pod/Update* on every tick.
    #[tokio::test]
    async fn resync_relist_does_not_fire_update_events_for_unchanged_pods() {
        let storage = Arc::new(MemoryStorage::new());
        storage
            .create("/registry/nodes/n", &cpu_node("n", "4"))
            .await
            .unwrap();
        let mut assigned = cpu_pod("a", "a-uid", "1");
        assigned.spec.as_mut().unwrap().node_name = Some("n".to_string());
        storage
            .create("/registry/pods/default/a", &assigned)
            .await
            .unwrap();
        let scheduler = Scheduler::new_with_name(
            Arc::clone(&storage),
            3600,
            DEFAULT_SCHEDULER_NAME.to_string(),
        );
        // A plugin registered for the general Pod/Update event (the only
        // kind the generic `AssignedPodUpdate` reaches), hint-less.
        let queue = PriorityQueue::new(
            priority_sort_less(),
            PriorityQueueOptions {
                queueing_hint_map: HashMap::from([(
                    DEFAULT_SCHEDULER_NAME.to_string(),
                    HashMap::from([(
                        ClusterEvent::new(EventResource::Pod, ActionType::UPDATE),
                        vec![kubernetes_rs_scheduler::queue::QueueingHintFunction {
                            plugin_name: "fooPlugin".to_string(),
                            queueing_hint_fn: hints::default_queueing_hint_fn(),
                        }],
                    )]),
                )]),
                ..Default::default()
            },
        );
        let mut seen = SeenObjects::default();
        scheduler.resync(&queue, &mut seen).await;

        // A pod rejected by that plugin: any Pod/Update event requeues it.
        queue.add(cpu_pod("p", "p-uid", "1"));
        let mut popped = queue.pop().await.unwrap();
        popped.unschedulable_plugins = std::collections::HashSet::from(["fooPlugin".to_string()]);
        queue
            .add_unschedulable_if_not_present(popped, queue.scheduling_cycle())
            .unwrap();
        assert_eq!(queue.unschedulable_pods().len(), 1);

        // Relist with nothing changed.
        scheduler.resync(&queue, &mut seen).await;
        assert_eq!(
            queue.unschedulable_pods().len(),
            1,
            "an unchanged assigned pod must not fire AssignedPodUpdate"
        );
        assert!(queue.pods_in_backoff_q().is_empty());
        assert!(queue.pods_in_active_q().is_empty());
    }

    // -----------------------------------------------------------------
    // The binding cycle as its own task (schedule_one.go:123-134)
    // -----------------------------------------------------------------

    fn pod_requesting_for(name: &str, cpu: &str, scheduler: &str) -> Pod {
        let mut p = pod_requesting(name, cpu);
        p.spec.as_mut().unwrap().scheduler_name = Some(scheduler.to_string());
        p
    }

    fn pod_requesting(name: &str, cpu: &str) -> Pod {
        let mut p = make_pending_pod(name, "default");
        p.spec.as_mut().unwrap().containers[0].resources =
            Some(serde_json::from_value(serde_json::json!({"requests": {"cpu": cpu}})).unwrap());
        p
    }

    fn running(scheduler: Scheduler<MemoryStorage>) -> Arc<Scheduler<MemoryStorage>> {
        let s = Arc::new(scheduler);
        s.weak_self.set(Arc::downgrade(&s)).unwrap();
        s
    }

    async fn next(queue: &Arc<PriorityQueue>, pod: Pod) -> QueuedPodInfo {
        queue.add(pod);
        queue.pop().await.unwrap()
    }

    /// While pod-1's binding task has not run, the next cycle must already
    /// count pod-1 on the node (`assume`, schedule_one.go:955), or both 3-CPU
    /// pods would be placed on a 4-CPU node.
    #[tokio::test]
    async fn assumed_pod_is_counted_by_the_next_cycle_before_it_is_bound() {
        let storage = Arc::new(MemoryStorage::new());
        storage
            .create("/registry/nodes/node-1", &make_node("node-1"))
            .await
            .unwrap();
        for n in ["pod-1", "pod-2"] {
            storage
                .create(
                    &format!("/registry/pods/default/{n}"),
                    &pod_requesting(n, "3"),
                )
                .await
                .unwrap();
        }
        let scheduler = running(Scheduler::new_with_name(
            storage.clone(),
            1,
            "default-scheduler".to_string(),
        ));
        let queue = test_queue();

        let pod1: Pod = storage.get("/registry/pods/default/pod-1").await.unwrap();
        let p1 = next(&queue, pod1).await;
        let outcome = scheduler
            .try_schedule_pod(&queue, "pods/default/pod-1")
            .await
            .unwrap();
        let ScheduleOutcome::Assumed(assumed) = outcome else {
            panic!("a running scheduler hands the binding to a task: {outcome:?}");
        };
        // Assumed, not bound: storage has no node yet.
        let stored: Pod = storage.get("/registry/pods/default/pod-1").await.unwrap();
        assert!(stored.spec.unwrap().node_name.is_none());
        assert_eq!(scheduler.cache.assumed_count(), 1);
        assert_eq!(scheduler.cache.pods_on_node("node-1").len(), 1);

        // The next cycle does not fit pod-2 next to the assumed pod-1.
        let pod2: Pod = storage.get("/registry/pods/default/pod-2").await.unwrap();
        let _p2 = next(&queue, pod2).await;
        let outcome = scheduler
            .try_schedule_pod(&queue, "pods/default/pod-2")
            .await
            .unwrap();
        assert!(
            matches!(outcome, ScheduleOutcome::Unschedulable(..)),
            "got {outcome:?}"
        );

        // The binding task binds pod-1 and frees the in-flight record
        // (`Done` after Permit, schedule_one.go:324).
        assert!(queue
            .in_flight_pods()
            .iter()
            .any(|p| p.metadata.name == "pod-1"));
        scheduler.spawn_binding_cycle(&queue, p1, *assumed);
        scheduler.bindings.wait_idle().await;
        let stored: Pod = storage.get("/registry/pods/default/pod-1").await.unwrap();
        assert_eq!(stored.spec.unwrap().node_name.as_deref(), Some("node-1"));
        assert!(queue
            .in_flight_pods()
            .iter()
            .all(|p| p.metadata.name != "pod-1"));
        // Still assumed until the watch confirms it; the node stays full.
        assert_eq!(scheduler.cache.assumed_count(), 1);
    }

    /// `bindingCycle` success metrics (schedule_one.go:127-128, 338-341): the
    /// binding task counts `scheduled` with the attempt duration, observes
    /// `pod_scheduling_attempts` and returns the `goroutines{binding}` gauge
    /// to where it was.
    #[tokio::test]
    async fn scheduler_metrics_binding_success_is_recorded() {
        // The metrics are process-wide and the tests of this binary run
        // concurrently: a profile of its own keeps the labelled series private.
        const PROFILE: &str = "metrics-binding-success";
        let m = kubernetes_rs_scheduler::metrics::metrics();
        let scheduled = || {
            m.schedule_attempts
                .with_label_values(&["scheduled", PROFILE])
                .get()
        };
        let before = scheduled();
        let attempts_before = m.pod_scheduling_attempts.get_sample_count();

        let storage = Arc::new(MemoryStorage::new());
        storage
            .create("/registry/nodes/node-1", &make_node("node-1"))
            .await
            .unwrap();
        storage
            .create(
                "/registry/pods/default/pod-1",
                &pod_requesting_for("pod-1", "1", PROFILE),
            )
            .await
            .unwrap();
        let scheduler = running(Scheduler::new_with_name(
            storage.clone(),
            1,
            PROFILE.to_string(),
        ));
        let queue = test_queue();
        let pod: Pod = storage.get("/registry/pods/default/pod-1").await.unwrap();
        let p = next(&queue, pod).await;
        let ScheduleOutcome::Assumed(assumed) = scheduler
            .try_schedule_pod(&queue, "pods/default/pod-1")
            .await
            .unwrap()
        else {
            panic!("expected Assumed");
        };
        scheduler.spawn_binding_cycle(&queue, p, *assumed);
        scheduler.bindings.wait_idle().await;

        assert_eq!(scheduled(), before + 1.0);
        // Unlabelled histogram shared with concurrent tests: at least ours.
        assert!(m.pod_scheduling_attempts.get_sample_count() > attempts_before);
        // The binding goroutine ended (its gauge Dec runs before the guard is
        // released). The `goroutines{binding}` gauge is process-wide, so the
        // balance is asserted on this scheduler's own in-flight count.
        assert_eq!(scheduler.bindings.running(), 0);
        assert!(
            m.scheduling_latency
                .with_label_values(&["scheduled", PROFILE])
                .get_sample_count()
                >= 1
        );
    }

    /// The Filter extension point is recorded once per `findNodesThatPassFilters`
    /// (schedule_one.go:683-690), not once per node: scheduling a pod over
    /// three nodes observes `Filter/Success` once.
    #[tokio::test]
    async fn scheduler_metrics_filter_extension_point_once_per_search() {
        // Own profile: see `scheduler_metrics_binding_success_is_recorded`.
        const PROFILE: &str = "metrics-filter-once";
        let m = kubernetes_rs_scheduler::metrics::metrics();
        let count = || {
            m.framework_extension_point_duration
                .with_label_values(&["Filter", "Success", PROFILE])
                .get_sample_count()
        };
        let before = count();
        let storage = Arc::new(MemoryStorage::new());
        for n in ["node-1", "node-2", "node-3"] {
            storage
                .create(&format!("/registry/nodes/{n}"), &make_node(n))
                .await
                .unwrap();
        }
        storage
            .create(
                "/registry/pods/default/pod-1",
                &pod_requesting_for("pod-1", "1", PROFILE),
            )
            .await
            .unwrap();
        let scheduler = running(Scheduler::new_with_name(
            storage.clone(),
            1,
            PROFILE.to_string(),
        ));
        let queue = test_queue();
        let pod: Pod = storage.get("/registry/pods/default/pod-1").await.unwrap();
        next(&queue, pod).await;
        let outcome = scheduler
            .try_schedule_pod(&queue, "pods/default/pod-1")
            .await
            .unwrap();
        assert!(matches!(outcome, ScheduleOutcome::Assumed(_)));
        assert_eq!(count(), before + 1);
    }

    /// `findNodesThatPassFilters` fans the nodes out over the Parallelizer's
    /// workers (schedule_one.go:694). On a multi-threaded runtime 200 nodes
    /// are checked concurrently: a pod that fits is assumed, and one that fits
    /// nowhere is unschedulable with every node's status recorded.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn parallel_filter_over_many_nodes() {
        let storage = Arc::new(MemoryStorage::new());
        for i in 0..200 {
            let n = format!("node-{i:03}");
            storage
                .create(&format!("/registry/nodes/{n}"), &make_node(&n))
                .await
                .unwrap();
        }
        for (name, cpu) in [("fits", "1"), ("too-big", "9999")] {
            storage
                .create(
                    &format!("/registry/pods/default/{name}"),
                    &pod_requesting(name, cpu),
                )
                .await
                .unwrap();
        }
        let scheduler = running(Scheduler::new_with_name(
            storage.clone(),
            1,
            "default-scheduler".to_string(),
        ));
        let queue = test_queue();
        for (name, assumed) in [("fits", true), ("too-big", false)] {
            let pod: Pod = storage
                .get(&format!("/registry/pods/default/{name}"))
                .await
                .unwrap();
            next(&queue, pod).await;
            let outcome = scheduler
                .try_schedule_pod(&queue, &format!("pods/default/{name}"))
                .await
                .unwrap();
            assert_eq!(
                matches!(outcome, ScheduleOutcome::Assumed(_)),
                assumed,
                "{name}"
            );
            if !assumed {
                assert!(matches!(outcome, ScheduleOutcome::Unschedulable(..)));
            }
        }
    }

    /// `handleBindingCycleError` (schedule_one.go:349-382): a failed PreBind
    /// unreserves, forgets the assumed pod and requeues the pod with backoff.
    #[tokio::test]
    async fn binding_task_failure_forgets_the_pod_and_requeues_it() {
        let storage = Arc::new(MemoryStorage::new());
        let mut scheduler =
            Scheduler::new_with_name(storage.clone(), 1, "default-scheduler".to_string());
        scheduler
            .profiles
            .get_mut("default-scheduler")
            .unwrap()
            .volume_bind_timeout = Duration::from_millis(200);
        scheduler.volume_bind_poll = Duration::from_millis(20);
        let scheduler = running(scheduler);
        wffc_fixture(&storage).await;
        let queue = test_queue();

        let pod: Pod = storage
            .get("/registry/pods/default/wffc-pod")
            .await
            .unwrap();
        let p = next(&queue, pod).await;
        let outcome = scheduler
            .try_schedule_pod(&queue, "pods/default/wffc-pod")
            .await
            .unwrap();
        let ScheduleOutcome::Assumed(assumed) = outcome else {
            panic!("expected Assumed, got {outcome:?}");
        };
        assert_eq!(scheduler.cache.assumed_count(), 1);

        scheduler.spawn_binding_cycle(&queue, p, *assumed);
        scheduler.bindings.wait_idle().await;

        assert_eq!(scheduler.cache.pod_count(), 0, "ForgetPod");
        let stored: Pod = storage
            .get("/registry/pods/default/wffc-pod")
            .await
            .unwrap();
        assert!(stored.spec.unwrap().node_name.is_none());
        assert!(queue.in_flight_pods().is_empty(), "Done bookkeeping");
        // An error, not a FitError: backoff, not the unschedulable pool.
        assert_eq!(queue.pods_in_backoff_q().len(), 1);
    }

    /// `handleAssumedPodDeletion` (eventhandlers.go:255-291) and the assumed
    /// branch of `updatePodInSchedulingQueue` (:318-327): an update event for
    /// an assumed pod does not touch the queue, and one that starts its
    /// deletion releases its assumed resources at once.
    #[tokio::test]
    async fn deleting_an_assumed_pod_forgets_it() {
        let storage = Arc::new(MemoryStorage::new());
        storage
            .create("/registry/nodes/node-1", &make_node("node-1"))
            .await
            .unwrap();
        storage
            .create(
                "/registry/pods/default/pod-1",
                &pod_requesting("pod-1", "1"),
            )
            .await
            .unwrap();
        let scheduler = running(Scheduler::new_with_name(
            storage.clone(),
            1,
            "default-scheduler".to_string(),
        ));
        let queue = test_queue();
        let mut seen = SeenObjects::default();
        // The informer saw the pod unassigned, and it was popped.
        scheduler.resync(&queue, &mut seen).await;
        let p = queue.pop().await.unwrap();
        let outcome = scheduler
            .try_schedule_pod(&queue, "pods/default/pod-1")
            .await
            .unwrap();
        assert!(matches!(outcome, ScheduleOutcome::Assumed(_)));
        assert_eq!(scheduler.cache.assumed_count(), 1);

        // An unrelated update does not requeue the in-flight pod ...
        let mut stored: Pod = storage.get("/registry/pods/default/pod-1").await.unwrap();
        stored
            .metadata
            .labels
            .get_or_insert_with(HashMap::new)
            .insert("a".into(), "b".into());
        storage
            .update("/registry/pods/default/pod-1", &stored)
            .await
            .unwrap();
        scheduler.resync(&queue, &mut seen).await;
        assert!(queue.pods_in_active_q().is_empty());
        assert_eq!(scheduler.cache.assumed_count(), 1);

        // ... but one that starts its deletion forgets it.
        let mut stored: Pod = storage.get("/registry/pods/default/pod-1").await.unwrap();
        stored.metadata.deletion_timestamp = Some(Utc::now());
        storage
            .update("/registry/pods/default/pod-1", &stored)
            .await
            .unwrap();
        scheduler.resync(&queue, &mut seen).await;
        assert_eq!(scheduler.cache.pod_count(), 0);
        let _ = p;
    }

    /// `addNodeToCache` / `deleteNodeFromCache` (eventhandlers.go:53-128):
    /// node events reach the cache, so an empty node is in its dump.
    #[tokio::test]
    async fn node_events_maintain_the_cache_nodes() {
        let storage = Arc::new(MemoryStorage::new());
        storage
            .create("/registry/nodes/node-1", &make_node("node-1"))
            .await
            .unwrap();
        let scheduler = running(Scheduler::new_with_name(
            storage.clone(),
            1,
            "default-scheduler".to_string(),
        ));
        let queue = test_queue();
        let mut seen = SeenObjects::default();
        scheduler.resync(&queue, &mut seen).await;
        assert!(scheduler.cache.dump().contains_key("node-1"));

        storage.delete("/registry/nodes/node-1").await.unwrap();
        scheduler.resync(&queue, &mut seen).await;
        assert!(scheduler.cache.dump().is_empty());
    }

    /// A pod re-queued while still assumed gets no second cycle
    /// (`skipPodSchedule` case 2, schedule_one.go:409-418).
    #[tokio::test]
    async fn an_assumed_pod_gets_no_second_cycle() {
        let storage = Arc::new(MemoryStorage::new());
        storage
            .create("/registry/nodes/node-1", &make_node("node-1"))
            .await
            .unwrap();
        storage
            .create(
                "/registry/pods/default/pod-1",
                &pod_requesting("pod-1", "1"),
            )
            .await
            .unwrap();
        let scheduler = running(Scheduler::new_with_name(
            storage.clone(),
            1,
            "default-scheduler".to_string(),
        ));
        let queue = test_queue();
        let pod: Pod = storage.get("/registry/pods/default/pod-1").await.unwrap();
        let _ = next(&queue, pod).await;
        let first = scheduler
            .try_schedule_pod(&queue, "pods/default/pod-1")
            .await
            .unwrap();
        assert!(matches!(first, ScheduleOutcome::Assumed(_)));
        let second = scheduler
            .try_schedule_pod(&queue, "pods/default/pod-1")
            .await
            .unwrap();
        assert!(matches!(second, ScheduleOutcome::Done), "{second:?}");
        assert_eq!(scheduler.cache.assumed_count(), 1);
    }

    /// scheduler.go:353-355: the APIDispatcher exists only when the
    /// `SchedulerAsyncAPICalls` gate is on.
    #[test]
    #[serial_test::serial]
    fn api_dispatcher_follows_async_api_calls_gate() {
        use kubernetes_rs_common::feature_gates::set_from_map;
        let build = || {
            let client = Arc::new(
                kubernetes_rs_client::http::ApiClient::new("http://127.0.0.1:1", true, None)
                    .unwrap(),
            );
            Scheduler::new_api_with_profiles(
                ApiBackend::new(client),
                1,
                kubernetes_rs_scheduler::profile::Map::new_map(vec![
                    kubernetes_rs_scheduler::profile::Profile::named(DEFAULT_SCHEDULER_NAME),
                ])
                .unwrap(),
            )
        };
        set_from_map(&[("SchedulerAsyncAPICalls".to_string(), false)]).unwrap();
        assert!(build().api_dispatcher.is_none());
        set_from_map(&[("SchedulerAsyncAPICalls".to_string(), true)]).unwrap();
        let on = build();
        set_from_map(&[("SchedulerAsyncAPICalls".to_string(), false)]).unwrap();
        assert!(on.api_dispatcher.is_some());
    }

    /// `Scheduler.Run` (scheduler.go:542-556) closes the APIDispatcher when it
    /// stops: cancelling the run (aborting its task, our `ctx.Done()`) cancels
    /// the context of calls still in flight, which then report through `onFinish`.
    #[tokio::test]
    #[serial_test::serial]
    async fn run_cancellation_closes_dispatcher_and_cancels_pending_calls() {
        use kubernetes_rs_common::feature_gates::set_from_map;
        use kubernetes_rs_scheduler::call_queue::{
            ApiCall, ApiObject, CallError, CancelSignal, ExecuteFuture,
        };
        struct Pending;
        impl ApiCall for Pending {
            fn execute(
                &self,
                mut cancel: CancelSignal,
                _client: Arc<kubernetes_rs_client::http::ApiClient>,
            ) -> ExecuteFuture {
                Box::pin(async move {
                    let _ = cancel.wait_for(|c| *c).await;
                    Err("context canceled".to_string())
                })
            }
            fn call_type(&self) -> &'static str {
                "run_close_test"
            }
            fn uid(&self) -> String {
                "uid".into()
            }
            fn merge(&mut self, _old: &dyn ApiCall) -> Result<(), String> {
                Ok(())
            }
            fn sync(&mut self, obj: &dyn ApiObject) -> Result<Box<dyn ApiObject>, String> {
                Ok(obj.clone_box())
            }
            fn is_no_op(&self) -> bool {
                false
            }
            fn as_any(&self) -> &dyn std::any::Any {
                self
            }
        }
        set_from_map(&[("SchedulerAsyncAPICalls".to_string(), true)]).unwrap();
        // An API server answering every request with an empty list, so the
        // informers sync and `run` reaches the dispatcher.
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            loop {
                let Ok((mut s, _)) = l.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 1 << 16];
                    let _ = s.read(&mut buf).await;
                    let body = r#"{"kind":"List","apiVersion":"v1","metadata":{"resourceVersion":"1"},"items":[]}"#;
                    let _ = s
                        .write_all(
                            format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                                body.len()
                            )
                            .as_bytes(),
                        )
                        .await;
                });
            }
        });
        let client = Arc::new(
            kubernetes_rs_client::http::ApiClient::new(&format!("http://{addr}"), true, None)
                .unwrap(),
        );
        let scheduler = Arc::new(Scheduler::new_api_with_profiles(
            ApiBackend::new(client),
            3600,
            kubernetes_rs_scheduler::profile::Map::new_map(vec![
                kubernetes_rs_scheduler::profile::Profile::named(DEFAULT_SCHEDULER_NAME),
            ])
            .unwrap(),
        ));
        set_from_map(&[("SchedulerAsyncAPICalls".to_string(), false)]).unwrap();
        let dispatcher = scheduler.api_dispatcher.clone().unwrap();
        let runner = tokio::spawn(Arc::clone(&scheduler).run());
        // Run starts the dispatcher; a queued call is popped and left in flight.
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        dispatcher.add(Box::new(Pending), Some(tx)).unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(rx.try_recv().is_err(), "call must still be in flight");
        runner.abort();
        let _ = runner.await;
        let r = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("Run's shutdown must cancel the in-flight call")
            .unwrap();
        assert_eq!(r, Err(CallError::Other("context canceled".to_string())));
    }
}

/// A server that records every request head (+ first body read), replying 201 `{}`.
async fn capture_server() -> (String, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let rec = seen.clone();
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let rec = rec.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 16384];
                while let Ok(n) = sock.read(&mut buf).await {
                    if n == 0 {
                        return;
                    }
                    rec.lock()
                        .unwrap()
                        .push(String::from_utf8_lossy(&buf[..n]).to_lowercase());
                    let resp = "HTTP/1.1 201 Created\r\ncontent-type: application/json\r\ncontent-length: 2\r\n\r\n{}";
                    if sock.write_all(resp.as_bytes()).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    (format!("http://{addr}"), seen)
}

/// `createClients` (cmd/kube-scheduler/app/options/options.go:397-412) builds
/// the main and the event clientset separately. The recorder must POST its
/// event through the event client, and the scheduling client must see none.
#[tokio::test]
async fn event_recorder_posts_through_the_event_client_only() {
    use kubernetes_rs_client::http::ApiClient;
    let (main_url, main_seen) = capture_server().await;
    let (event_url, event_seen) = capture_server().await;
    let main = std::sync::Arc::new(ApiClient::new(&main_url, true, None).unwrap());
    let events = std::sync::Arc::new(ApiClient::new(&event_url, true, None).unwrap());
    let backend =
        kubernetes_rs_scheduler::data_plane::ApiBackend::new(main).with_event_client(events);
    let event = kubernetes_rs_common::events_broadcaster::make_event(
        kubernetes_rs_common::resources::ObjectReference {
            kind: Some("Pod".to_string()),
            namespace: Some("ns".to_string()),
            name: Some("web".to_string()),
            ..Default::default()
        },
        None,
        kubernetes_rs_common::resources::EventType::Normal,
        "Scheduled",
        Some("Binding"),
        "m",
        Some("default-scheduler"),
        Some("default-scheduler-host"),
    );
    backend.events().record(event).await.unwrap();
    let ev = event_seen.lock().unwrap().clone();
    assert!(
        ev.iter()
            .any(|r| r.starts_with("post /apis/events.k8s.io/v1/namespaces/ns/events")),
        "event POST must reach the event client's server: {ev:?}"
    );
    assert!(
        main_seen.lock().unwrap().is_empty(),
        "the scheduling client must receive no event POST"
    );
}

/// `createClients`: two clients, two limiters; exhausting the scheduling
/// client's burst does not consume the event client's tokens
/// (rest/config.go:370-381).
#[tokio::test]
async fn scheduler_clients_have_independent_limiters_and_user_agents() {
    use kubernetes_rs_scheduler::cli::build_scheduler_clients;
    let (url, seen) = capture_server().await;
    let one_per_second = kubernetes_rs_scheduler::component_config::ClientConnectionConfiguration {
        qps: 1.0,
        burst: 1,
        ..Default::default()
    };
    let (main, events) =
        build_scheduler_clients(&url, true, None, None, None, None, &one_per_second).unwrap();
    assert!(!main.shares_limiter_with(&events));
    let _: serde_json::Value = main.get("/main").await.unwrap(); // spends main's only token
    let t = std::time::Instant::now();
    let _: serde_json::Value = events.get("/event").await.unwrap();
    assert!(
        t.elapsed() < std::time::Duration::from_millis(500),
        "the event client must not wait on the scheduling client's bucket"
    );
    let heads = seen.lock().unwrap().clone();
    let ua = |path: &str| {
        let h = heads
            .iter()
            .find(|h| h.starts_with(&format!("get {path} ")))
            .unwrap();
        h.lines()
            .find(|l| l.starts_with("user-agent:"))
            .unwrap()
            .to_string()
    };
    assert!(ua("/main").ends_with("/scheduler"), "{}", ua("/main"));
    assert!(ua("/event").ends_with("/scheduler"), "{}", ua("/event"));
}

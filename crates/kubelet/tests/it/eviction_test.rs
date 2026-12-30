//! Integration tests for Out of Resource (OOR) handling and pod eviction
//!
//! These tests verify that the kubelet correctly:
//! - Detects resource pressure (memory, disk)
//! - Updates node conditions (MemoryPressure, DiskPressure)
//! - Evicts pods based on QoS class priority
//! - Evicts pods based on resource usage within QoS class

use kubernetes_rs_common::resources::{Container, Node, NodeCondition, NodeStatus, Pod, PodSpec};
use kubernetes_rs_common::types::{ObjectMeta, ResourceRequirements, TypeMeta};
use kubernetes_rs_kubelet::eviction::{
    get_qos_class, EvictionManager, EvictionSignal, EvictionThreshold, EvictionValue, FsUsage,
    NodeStats, QoSClass,
};
use std::collections::HashMap;
use std::time::Duration;

/// Test helper to create a pod with specific QoS class
fn create_pod_with_qos(name: &str, namespace: &str, qos: QoSClass) -> Pod {
    let resources = match qos {
        QoSClass::Guaranteed => {
            // Guaranteed: limits == requests for all resources
            Some(ResourceRequirements {
                requests: Some(HashMap::from([
                    ("cpu".to_string(), "100m".to_string()),
                    ("memory".to_string(), "128Mi".to_string()),
                ])),
                limits: Some(HashMap::from([
                    ("cpu".to_string(), "100m".to_string()),
                    ("memory".to_string(), "128Mi".to_string()),
                ])),
                claims: None,
            })
        }
        QoSClass::Burstable => {
            // Burstable: some containers have limits/requests but not matching
            Some(ResourceRequirements {
                requests: Some(HashMap::from([
                    ("cpu".to_string(), "100m".to_string()),
                    ("memory".to_string(), "128Mi".to_string()),
                ])),
                limits: Some(HashMap::from([
                    ("cpu".to_string(), "200m".to_string()),
                    ("memory".to_string(), "256Mi".to_string()),
                ])),
                claims: None,
            })
        }
        QoSClass::BestEffort => {
            // BestEffort: no limits or requests
            None
        }
    };

    Pod {
        type_meta: TypeMeta {
            kind: "Pod".to_string(),
            api_version: "v1".to_string(),
        },
        metadata: ObjectMeta::new(name).with_namespace(namespace),
        spec: Some(PodSpec {
            containers: vec![Container {
                name: "main".to_string(),
                image: "nginx:latest".to_string(),
                resources,
                image_pull_policy: None,
                command: None,
                args: None,
                ports: None,
                env: None,
                volume_mounts: None,
                liveness_probe: None,
                readiness_probe: None,
                startup_probe: None,
                working_dir: None,
                security_context: None,
                restart_policy: None,
                resize_policy: None,
                lifecycle: None,
                termination_message_path: None,
                termination_message_policy: None,
                stdin: None,
                stdin_once: None,
                tty: None,
                env_from: None,
                volume_devices: None,
                ..Default::default()
            }],
            init_containers: None,
            ephemeral_containers: None,
            restart_policy: Some("Always".to_string()),
            node_selector: None,
            node_name: Some("test-node".to_string()),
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
            topology_spread_constraints: None,
            overhead: None,
            scheduler_name: None,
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
        }),
        status: None,
    }
}

#[test]
fn test_qos_class_best_effort() {
    let pod = create_pod_with_qos("test-pod", "default", QoSClass::BestEffort);
    assert_eq!(get_qos_class(&pod), QoSClass::BestEffort);
}

#[test]
fn test_qos_class_burstable() {
    let pod = create_pod_with_qos("test-pod", "default", QoSClass::Burstable);
    assert_eq!(get_qos_class(&pod), QoSClass::Burstable);
}

#[test]
fn test_qos_class_guaranteed() {
    let pod = create_pod_with_qos("test-pod", "default", QoSClass::Guaranteed);
    assert_eq!(get_qos_class(&pod), QoSClass::Guaranteed);
}

#[test]
fn test_qos_class_ordering() {
    // QoS classes should be ordered for eviction priority
    // BestEffort (1) < Burstable (2) < Guaranteed (3)
    assert!(QoSClass::BestEffort < QoSClass::Burstable);
    assert!(QoSClass::Burstable < QoSClass::Guaranteed);
    assert!(QoSClass::BestEffort < QoSClass::Guaranteed);
}

#[test]
fn test_memory_pressure_detection_hard_threshold() {
    let mut manager = EvictionManager::new();

    // Simulate low memory (50 MiB available, threshold is 100Mi)
    let low_memory_stats = NodeStats {
        memory: Some((50 * 1024 * 1024, 8 * 1024 * 1024 * 1024)),
        nodefs: Some(FsUsage {
            bytes: Some((50 * 1024 * 1024 * 1024, 100 * 1024 * 1024 * 1024)),
            inodes: Some((1_000_000, 10_000_000)),
        }),
        pid: Some((30000, 32768)),
        imagefs: None,
        allocatable_memory: None,
    };

    let signals = manager.check_eviction_needed(&low_memory_stats);
    assert!(
        signals.contains(&EvictionSignal::MemoryAvailable),
        "Memory pressure should be detected when available memory is below hard threshold"
    );
}

#[test]
fn test_disk_pressure_detection_hard_threshold() {
    let mut manager = EvictionManager::new();

    // Simulate low disk space (5% available, threshold is 10%)
    let low_disk_stats = NodeStats {
        memory: Some((2 * 1024 * 1024 * 1024, 8 * 1024 * 1024 * 1024)),
        nodefs: Some(FsUsage {
            bytes: Some((5 * 1024 * 1024 * 1024, 100 * 1024 * 1024 * 1024)),
            inodes: Some((1_000_000, 10_000_000)),
        }),
        pid: Some((30000, 32768)),
        imagefs: None,
        allocatable_memory: None,
    };

    let signals = manager.check_eviction_needed(&low_disk_stats);
    assert!(
        signals.contains(&EvictionSignal::NodeFsAvailable),
        "Disk pressure should be detected when available disk is below hard threshold"
    );
}

#[test]
fn test_inode_pressure_detection() {
    let mut manager = EvictionManager::new();

    // Simulate low inodes (3% free, threshold is 5%)
    let low_inode_stats = NodeStats {
        memory: Some((2 * 1024 * 1024 * 1024, 8 * 1024 * 1024 * 1024)),
        nodefs: Some(FsUsage {
            bytes: Some((50 * 1024 * 1024 * 1024, 100 * 1024 * 1024 * 1024)),
            inodes: Some((300_000, 10_000_000)),
        }),
        pid: Some((30000, 32768)),
        imagefs: None,
        allocatable_memory: None,
    };

    let signals = manager.check_eviction_needed(&low_inode_stats);
    assert!(
        signals.contains(&EvictionSignal::NodeFsInodesFree),
        "Inode pressure should be detected when free inodes are below hard threshold"
    );
}

#[test]
fn test_no_pressure_with_sufficient_resources() {
    let mut manager = EvictionManager::new();

    // Simulate healthy node (plenty of resources)
    let healthy_stats = NodeStats {
        memory: Some((4 * 1024 * 1024 * 1024, 8 * 1024 * 1024 * 1024)),
        nodefs: Some(FsUsage {
            bytes: Some((60 * 1024 * 1024 * 1024, 100 * 1024 * 1024 * 1024)),
            inodes: Some((8_000_000, 10_000_000)),
        }),
        pid: Some((30000, 32768)),
        imagefs: None,
        allocatable_memory: None,
    };

    let signals = manager.check_eviction_needed(&healthy_stats);
    assert!(
        signals.is_empty(),
        "No eviction signals should be detected with sufficient resources"
    );
}

#[test]
fn test_node_condition_updates_memory_pressure() {
    let manager = EvictionManager::new();
    let mut node = Node::new("test-node");
    node.status = Some(NodeStatus {
        capacity: None,
        allocatable: None,
        conditions: Some(vec![NodeCondition {
            condition_type: "Ready".to_string(),
            status: "True".to_string(),
            last_heartbeat_time: Some(chrono::Utc::now()),
            last_transition_time: Some(chrono::Utc::now()),
            reason: Some("KubeletReady".to_string()),
            message: Some("kubelet is ready".to_string()),
        }]),
        addresses: None,
        node_info: None,
        images: None,
        volumes_in_use: None,
        volumes_attached: None,
        daemon_endpoints: None,
        config: None,
        features: None,
        runtime_handlers: None,
        declared_features: None,
        ..Default::default()
    });

    // Update conditions with memory pressure
    let signals = vec![EvictionSignal::MemoryAvailable];
    manager
        .update_node_conditions(&mut node, &signals)
        .expect("Failed to update node conditions");

    // Verify MemoryPressure condition is set
    let conditions = node.status.as_ref().unwrap().conditions.as_ref().unwrap();
    let memory_pressure = conditions
        .iter()
        .find(|c| c.condition_type == "MemoryPressure")
        .expect("MemoryPressure condition should be present");

    assert_eq!(
        memory_pressure.status, "True",
        "MemoryPressure should be True"
    );
    assert_eq!(
        memory_pressure.reason,
        Some("KubeletHasInsufficientMemory".to_string()),
        "Reason should indicate memory pressure"
    );
}

#[test]
fn test_node_condition_updates_disk_pressure() {
    let manager = EvictionManager::new();
    let mut node = Node::new("test-node");
    node.status = Some(NodeStatus {
        capacity: None,
        allocatable: None,
        conditions: Some(vec![]),
        addresses: None,
        node_info: None,
        images: None,
        volumes_in_use: None,
        volumes_attached: None,
        daemon_endpoints: None,
        config: None,
        features: None,
        runtime_handlers: None,
        declared_features: None,
        ..Default::default()
    });

    // Update conditions with disk pressure
    let signals = vec![EvictionSignal::NodeFsAvailable];
    manager
        .update_node_conditions(&mut node, &signals)
        .expect("Failed to update node conditions");

    // Verify DiskPressure condition is set
    let conditions = node.status.as_ref().unwrap().conditions.as_ref().unwrap();
    let disk_pressure = conditions
        .iter()
        .find(|c| c.condition_type == "DiskPressure")
        .expect("DiskPressure condition should be present");

    assert_eq!(disk_pressure.status, "True", "DiskPressure should be True");
    assert_eq!(
        disk_pressure.reason,
        Some("KubeletHasDiskPressure".to_string()),
        "Reason should indicate disk pressure"
    );
}

#[test]
fn test_node_condition_clears_when_pressure_resolved() {
    let manager = EvictionManager::new();
    let mut node = Node::new("test-node");
    node.status = Some(NodeStatus {
        capacity: None,
        allocatable: None,
        conditions: Some(vec![]),
        addresses: None,
        node_info: None,
        images: None,
        volumes_in_use: None,
        volumes_attached: None,
        daemon_endpoints: None,
        config: None,
        features: None,
        runtime_handlers: None,
        declared_features: None,
        ..Default::default()
    });

    // Set memory pressure
    let signals = vec![EvictionSignal::MemoryAvailable];
    manager
        .update_node_conditions(&mut node, &signals)
        .expect("Failed to update node conditions");

    let conditions = node.status.as_ref().unwrap().conditions.as_ref().unwrap();
    let memory_pressure = conditions
        .iter()
        .find(|c| c.condition_type == "MemoryPressure")
        .unwrap();
    assert_eq!(memory_pressure.status, "True");

    // Clear pressure (empty signals)
    manager
        .update_node_conditions(&mut node, &[])
        .expect("Failed to clear node conditions");

    let conditions = node.status.as_ref().unwrap().conditions.as_ref().unwrap();
    let memory_pressure = conditions
        .iter()
        .find(|c| c.condition_type == "MemoryPressure")
        .unwrap();
    assert_eq!(
        memory_pressure.status, "False",
        "MemoryPressure should be False when pressure is resolved"
    );
    assert_eq!(
        memory_pressure.reason,
        Some("KubeletHasSufficientMemory".to_string())
    );
}

#[test]
fn test_eviction_threshold_percentage() {
    let threshold = EvictionThreshold {
        signal: EvictionSignal::NodeFsAvailable,
        hard: Some(EvictionValue::Percentage(10.0)),
        soft: None,
        grace_period: None,
    };

    let mut manager = EvictionManager::new();
    manager.thresholds = vec![threshold];

    // 5% disk available (below 10% threshold)
    let stats = NodeStats {
        memory: Some((2 * 1024 * 1024 * 1024, 8 * 1024 * 1024 * 1024)),
        nodefs: Some(FsUsage {
            bytes: Some((5 * 1024 * 1024 * 1024, 100 * 1024 * 1024 * 1024)),
            inodes: Some((1_000_000, 10_000_000)),
        }),
        pid: Some((30000, 32768)),
        imagefs: None,
        allocatable_memory: None,
    };

    let signals = manager.check_eviction_needed(&stats);
    assert!(signals.contains(&EvictionSignal::NodeFsAvailable));
}

/// The image filesystem an eviction pass needs from the runtime.
fn report_image_fs(fake: &kubernetes_rs_cri::fake::FakeCri, mountpoint: &std::path::Path) {
    fake.set_image_filesystems(vec![kubernetes_rs_cri::v1::FilesystemUsage {
        fs_id: Some(kubernetes_rs_cri::v1::FilesystemIdentifier {
            mountpoint: mountpoint.display().to_string(),
        }),
        ..Default::default()
    }]);
}

/// `HasDedicatedImageFs` fails without an image filesystem device, and
/// `synchronize` then evicts nothing (eviction_manager.go:259-266).
#[tokio::test]
async fn a_pass_without_an_image_fs_device_evicts_nothing() {
    let (evicted, _) = evict_once_with(false, EvictionSignal::PidAvailable, |fake, _, _| {
        fake.set_image_filesystems(vec![kubernetes_rs_cri::v1::FilesystemUsage::default()]);
    })
    .await;
    assert!(evicted.is_empty());
}

/// `summaryProviderImpl.Get` fails without `ImageFsStats`, and `synchronize`
/// then evicts nothing (eviction_manager.go:296-300). No image GC is
/// configured here: the stats do not depend on it.
#[tokio::test]
async fn a_pass_without_image_fs_stats_evicts_nothing() {
    let (evicted, _) = evict_once_with(false, EvictionSignal::PidAvailable, |fake, _, _| {
        fake.set_image_filesystems(Vec::new());
    })
    .await;
    assert!(evicted.is_empty());
}

/// `summaryProviderImpl.Get` fails when a pod stats listing fails
/// (pkg/kubelet/server/stats/summary.go): no pod is ranked on partial data.
#[tokio::test]
async fn a_pass_without_container_stats_evicts_nothing() {
    let (evicted, _) = evict_once_with(false, EvictionSignal::PidAvailable, |fake, _, _| {
        fake.fail_list_container_stats("boom");
    })
    .await;
    assert!(evicted.is_empty());
}

#[tokio::test]
async fn a_pass_without_sandbox_stats_evicts_nothing() {
    let (evicted, _) = evict_once_with(false, EvictionSignal::PidAvailable, |fake, _, _| {
        fake.fail_list_pod_sandbox_stats("boom");
    })
    .await;
    assert!(evicted.is_empty());
}

/// A runtime without `ListPodSandboxStats` is not a failed listing
/// (`listPodStats`, cri_stats_provider.go).
#[tokio::test]
async fn a_pass_with_unimplemented_sandbox_stats_still_evicts() {
    let (evicted, _) = evict_once_with(false, EvictionSignal::PidAvailable, |fake, _, _| {
        fake.unimplement_list_pod_sandbox_stats();
    })
    .await;
    assert!(!evicted.is_empty());
}

/// Without `ListPodSandboxStats` a pod's memory is the sum of its containers'
/// working sets (`addPodCPUMemoryStats`, cri_stats_provider.go): `c-low`
/// alone exceeds its request, so it ranks ahead of the lower priority `b-low`.
#[tokio::test]
async fn unimplemented_sandbox_stats_keep_the_container_memory() {
    use kubernetes_rs_cri::v1;
    let (evicted, _) = evict_once_with(false, EvictionSignal::MemoryAvailable, |fake, _, _| {
        let stats = |uid: &str, working_set| v1::ContainerStats {
            attributes: Some(v1::ContainerAttributes {
                id: uid.into(),
                labels: [
                    ("io.kubernetes.pod.uid".to_string(), uid.to_string()),
                    ("io.kubernetes.container.name".to_string(), "c".to_string()),
                ]
                .into(),
                ..Default::default()
            }),
            memory: Some(v1::MemoryUsage {
                working_set_bytes: Some(v1::UInt64Value { value: working_set }),
                ..Default::default()
            }),
            ..Default::default()
        };
        fake.unimplement_list_pod_sandbox_stats();
        fake.set_container_stats(vec![
            stats("a-high", 0),
            stats("b-low", 0),
            stats("c-low", 1 << 20),
        ]);
    })
    .await;
    assert_eq!(evicted_names(&evicted), ["c-low"]);
}

/// An image filesystem unknown to the node leaves its stats partial and is
/// passed over for the device (`getFsInfo`, cri_stats_provider.go:564-584):
/// the pass still evicts for other signals.
#[tokio::test]
async fn a_pass_with_an_unknown_first_image_fs_still_evicts() {
    let (evicted, _) = evict_once_with(false, EvictionSignal::PidAvailable, |fake, _, _| {
        let at = |mountpoint: &str| kubernetes_rs_cri::v1::FilesystemUsage {
            fs_id: Some(kubernetes_rs_cri::v1::FilesystemIdentifier {
                mountpoint: mountpoint.to_string(),
            }),
            ..Default::default()
        };
        fake.set_image_filesystems(vec![at("/nonexistent/imagefs"), at("/")]);
    })
    .await;
    assert!(!evicted.is_empty());
}

/// Runs one node status sync with a pod whose only ephemeral usage is the
/// managed hosts file, over a 1Ki pod limit, and returns the pod's reason.
async fn sync_pod_over_limit_by_etc_hosts(isolation: bool) -> Option<String> {
    use kubernetes_rs_storage::{Storage, StorageBackend};
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("fake-cri.sock");
    let fake = kubernetes_rs_cri::fake::FakeCri::new();
    report_image_fs(&fake, dir.path());
    let _server = fake.serve(&sock);
    std::env::set_var(
        "CONTAINER_RUNTIME_ENDPOINT",
        format!("unix://{}", sock.display()),
    );
    let volumes = dir.path().join("vols");
    let storage = std::sync::Arc::new(StorageBackend::new_memory());
    let kubelet = kubernetes_rs_kubelet::kubelet::Kubelet::new_with_eviction(
        "node".into(),
        storage.clone(),
        10,
        volumes.display().to_string(),
        "10.96.0.10".into(),
        "cluster.local".into(),
        "bridge".into(),
        String::new(),
        dir.path().to_path_buf(),
        EvictionManager::with_config(Vec::new(), Duration::from_secs(300)),
        10250,
        Vec::new(),
        Vec::new(),
        false,
        kubernetes_rs_kubelet::kubelet::service_account_token_manager(&Default::default()).unwrap(),
    )
    .await
    .unwrap()
    .with_local_storage_capacity_isolation(isolation);
    kubelet.register_node().await.unwrap();

    let pod: Pod = serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p", "namespace": "default", "uid": "u"},
        "spec": {"nodeName": "node", "containers": [{
            "name": "c", "image": "i",
            "resources": {"limits": {"ephemeral-storage": "1Ki"}},
        }]},
    }))
    .unwrap();
    storage
        .create("/registry/pods/default/p", &pod)
        .await
        .unwrap();
    let pod_dir = volumes.join("pods/u");
    std::fs::create_dir_all(&pod_dir).unwrap();
    std::fs::write(
        pod_dir.join("etc-hosts"),
        "127.0.0.1\tlocalhost\n".repeat(400),
    )
    .unwrap();

    kubelet.update_node_status().await.unwrap();
    kubelet.synchronize_eviction().await;

    let node: kubernetes_rs_common::resources::Node =
        storage.get("/registry/nodes/node").await.unwrap();
    let capacity = node.status.unwrap().capacity.unwrap();
    assert_eq!(capacity.contains_key("ephemeral-storage"), isolation);
    let pod: Pod = storage.get("/registry/pods/default/p").await.unwrap();
    pod.status.and_then(|s| s.reason)
}

#[tokio::test]
async fn managed_etc_hosts_counts_against_the_pod_ephemeral_limit() {
    let reason = sync_pod_over_limit_by_etc_hosts(true).await;
    assert_eq!(reason.as_deref(), Some("Evicted"));
}

#[tokio::test]
async fn without_local_storage_isolation_nothing_is_evicted() {
    assert_eq!(sync_pod_over_limit_by_etc_hosts(false).await, None);
}

/// One eviction pass over three pods; returns what was evicted and `b-low`.
async fn evict_once(fail_kill: bool) -> (Vec<Pod>, Pod) {
    evict_once_with(fail_kill, EvictionSignal::PidAvailable, |_, _, _| {}).await
}

/// [`evict_once`] under pressure on `signal`, after `arrange` has set up the
/// fake runtime, the kubelet and its directory.
async fn evict_once_with(
    fail_kill: bool,
    signal: EvictionSignal,
    arrange: impl FnOnce(
        &kubernetes_rs_cri::fake::FakeCri,
        &kubernetes_rs_kubelet::kubelet::Kubelet,
        &std::path::Path,
    ),
) -> (Vec<Pod>, Pod) {
    let (evicted, pod, _) = evict_once_keeping_storage(fail_kill, signal, arrange).await;
    (evicted, pod)
}

/// [`evict_once_with`], and the storage the pass wrote to.
async fn evict_once_keeping_storage(
    fail_kill: bool,
    signal: EvictionSignal,
    arrange: impl FnOnce(
        &kubernetes_rs_cri::fake::FakeCri,
        &kubernetes_rs_kubelet::kubelet::Kubelet,
        &std::path::Path,
    ),
) -> (
    Vec<Pod>,
    Pod,
    std::sync::Arc<kubernetes_rs_storage::StorageBackend>,
) {
    let (mut passes, pod, storage) = evict_passes(1, fail_kill, signal, arrange).await;
    (passes.remove(0), pod, storage)
}

/// `passes` eviction passes in a row, and what each evicted.
async fn evict_passes(
    passes: usize,
    fail_kill: bool,
    signal: EvictionSignal,
    arrange: impl FnOnce(
        &kubernetes_rs_cri::fake::FakeCri,
        &kubernetes_rs_kubelet::kubelet::Kubelet,
        &std::path::Path,
    ),
) -> (
    Vec<Vec<Pod>>,
    Pod,
    std::sync::Arc<kubernetes_rs_storage::StorageBackend>,
) {
    use kubernetes_rs_storage::{Storage, StorageBackend};
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("fake-cri.sock");
    let fake = kubernetes_rs_cri::fake::FakeCri::new();
    report_image_fs(&fake, dir.path());
    let _server = fake.serve(&sock);
    if fail_kill {
        // The first candidate has something to kill, and that fails.
        let labels = [("io.kubernetes.pod.uid", "b-low")];
        fake.add_sandbox("sb", &labels);
        let running = kubernetes_rs_cri::v1::ContainerState::ContainerRunning;
        fake.add_container_in_sandbox("ctr", "sb", &labels, running);
        fake.fail_stop_container("cannot kill");
    }
    std::env::set_var(
        "CONTAINER_RUNTIME_ENDPOINT",
        format!("unix://{}", sock.display()),
    );
    let storage = std::sync::Arc::new(StorageBackend::new_memory());
    // No node has this much free: the threshold is always met.
    let thresholds = vec![EvictionThreshold {
        signal,
        hard: Some(EvictionValue::bytes(1 << 40)),
        soft: None,
        grace_period: None,
    }];
    let kubelet = kubernetes_rs_kubelet::kubelet::Kubelet::new_with_eviction(
        "node".into(),
        storage.clone(),
        10,
        dir.path().join("vols").display().to_string(),
        "10.96.0.10".into(),
        "cluster.local".into(),
        "bridge".into(),
        String::new(),
        dir.path().to_path_buf(),
        EvictionManager::with_config(thresholds, Duration::from_secs(300)),
        10250,
        Vec::new(),
        Vec::new(),
        false,
        kubernetes_rs_kubelet::kubelet::service_account_token_manager(&Default::default()).unwrap(),
    )
    .await
    .unwrap();
    kubelet.register_node().await.unwrap();

    for (name, priority) in [("a-high", 1000), ("b-low", 0), ("c-low", 10)] {
        let pod: Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": name, "namespace": "default", "uid": name, "generation": 3},
            "spec": {"nodeName": "node", "priority": priority,
                     "containers": [{"name": "c", "image": "i"}]},
            "status": {"phase": "Running"},
        }))
        .unwrap();
        storage
            .create(&format!("/registry/pods/default/{name}"), &pod)
            .await
            .unwrap();
    }

    arrange(&fake, &kubelet, dir.path());
    let mut evicted = Vec::new();
    for _ in 0..passes {
        evicted.push(kubelet.synchronize_eviction().await);
    }
    let pod: Pod = storage.get("/registry/pods/default/b-low").await.unwrap();
    (evicted, pod, storage)
}

/// `synchronize` evicts only on statistics collected since the previous pass
/// (`thresholdsUpdatedStats`, helpers.go): the runtime repeating its
/// `ImageFsInfo` timestamp is not new information.
#[tokio::test]
async fn a_repeated_image_fs_timestamp_evicts_no_second_pod() {
    let (evicted, _, _) = evict_passes(
        2,
        false,
        EvictionSignal::ImageFsAvailable,
        |fake, _, dir| {
            fake.set_image_filesystems(vec![kubernetes_rs_cri::v1::FilesystemUsage {
                timestamp: 1_700_000_000_000_000_000,
                fs_id: Some(kubernetes_rs_cri::v1::FilesystemIdentifier {
                    mountpoint: dir.display().to_string(),
                }),
                ..Default::default()
            }]);
        },
    )
    .await;
    let evicted: Vec<usize> = evicted.iter().map(Vec::len).collect();
    assert_eq!(evicted, [1, 0]);
}

/// `evictPod` records the eviction with `AnnotatedEventf`
/// (eviction_manager.go:620).
#[tokio::test]
async fn the_evicted_event_names_the_starved_resource() {
    use kubernetes_rs_common::resources::Event;
    use kubernetes_rs_storage::Storage;
    // A sandbox statistic: a pod without any gets no annotations.
    let (_, _, storage) =
        evict_once_keeping_storage(false, EvictionSignal::PidAvailable, |fake, _, _| {
            fake.add_sandbox("b-low", &[]);
            fake.set_pod_sandbox_stats(vec![kubernetes_rs_cri::v1::PodSandboxStats {
                attributes: Some(kubernetes_rs_cri::v1::PodSandboxAttributes {
                    id: "b-low".into(),
                    metadata: Some(kubernetes_rs_cri::v1::PodSandboxMetadata {
                        uid: "b-low".into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                linux: Some(Default::default()),
                ..Default::default()
            }]);
        })
        .await;
    // The recorder queues: let its sink write.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let events: Vec<Event> = storage.list("/registry/events/default/").await.unwrap();
    let event = events.iter().find(|e| e.reason == "Evicted").unwrap();
    let annotations = event.metadata.annotations.as_ref().unwrap();
    assert_eq!(annotations["starved_resource"], "pids");
    assert_eq!(annotations["offending_containers"], "");
    assert_eq!(annotations["offending_containers_usage"], "");
}

/// `synchronize` (eviction_manager.go:396-442): under pressure the pods are
/// ranked, one is evicted per pass, and its status says why.
#[tokio::test]
async fn one_pod_is_evicted_lowest_priority_first_and_its_status_says_why() {
    let (evicted, pod) = evict_once(false).await;
    let names: Vec<_> = evicted.iter().map(|p| p.metadata.name.as_str()).collect();
    assert_eq!(names, ["b-low"]);
    let status = pod.status.unwrap();
    assert_eq!(status.reason.as_deref(), Some("Evicted"));
    let message = status.message.unwrap();
    assert!(
        message.starts_with(
            "The node was low on resource: pids. Threshold quantity: 1Ti, available: "
        ),
        "{message}"
    );
    let condition = status
        .conditions
        .into_iter()
        .flatten()
        .find(|c| c.condition_type == "DisruptionTarget")
        .expect("DisruptionTarget condition");
    assert_eq!(condition.status, "True");
    assert_eq!(condition.observed_generation, Some(3));
    assert_eq!(condition.reason.as_deref(), Some("TerminationByKubelet"));
    assert_eq!(condition.message.as_deref(), Some(message.as_str()));
}

/// `evictPod` returns true when `killPodFunc` fails (eviction_manager.go): no
/// second pod is tried in the same pass.
#[tokio::test]
async fn a_failed_kill_does_not_move_on_to_the_next_pod() {
    let (evicted, pod) = evict_once(true).await;
    let names: Vec<_> = evicted.iter().map(|p| p.metadata.name.as_str()).collect();
    assert_eq!(names, ["b-low"]);
    assert_eq!(pod.status.unwrap().reason.as_deref(), Some("Evicted"));
}

fn evicted_names(pods: &[Pod]) -> Vec<&str> {
    pods.iter().map(|p| p.metadata.name.as_str()).collect()
}

/// `GetActivePods` (kubelet_pods.go `isPodInactive`): a pod its worker has
/// finished is no candidate.
#[tokio::test]
async fn a_pod_the_worker_has_finished_is_not_a_candidate() {
    use kubernetes_rs_kubelet::kubelet::PodWorkerState;
    let (evicted, _) = evict_once_with(false, EvictionSignal::PidAvailable, |_, kubelet, _| {
        kubelet
            .pod_states
            .lock()
            .unwrap()
            .insert("b-low".into(), PodWorkerState::TerminatedPod);
    })
    .await;
    assert_eq!(evicted_names(&evicted), ["c-low"]);
}

/// `podDiskUsage` counts logs whether or not the runtime reports stats: with a
/// log file `b-low` has stats, so the pod without any (`a-high`) ranks first.
#[tokio::test]
async fn log_usage_alone_is_a_pod_statistic() {
    let (evicted, _) = evict_once_with(false, EvictionSignal::NodeFsAvailable, |_, _, dir| {
        for name in ["b-low", "c-low"] {
            let logs = dir.join(format!("vols/pod-logs/default_{name}_{name}/c"));
            std::fs::create_dir_all(&logs).unwrap();
            std::fs::write(logs.join("0.log"), "x").unwrap();
        }
    })
    .await;
    assert_eq!(evicted_names(&evicted), ["a-high"]);
}

/// The `kubelet_evictions` count and `kubelet_eviction_stats_age_seconds`
/// sample count of one `eviction_signal`, as `/metrics` gathers them.
fn eviction_metrics(signal: &str) -> (u64, u64) {
    let (mut evictions, mut ages) = (0, 0);
    for family in prometheus::default_registry().gather() {
        for metric in family.get_metric() {
            let labelled = metric
                .get_label()
                .iter()
                .any(|l| l.name() == "eviction_signal" && l.value() == signal);
            if !labelled {
                continue;
            }
            match family.name() {
                "kubelet_evictions" => evictions = metric.get_counter().value() as u64,
                "kubelet_eviction_stats_age_seconds" => {
                    ages = metric.get_histogram().get_sample_count()
                }
                _ => {}
            }
        }
    }
    (evictions, ages)
}

/// `synchronize` (eviction_manager.go:413-440): the stats age of the met
/// threshold and one eviction, under its signal.
#[tokio::test]
async fn a_pressure_eviction_is_counted_under_its_signal() {
    let before = eviction_metrics("pid.available");
    evict_once(false).await;
    let after = eviction_metrics("pid.available");
    assert_eq!((after.0 - before.0, after.1 - before.1), (1, 1));
}

/// `podEphemeralStorageLimitEviction` (eviction_manager.go:575) counts the
/// eviction and observes no stats age.
#[tokio::test]
async fn a_local_storage_eviction_is_counted_under_its_limit() {
    let before = eviction_metrics("ephemeralpodfs.limit");
    sync_pod_over_limit_by_etc_hosts(true).await;
    let after = eviction_metrics("ephemeralpodfs.limit");
    assert_eq!((after.0 - before.0, after.1 - before.1), (1, 0));
}

/// `metrics.SinceInSeconds(timeObserved.Time)` (eviction_manager.go:416): the
/// age runs from when the statistics were collected.
#[test]
fn the_stats_age_runs_from_the_observation_time() {
    let sum = || {
        prometheus::default_registry()
            .gather()
            .iter()
            .filter(|f| f.name() == "kubelet_eviction_stats_age_seconds")
            .flat_map(|f| f.get_metric())
            .filter(|m| {
                m.get_label()
                    .iter()
                    .any(|l| l.value() == "imagefs.available")
            })
            .map(|m| m.get_histogram().get_sample_sum())
            .sum::<f64>()
    };
    let before = sum();
    kubernetes_rs_kubelet::eviction::observe_eviction_stats_age(
        EvictionSignal::ImageFsAvailable,
        std::time::SystemTime::now() - Duration::from_secs(60),
    );
    assert!(sum() - before >= 60.0);
}

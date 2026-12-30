//! `MemoryPressureCondition`, `DiskPressureCondition` and
//! `PIDPressureCondition` (pkg/kubelet/nodestatus/setters.go): their reasons,
//! messages and the node event each status change records.

use kubernetes_rs_common::resources::{Event, Node};
use kubernetes_rs_cri::fake::FakeCri;
use kubernetes_rs_kubelet::eviction::{EvictionManager, EvictionSignal};
use kubernetes_rs_kubelet::kubelet::Kubelet;
use kubernetes_rs_storage::{build_key, Storage, StorageBackend};
use std::sync::Arc;

fn condition(node: &Node, kind: &str) -> (String, String, String) {
    let c = node
        .status
        .as_ref()
        .and_then(|s| s.conditions.as_ref())
        .and_then(|c| c.iter().find(|c| c.condition_type == kind))
        .unwrap_or_else(|| panic!("no {kind} condition"));
    (
        c.status.clone(),
        c.reason.clone().unwrap_or_default(),
        c.message.clone().unwrap_or_default(),
    )
}

fn owned(c: (&str, &str, &str)) -> (String, String, String) {
    (c.0.into(), c.1.into(), c.2.into())
}

#[test]
fn a_pressure_condition_changes_and_records_an_event_only_with_its_status() {
    let manager = EvictionManager::new();
    let mut node = Node::new("n");
    node.status = Some(Default::default());

    let events = manager.update_node_conditions(&mut node, &[]).unwrap();
    assert_eq!(
        events,
        [
            "NodeHasSufficientMemory",
            "NodeHasNoDiskPressure",
            "NodeHasSufficientPID"
        ]
    );
    for (kind, reason, message) in [
        (
            "MemoryPressure",
            "KubeletHasSufficientMemory",
            "kubelet has sufficient memory available",
        ),
        (
            "DiskPressure",
            "KubeletHasNoDiskPressure",
            "kubelet has no disk pressure",
        ),
        (
            "PIDPressure",
            "KubeletHasSufficientPID",
            "kubelet has sufficient PID available",
        ),
    ] {
        assert_eq!(condition(&node, kind), owned(("False", reason, message)));
    }

    assert!(manager
        .update_node_conditions(&mut node, &[])
        .unwrap()
        .is_empty());

    let all = [
        EvictionSignal::MemoryAvailable,
        EvictionSignal::NodeFsAvailable,
        EvictionSignal::PidAvailable,
    ];
    let events = manager.update_node_conditions(&mut node, &all).unwrap();
    assert_eq!(
        events,
        [
            "NodeHasInsufficientMemory",
            "NodeHasDiskPressure",
            "NodeHasInsufficientPID"
        ]
    );
    for (kind, reason, message) in [
        (
            "MemoryPressure",
            "KubeletHasInsufficientMemory",
            "kubelet has insufficient memory available",
        ),
        (
            "DiskPressure",
            "KubeletHasDiskPressure",
            "kubelet has disk pressure",
        ),
        (
            "PIDPressure",
            "KubeletHasInsufficientPID",
            "kubelet has insufficient PID available",
        ),
    ] {
        assert_eq!(condition(&node, kind), owned(("True", reason, message)));
    }
}

#[tokio::test]
#[serial_test::serial]
async fn a_node_status_update_records_the_pressure_events() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("fake-cri.sock");
    let _server = FakeCri::new().serve(&sock);
    std::env::set_var(
        "CONTAINER_RUNTIME_ENDPOINT",
        format!("unix://{}", sock.display()),
    );
    let storage = Arc::new(StorageBackend::new_memory());
    let kubelet = Kubelet::new(
        "node-test".into(),
        storage.clone(),
        10,
        dir.path().join("vols").display().to_string(),
        "10.96.0.10".into(),
        "cluster.local".into(),
        "bridge".into(),
        String::new(),
    )
    .await
    .unwrap();
    kubelet.register_node().await.unwrap();

    kubelet.update_node_status().await.unwrap();
    kubelet.update_node_status().await.unwrap();

    let node: Node = storage
        .get(&build_key("nodes", None, "node-test"))
        .await
        .unwrap();
    assert_eq!(condition(&node, "PIDPressure").1, "KubeletHasSufficientPID");
    // The recorder queues: let its sink write.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let events: Vec<Event> = storage.list("/registry/events/").await.unwrap();
    for reason in [
        "NodeHasSufficientMemory",
        "NodeHasNoDiskPressure",
        "NodeHasSufficientPID",
    ] {
        let recorded: Vec<_> = events.iter().filter(|e| e.reason == reason).collect();
        assert_eq!(recorded.len(), 1, "{reason}: {events:?}");
        assert_eq!(
            recorded[0].message,
            format!("Node node-test status is now: {reason}")
        );
    }
}

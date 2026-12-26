//! `TestNodeAllocatableForEnforcement`, `TestNodeAllocatableInputValidation`
//! and `TestGetCgroupConfig` (`node_container_manager_linux_test.go`), plus
//! the files `enforceNodeAllocatableCgroups` writes.

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kubernetes_rs_common::feature_gates::{reset_to_defaults, set_from_map};
use kubernetes_rs_common::quota::{parse_resource_list, ResourceList};
use kubernetes_rs_kubelet_runtime::cgroup_manager::CgroupManager;
use kubernetes_rs_kubelet_runtime::cgroup_name::CgroupName;
use kubernetes_rs_kubelet_runtime::cpuset::parse;
use kubernetes_rs_kubelet_runtime::node_container_manager::{
    node_allocatable_absolute, NodeAllocatableConfig, NodeContainerManager,
};
use serde_json::json;

const CONTROLLERS: &str = "cpuset cpu io memory hugetlb pids";

fn list(value: serde_json::Value) -> ResourceList {
    parse_resource_list(&serde_json::from_value(value).unwrap())
}

#[test]
fn allocatable_is_capacity_less_the_reservations() {
    let config = NodeAllocatableConfig {
        system_reserved: Some(list(json!({"cpu": "50m", "memory": "50Mi"}))),
        kube_reserved: Some(list(json!({"cpu": "100m", "memory": "100Mi"}))),
        ..Default::default()
    };
    let got = node_allocatable_absolute(&list(json!({"cpu": "10", "memory": "10Gi"})), &config);
    assert_eq!(got["cpu"].milli_value(), 9850);
    assert_eq!(got["memory"].value(), 10090 << 20);
    // More reserved than there is leaves nothing, not a negative amount.
    let got = node_allocatable_absolute(&list(json!({"memory": "1Mi"})), &config);
    assert_eq!(got["memory"].value(), 0);
}

#[test]
fn a_reservation_past_capacity_is_invalid() {
    let capacity = list(json!({"cpu": "10", "memory": "11Gi"}));
    let ok = list(json!({"cpu": "150m", "memory": "150Mi"}));
    NodeContainerManager::validate_node_allocatable(&capacity, &ok).unwrap();
    let over = list(json!({"memory": "22Gi"}));
    assert_eq!(
        NodeContainerManager::validate_node_allocatable(&capacity, &over).unwrap_err(),
        "invalid Node Allocatable configuration. Resource \"memory\" has a reservation of 22Gi but capacity of 11Gi. Expected capacity >= reservation."
    );
}

type Events = Arc<Mutex<Vec<(String, String, String)>>>;

fn cgroup(root: &Path, name: &str) {
    std::fs::create_dir_all(root.join(name)).unwrap();
    std::fs::write(root.join(name).join("cgroup.controllers"), CONTROLLERS).unwrap();
}

fn manager(root: &Path, config: NodeAllocatableConfig) -> (NodeContainerManager, Events) {
    std::fs::write(root.join("cgroup.controllers"), CONTROLLERS).unwrap();
    let events = Events::default();
    let recorded = events.clone();
    let manager = NodeContainerManager {
        cgroup_manager: CgroupManager::new(root, vec![2 << 20]).with_created_files(),
        cgroup_root: CgroupName(vec!["kubepods".into()]),
        cgroups_per_qos: true,
        config,
        internal_capacity: list(json!({"cpu": "4", "memory": "1Gi", "pid": "1000"})),
        all_cpus: parse("0-3").unwrap(),
        events: Arc::new(move |kind, reason, message| {
            recorded
                .lock()
                .unwrap()
                .push((kind.to_string(), reason.to_string(), message));
        }),
    };
    (manager, events)
}

fn read(root: &Path, file: &str) -> String {
    std::fs::read_to_string(root.join(file)).unwrap_or_else(|e| panic!("{file}: {e}"))
}

fn config(enforce: &[&str]) -> NodeAllocatableConfig {
    NodeAllocatableConfig {
        enforce_node_allocatable: enforce.iter().map(|k| k.to_string()).collect(),
        system_reserved: Some(list(json!({"cpu": "1", "memory": "256Mi"}))),
        system_reserved_cgroup: "/system.slice".into(),
        ..Default::default()
    }
}

async fn wait_for(events: &Events, count: usize) {
    for _ in 0..200 {
        if events.lock().unwrap().len() >= count {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("{:?}", events.lock().unwrap());
}

#[tokio::test]
#[serial_test::serial]
async fn the_pods_root_gets_allocatable_only_when_enforced() {
    for (enforce, memory) in [(&["pods"][..], "805306368"), (&["none"][..], "1073741824")] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        cgroup(root, "kubepods");
        let (manager, events) = manager(root, config(enforce));
        manager.enforce_node_allocatable_cgroups().unwrap();
        wait_for(&events, 1).await;
        assert_eq!(read(root, "kubepods/memory.max"), memory, "{enforce:?}");
        assert_eq!(read(root, "kubepods/pids.max"), "1000");
        assert_eq!(read(root, "kubepods/cpuset.cpus"), "0-3");
        assert_eq!(events.lock().unwrap()[0].1, "NodeAllocatableEnforced");
    }
}

#[tokio::test]
#[serial_test::serial]
async fn reserved_cgroups_are_limited() {
    set_from_map(&[("MemoryQoS".to_string(), true)]).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    cgroup(root, "kubepods");
    cgroup(root, "system.slice");
    let (first, _) = manager(root, config(&["system-reserved"]));
    first.enforce_node_allocatable_cgroups().unwrap();
    assert_eq!(read(root, "system.slice/memory.max"), "268435456");
    assert_eq!(read(root, "system.slice/memory.min"), "268435456");
    assert_eq!(read(root, "system.slice/cpu.weight"), "39");

    // Compressible enforcement leaves memory alone.
    std::fs::remove_file(root.join("system.slice/memory.max")).unwrap();
    let (compressible, _) = manager(root, config(&["system-reserved-compressible"]));
    compressible.enforce_node_allocatable_cgroups().unwrap();
    assert!(!root.join("system.slice/memory.max").exists());

    // The cgroup must exist, and the reservation must be given.
    let (unreserved, events) = manager(root, config(&["kube-reserved"]));
    let error = unreserved.enforce_node_allocatable_cgroups().unwrap_err();
    assert_eq!(
        error,
        "Failed to enforce Kube Reserved Cgroup Limits on \"\": \"\" cgroup is not configured properly"
    );
    assert!(events
        .lock()
        .unwrap()
        .iter()
        .any(|e| e.0 == "Warning" && e.1 == "FailedNodeAllocatableEnforcement"));
    reset_to_defaults();
}

#[test]
fn the_root_cgroup_is_created_once() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (manager, _) = manager(root, config(&["pods"]));
    manager.create_node_allocatable_cgroups().unwrap();
    assert_eq!(read(root, "kubepods/memory.max"), "805306368");
}

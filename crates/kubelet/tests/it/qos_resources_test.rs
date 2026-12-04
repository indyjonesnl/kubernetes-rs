//! QoS cgroup resource computation
//! (`pkg/kubelet/cm/qos_container_manager_linux.go`). `TestQoSContainerCgroup`
//! (`qos_container_manager_linux_test.go`) uses the same `activeTestPods`
//! fixture; the remaining cases pin the arithmetic of `setCPUCgroupConfig`,
//! `setMemoryReserve`, `retrySetMemoryReserve` and `setHugePagesConfig`.

use kubernetes_rs_common::quantity::Quantity;
use kubernetes_rs_common::quota::ResourceList;
use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_kubelet::cgroup_name::{CgroupName, QosContainersInfo};
use kubernetes_rs_kubelet::qos_resources::*;

const MI: i64 = 1 << 20;

fn pod(name: &str, resources: serde_json::Value) -> Pod {
    serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": name, "namespace": "test", "uid": name},
        "spec": {"containers": [{"name": "foo", "image": "busybox", "resources": resources}]},
    }))
    .unwrap()
}

/// `activeTestPods`.
fn active_test_pods() -> Vec<Pod> {
    vec![
        pod(
            "guaranteed-pod",
            serde_json::json!({
                "requests": {"memory": "128Mi", "cpu": "1"},
                "limits": {"memory": "128Mi", "cpu": "1"}}),
        ),
        pod(
            "burstable-pod-1",
            serde_json::json!({
                "requests": {"memory": "128Mi", "cpu": "1"},
                "limits": {"memory": "256Mi", "cpu": "2"}}),
        ),
        pod(
            "burstable-pod-2",
            serde_json::json!({"requests": {"memory": "256Mi", "cpu": "2"}}),
        ),
        pod("best-effort", serde_json::json!({})),
    ]
}

fn allocatable(memory: Option<&str>) -> ResourceList {
    let mut l = ResourceList::new();
    if let Some(m) = memory {
        l.insert("memory".into(), Quantity::parse(m).unwrap());
    }
    l
}

/// TestQoSContainerCgroup.
#[test]
fn qos_container_cgroup_memory_min() {
    let mut c = QosResourceConfigs::default();
    set_memory_qos(&mut c, &active_test_pods());
    let burstable_min = 384 * MI;
    let guaranteed_min = 128 * MI;
    assert_eq!(
        c.guaranteed.unified["memory.min"],
        (burstable_min + guaranteed_min).to_string()
    );
    assert_eq!(c.burstable.unified["memory.min"], burstable_min.to_string());
    assert!(c.best_effort.unified.is_empty());
}

#[test]
fn memory_qos_skips_zero_requests() {
    let mut c = QosResourceConfigs::default();
    set_memory_qos(&mut c, &[pod("be", serde_json::json!({}))]);
    assert!(c.guaranteed.unified.is_empty() && c.burstable.unified.is_empty());
}

#[test]
fn cpu_shares_best_effort_min_burstable_summed() {
    let mut c = QosResourceConfigs::default();
    set_cpu_cgroup_config(&mut c, &active_test_pods());
    assert_eq!(c.best_effort.cpu_shares, Some(2));
    // Burstable pods request 1 + 2 CPUs; the guaranteed pod is ignored.
    assert_eq!(c.burstable.cpu_shares, Some(3 * 1024));
    assert_eq!(c.guaranteed.cpu_shares, None);

    let mut c = QosResourceConfigs::default();
    set_cpu_cgroup_config(&mut c, &[]);
    assert_eq!(c.burstable.cpu_shares, Some(2));
}

#[test]
fn memory_reserve_applies_percent_of_higher_classes() {
    let pods = active_test_pods();
    let mut c = QosResourceConfigs::default();
    set_memory_reserve(&mut c, &pods, &allocatable(Some("1Gi")), 50);
    // burstable = 1Gi - 128Mi*50%; best effort = burstable - 384Mi*50%.
    assert_eq!(c.burstable.memory, Some(1024 * MI - 64 * MI));
    assert_eq!(c.best_effort.memory, Some(1024 * MI - 64 * MI - 192 * MI));
    assert_eq!(c.guaranteed.memory, None);
}

#[test]
fn memory_reserve_unknown_or_zero_allocatable_is_noop() {
    let pods = active_test_pods();
    for alloc in [allocatable(None), allocatable(Some("0"))] {
        let mut c = QosResourceConfigs::default();
        set_memory_reserve(&mut c, &pods, &alloc, 100);
        assert_eq!(c, QosResourceConfigs::default());
    }
}

#[test]
fn retry_raises_limit_to_usage_only_when_exceeded() {
    let info = QosContainersInfo::new(&CgroupName::parse_cgroupfs("/kubepods"));
    let mut c = QosResourceConfigs::default();
    c.burstable.memory = Some(100);
    c.best_effort.memory = Some(100);
    let burstable = info.burstable.clone();
    retry_set_memory_reserve::<()>(&mut c, &info, |n| {
        Ok(if *n == burstable { 150 } else { 50 })
    });
    assert_eq!(c.burstable.memory, Some(150));
    assert_eq!(c.best_effort.memory, Some(100));
    assert_eq!(c.guaranteed.memory, None);
}

#[test]
fn retry_stops_on_first_error() {
    let info = QosContainersInfo::new(&CgroupName::parse_cgroupfs("/kubepods"));
    let mut c = QosResourceConfigs::default();
    c.burstable.memory = Some(100);
    retry_set_memory_reserve(&mut c, &info, |_| Err::<i64, _>("boom"));
    assert_eq!(c.burstable.memory, Some(100));
}

#[test]
fn huge_pages_unbounded_for_every_qos_class() {
    let mut c = QosResourceConfigs::default();
    set_huge_pages_config(&mut c, &[2 * MI, 1 << 30]);
    for cfg in [&c.guaranteed, &c.burstable, &c.best_effort] {
        assert_eq!(cfg.huge_page_limit.len(), 2);
        assert_eq!(cfg.huge_page_limit[&(2 * MI)], 1 << 62);
        assert_eq!(cfg.huge_page_limit[&(1 << 30)], 1 << 62);
    }
}

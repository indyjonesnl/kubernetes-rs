//! QoS cgroup resource computation, a port of the pure parts of
//! `qosContainerManagerImpl` (`pkg/kubelet/cm/qos_container_manager_linux.go`):
//! `setCPUCgroupConfig` (:174), `getQoSMemoryRequests` (:207),
//! `setMemoryReserve` (:236), `retrySetMemoryReserve` (:265),
//! `setMemoryQoS` (:290), `setHugePagesUnbounded` (:152) and
//! `setHugePagesConfig` (:165).
//!
//! The cgroup manager I/O (`UpdateCgroups`, `MemoryUsage`, `HugePageSizes`)
//! stays with the caller: the inputs it would read (active pods, node
//! allocatable, current usage, huge page sizes) are parameters here.

use crate::cgroup_name::{CgroupName, QosContainersInfo};
use crate::cm_helpers::{milli_cpu_to_shares, ResourceConfig, CGROUP2_MEMORY_MIN, MIN_SHARES};
use kubernetes_rs_common::qos::{get_pod_qos, QoSClass};
use kubernetes_rs_common::quota::{pod_requests, ResourceList};
use kubernetes_rs_common::resources::Pod;

/// `int64(1 << 62)`: the "unbounded" hugetlb limit (:158).
pub const HUGE_PAGES_UNBOUNDED: i64 = 1 << 62;

/// The `map[v1.PodQOSClass]*CgroupConfig` of `UpdateCgroups`: one resource
/// config per QoS class cgroup.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct QosResourceConfigs {
    pub guaranteed: ResourceConfig,
    pub burstable: ResourceConfig,
    pub best_effort: ResourceConfig,
}

impl QosResourceConfigs {
    pub fn get_mut(&mut self, qos: QoSClass) -> &mut ResourceConfig {
        match qos {
            QoSClass::Guaranteed => &mut self.guaranteed,
            QoSClass::Burstable => &mut self.burstable,
            QoSClass::BestEffort => &mut self.best_effort,
        }
    }
}

/// `setHugePagesConfig` / `setHugePagesUnbounded` (:152-172): every QoS cgroup
/// gets an effectively unbounded limit for each supported huge page size
/// (`page_sizes` is the byte values of `libcontainercgroups.HugePageSizes()`).
pub fn set_huge_pages_config(configs: &mut QosResourceConfigs, page_sizes: &[i64]) {
    for cfg in [
        &mut configs.guaranteed,
        &mut configs.burstable,
        &mut configs.best_effort,
    ] {
        cfg.huge_page_limit = page_sizes
            .iter()
            .map(|s| (*s, HUGE_PAGES_UNBOUNDED))
            .collect();
    }
}

/// `setCPUCgroupConfig` (:174-205): BestEffort is pinned to `MinShares`,
/// Burstable gets shares for the summed CPU request of burstable pods.
/// Pod requests follow `PodRequests` (overhead and, with the
/// `PodLevelResources` gate, pod-level requests included).
pub fn set_cpu_cgroup_config(configs: &mut QosResourceConfigs, active_pods: &[Pod]) {
    let mut burstable_cpu_request: i64 = 0;
    for pod in active_pods {
        if get_pod_qos(pod) != QoSClass::Burstable {
            continue;
        }
        if let Some(q) = pod_requests(pod).get("cpu") {
            burstable_cpu_request += i64::try_from(q.milli_value()).unwrap_or(i64::MAX);
        }
    }
    configs.best_effort.cpu_shares = Some(MIN_SHARES);
    configs.burstable.cpu_shares = Some(milli_cpu_to_shares(burstable_cpu_request));
}

/// Summed memory requests per QoS class (`getQoSMemoryRequests`, :207-233).
/// BestEffort pods carry no requests and are not counted.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct QosMemoryRequests {
    pub guaranteed: i64,
    pub burstable: i64,
}

pub fn get_qos_memory_requests(active_pods: &[Pod]) -> QosMemoryRequests {
    let mut out = QosMemoryRequests::default();
    for pod in active_pods {
        let class = get_pod_qos(pod);
        if class == QoSClass::BestEffort {
            continue;
        }
        let request = pod_requests(pod)
            .get("memory")
            .map(|q| i64::try_from(q.value()).unwrap_or(i64::MAX))
            .unwrap_or(0);
        match class {
            QoSClass::Guaranteed => out.guaranteed += request,
            QoSClass::Burstable => out.burstable += request,
            QoSClass::BestEffort => {}
        }
    }
    out
}

/// `setMemoryReserve` (:236-263): limits Burstable and BestEffort memory so
/// `percent_reserve` of the higher classes' requests stays reserved for them.
/// Leaves the configs untouched when allocatable memory is unknown or zero
/// (standalone mode).
pub fn set_memory_reserve(
    configs: &mut QosResourceConfigs,
    active_pods: &[Pod],
    node_allocatable: &ResourceList,
    percent_reserve: i64,
) {
    let requests = get_qos_memory_requests(active_pods);
    let Some(allocatable) = node_allocatable.get("memory") else {
        return;
    };
    let allocatable = i64::try_from(allocatable.value()).unwrap_or(i64::MAX);
    if allocatable == 0 {
        return;
    }
    let burstable_limit = allocatable - (requests.guaranteed * percent_reserve / 100);
    let best_effort_limit = burstable_limit - (requests.burstable * percent_reserve / 100);
    configs.burstable.memory = Some(burstable_limit);
    configs.best_effort.memory = Some(best_effort_limit);
}

/// `retrySetMemoryReserve` (:265-288): raise a QoS memory limit to the
/// cgroup's current usage when usage already exceeds it. `usage` is
/// `cgroupManager.MemoryUsage(name)`; like upstream, the first error aborts
/// the whole pass.
pub fn retry_set_memory_reserve<E>(
    configs: &mut QosResourceConfigs,
    info: &QosContainersInfo,
    usage: impl Fn(&CgroupName) -> Result<i64, E>,
) {
    for (qos, name) in [
        (QoSClass::Guaranteed, &info.guaranteed),
        (QoSClass::Burstable, &info.burstable),
        (QoSClass::BestEffort, &info.best_effort),
    ] {
        let Ok(used) = usage(name) else {
            return;
        };
        let cfg = configs.get_mut(qos);
        if matches!(cfg.memory, Some(limit) if used > limit) {
            cfg.memory = Some(used);
        }
    }
}

/// `setMemoryQoS` (:290-314): `memory.min` for Burstable (sum of burstable
/// requests) and Guaranteed (guaranteed plus burstable requests).
pub fn set_memory_qos(configs: &mut QosResourceConfigs, active_pods: &[Pod]) {
    let requests = get_qos_memory_requests(active_pods);
    let burstable_min = requests.burstable;
    let guaranteed_min = requests.guaranteed + burstable_min;
    if burstable_min > 0 {
        configs
            .burstable
            .unified
            .insert(CGROUP2_MEMORY_MIN.to_string(), burstable_min.to_string());
    }
    if guaranteed_min > 0 {
        configs
            .guaranteed
            .unified
            .insert(CGROUP2_MEMORY_MIN.to_string(), guaranteed_min.to_string());
    }
}

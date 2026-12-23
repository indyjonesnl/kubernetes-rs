//! MemoryQoS (`memory.min` / `memory.high`) for containers, port of the
//! `enforceMemoryQoS` branch of `generateLinuxContainerResources`
//! (pkg/kubelet/kuberuntime/kuberuntime_container_linux.go:153-197,
//! release-1.35). The pod, QoS and reserved cgroups have no counterpart here
//! until the kubelet builds that hierarchy (#4865).

use std::collections::HashMap;

use kubernetes_rs_common::quantity::Quantity;
use kubernetes_rs_common::resources::Container;
use kubernetes_rs_cri::v1;

/// `cm.Cgroup2MemoryMin` / `cm.Cgroup2MemoryHigh` (cgroup_manager_linux.go:43-46).
const CGROUP2_MEMORY_MIN: &str = "memory.min";
const CGROUP2_MEMORY_HIGH: &str = "memory.high";

/// What the runtime manager holds for MemoryQoS. Present only while the gate
/// is on and the node is on cgroup v2.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MemoryQos {
    /// `memoryThrottlingFactor`.
    pub throttling_factor: f64,
    /// Memory of `GetNodeAllocatableAbsolute`, in bytes.
    pub node_allocatable_memory: i64,
    pub page_size: i64,
}

impl MemoryQos {
    /// `utilfeature.Enabled(MemoryQoS) && isCgroup2UnifiedMode()`
    /// (kuberuntime_container_linux.go:56-62, :252-256).
    pub fn detect(
        throttling_factor: f64,
        system_reserved: Option<&HashMap<String, String>>,
        kube_reserved: Option<&HashMap<String, String>>,
    ) -> Option<Self> {
        let gate = kubernetes_rs_common::feature_gates::gate_enabled("MemoryQoS").unwrap_or(false);
        if !gate || !crate::swap_util::is_cgroup2_unified_mode() {
            return None;
        }
        // SAFETY: `sysconf` reads a system constant and touches no memory.
        let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        Some(Self {
            throttling_factor,
            node_allocatable_memory: node_allocatable_memory(
                crate::qos_policy::machine_memory_capacity(),
                system_reserved,
                kube_reserved,
            ),
            page_size: i64::from(i32::try_from(page_size).unwrap_or(4096)),
        })
    }

    /// Add `memory.min` and `memory.high` for `container` to `lcr.unified`.
    pub fn configure(&self, lcr: &mut v1::LinuxContainerResources, container: &Container) {
        let resources = container.resources.as_ref();
        let request = memory_of(resources.and_then(|r| r.requests.as_ref()));
        let limit = memory_of(resources.and_then(|r| r.limits.as_ref()));
        if request != 0 {
            lcr.unified
                .insert(CGROUP2_MEMORY_MIN.to_string(), request.to_string());
        }
        // Equal request and limit is Guaranteed for memory: never throttled.
        if request == limit {
            return;
        }
        // Without a limit the node's allocatable memory stands in for it.
        let ceiling = if limit != 0 {
            limit
        } else {
            self.node_allocatable_memory
        };
        if ceiling <= 0 {
            return;
        }
        let throttled =
            (request as f64 + (ceiling as f64 - request as f64) * self.throttling_factor).floor();
        let page_size = self.page_size.max(1);
        let high = (throttled / page_size as f64) as i64 * page_size;
        if high != 0 && high > request {
            lcr.unified
                .insert(CGROUP2_MEMORY_HIGH.to_string(), high.to_string());
        }
    }
}

/// `getNodeAllocatableAbsoluteImpl` for memory
/// (node_container_manager_linux.go:251-266): capacity less the system and
/// kube reservations (not the eviction threshold), never negative.
fn node_allocatable_memory(
    capacity: i64,
    system_reserved: Option<&HashMap<String, String>>,
    kube_reserved: Option<&HashMap<String, String>>,
) -> i64 {
    (capacity - memory_of(system_reserved) - memory_of(kube_reserved)).max(0)
}

/// `ResourceList.Memory().Value()`: 0 when unset.
fn memory_of(list: Option<&HashMap<String, String>>) -> i64 {
    list.and_then(|m| m.get("memory"))
        .and_then(|q| Quantity::parse(q).ok())
        .map_or(0, |q| {
            q.value().clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    const MI: i64 = 1024 * 1024;
    const ALLOCATABLE: i64 = 1024 * MI;

    fn unified(requests: Option<&str>, limits: Option<&str>) -> HashMap<String, String> {
        let list = |v: Option<&str>| v.map(|v| serde_json::json!({ "memory": v }));
        let container: Container = serde_json::from_value(serde_json::json!({
            "name": "c",
            "image": "busybox",
            "resources": {"requests": list(requests), "limits": list(limits)}
        }))
        .unwrap();
        let mut lcr = v1::LinuxContainerResources::default();
        lcr.unified.insert("memory.swap.max".into(), "0".into());
        MemoryQos {
            throttling_factor: 0.9,
            node_allocatable_memory: ALLOCATABLE,
            page_size: 4096,
        }
        .configure(&mut lcr, &container);
        lcr.unified
    }

    fn high_of(ceiling: i64) -> String {
        let request = 128 * MI;
        let v = (request as f64 + (ceiling - request) as f64 * 0.9).floor();
        ((v / 4096.0) as i64 * 4096).to_string()
    }

    // `TestGenerateContainerConfigWithMemoryQoSEnforced`
    // (kuberuntime_container_linux_test.go:425): request 128Mi, limit 256Mi.
    #[test]
    fn request_below_the_limit_sets_min_and_high() {
        let got = unified(Some("128Mi"), Some("256Mi"));
        assert_eq!(got["memory.min"], (128 * MI).to_string());
        assert_eq!(got["memory.high"], high_of(256 * MI));
        assert_eq!(got["memory.swap.max"], "0", "other unified values stay");
    }

    // The same test's second case: no limit.
    #[test]
    fn without_a_limit_high_is_taken_from_node_allocatable() {
        let got = unified(Some("128Mi"), None);
        assert_eq!(got["memory.high"], high_of(ALLOCATABLE));
    }

    #[test]
    fn request_equal_to_the_limit_sets_only_min() {
        let got = unified(Some("128Mi"), Some("128Mi"));
        assert_eq!(got["memory.min"], (128 * MI).to_string());
        assert!(!got.contains_key("memory.high"));
    }

    #[test]
    fn no_memory_request_or_limit_sets_nothing() {
        let got = unified(None, None);
        assert_eq!(got.len(), 1, "{got:?}");
    }

    #[test]
    fn allocatable_is_capacity_less_the_reservations() {
        let reserved = |v: &str| HashMap::from([("memory".to_string(), v.to_string())]);
        let (system, kube) = (reserved("100Mi"), reserved("28Mi"));
        assert_eq!(
            node_allocatable_memory(ALLOCATABLE, Some(&system), Some(&kube)),
            ALLOCATABLE - 128 * MI
        );
        assert_eq!(node_allocatable_memory(MI, Some(&system), None), 0);
    }
}

//! The Node Allocatable cgroups of `containerManagerImpl`
//! (`pkg/kubelet/cm/node_container_manager_linux.go`): the pods' root cgroup
//! and the enforcement of `enforceNodeAllocatable`.
//!
//! `GetNodeAllocatableReservation` lives in the kubelet's `reservation`
//! module, next to the eviction thresholds it reads;
//! [`NodeContainerManager::validate_node_allocatable`] takes its result.
//! Nothing calls this module yet: the container manager and sync loop wiring
//! stay in #4865.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use kubernetes_rs_common::feature_gates::gate_enabled;
use kubernetes_rs_common::quantity::Quantity;
use kubernetes_rs_common::quota::ResourceList;
use kubernetes_rs_kubelet_core::cm_helpers::{
    huge_page_limits, milli_cpu_to_shares, CGROUP2_MEMORY_MIN,
};
use tracing::debug;

use crate::cgroup_manager::{CgroupConfig, CgroupManager};
use crate::cgroup_name::CgroupName;
use crate::cpuset::Cpuset;

/// `enforceNodeAllocatable` keys (`pkg/kubelet/types/constants.go`).
pub const ENFORCE_PODS: &str = "pods";
pub const ENFORCE_SYSTEM_RESERVED: &str = "system-reserved";
pub const ENFORCE_SYSTEM_RESERVED_COMPRESSIBLE: &str = "system-reserved-compressible";
pub const ENFORCE_KUBE_RESERVED: &str = "kube-reserved";
pub const ENFORCE_KUBE_RESERVED_COMPRESSIBLE: &str = "kube-reserved-compressible";

/// Event reasons (`pkg/kubelet/events/event.go`).
pub const NODE_ALLOCATABLE_ENFORCED: &str = "NodeAllocatableEnforced";
pub const FAILED_NODE_ALLOCATABLE_ENFORCEMENT: &str = "FailedNodeAllocatableEnforcement";

/// `pidlimit.PIDs`.
const PIDS: &str = "pid";
/// How long to wait before retrying the root cgroup update.
const RETRY_INTERVAL: Duration = Duration::from_secs(60);

/// Records a node event: type (`Normal`/`Warning`), reason, message.
pub type NodeEvents = Arc<dyn Fn(&str, &str, String) + Send + Sync>;

/// `NodeAllocatableConfig` (`cm/container_manager.go`).
#[derive(Debug, Clone, Default)]
pub struct NodeAllocatableConfig {
    pub enforce_node_allocatable: Vec<String>,
    pub system_reserved: Option<ResourceList>,
    pub kube_reserved: Option<ResourceList>,
    pub system_reserved_cgroup: String,
    pub kube_reserved_cgroup: String,
}

impl NodeAllocatableConfig {
    fn enforces(&self, key: &str) -> bool {
        self.enforce_node_allocatable.iter().any(|k| k == key)
    }
}

/// The node allocatable half of `containerManagerImpl`.
#[derive(Clone)]
pub struct NodeContainerManager {
    pub cgroup_manager: CgroupManager,
    pub cgroup_root: CgroupName,
    pub cgroups_per_qos: bool,
    pub config: NodeAllocatableConfig,
    /// The node capacity, `pid` included (`internalCapacity`).
    pub internal_capacity: ResourceList,
    /// The CPU manager's `GetAllCPUs`. Only the `none` policy exists, which
    /// makes nothing exclusively allocatable, so every cgroup gets them all.
    pub all_cpus: Cpuset,
    pub events: NodeEvents,
}

/// `getCgroupConfigInternal`: the limits for a resource list; `None` for a
/// nil one.
fn cgroup_config_internal(
    name: CgroupName,
    list: Option<&ResourceList>,
    compressible_only: bool,
) -> Option<CgroupConfig> {
    let list = list?;
    let mut config = CgroupConfig {
        name,
        ..Default::default()
    };
    let int64 = |v: i128| i64::try_from(v).unwrap_or(i64::MAX);
    if let Some(cpu) = list.get("cpu") {
        config.resources.cpu_shares = Some(milli_cpu_to_shares(int64(cpu.milli_value())));
    }
    if !compressible_only {
        config.resources.memory = list.get("memory").map(|q| int64(q.value()));
        config.pids_limit = list.get(PIDS).map(|q| int64(q.value()));
        config.resources.huge_page_limit = huge_page_limits(list);
    }
    Some(config)
}

/// `getNodeAllocatableAbsoluteImpl`: capacity less the two reservations,
/// never negative.
pub fn node_allocatable_absolute(
    capacity: &ResourceList,
    config: &NodeAllocatableConfig,
) -> ResourceList {
    capacity
        .iter()
        .map(|(name, quantity)| {
            let mut value = *quantity;
            for reserved in [&config.system_reserved, &config.kube_reserved]
                .into_iter()
                .filter_map(|r| r.as_ref()?.get(name))
            {
                value = value.sub(reserved).unwrap_or(value);
            }
            if value.is_negative() {
                value = Quantity::from_value(0, value.format());
            }
            (name.clone(), value)
        })
        .collect()
}

impl NodeContainerManager {
    /// The limits of the pods' root: allocatable when `pods` is enforced,
    /// else capacity. Set in either case, since the default CPU shares of a
    /// cgroup are low enough to starve the pods.
    fn root_config(&self) -> CgroupConfig {
        let allocatable;
        let limits = if self.cgroups_per_qos && self.config.enforces(ENFORCE_PODS) {
            allocatable = node_allocatable_absolute(&self.internal_capacity, &self.config);
            &allocatable
        } else {
            &self.internal_capacity
        };
        let mut config = cgroup_config_internal(self.cgroup_root.clone(), Some(limits), false)
            .unwrap_or_default();
        config.cpu_set = self.all_cpus.clone();
        config
    }

    /// `createNodeAllocatableCgroups`.
    pub fn create_node_allocatable_cgroups(&self) -> io::Result<()> {
        let config = self.root_config();
        if self.cgroup_manager.exists(&config.name) {
            return Ok(());
        }
        self.cgroup_manager.create(&config)
    }

    /// Updates the root cgroup until it takes. Lowering the memory limit under
    /// the pods' usage fails until eviction has made room.
    async fn enforce_root(&self) {
        let config = self.root_config();
        loop {
            match self.cgroup_manager.update(&config) {
                Ok(()) => {
                    (self.events)(
                        "Normal",
                        NODE_ALLOCATABLE_ENFORCED,
                        "Updated Node Allocatable limit across pods".to_string(),
                    );
                    return;
                }
                Err(e) => (self.events)(
                    "Warning",
                    FAILED_NODE_ALLOCATABLE_ENFORCEMENT,
                    format!(
                        "Failed to update Node Allocatable Limits {:?}: {e}",
                        self.cgroup_root.to_cgroupfs()
                    ),
                ),
            }
            tokio::time::sleep(RETRY_INTERVAL).await;
        }
    }

    /// `enforceNodeAllocatableCgroups`. The root update retries in the
    /// background; the reserved cgroups fail at once.
    pub fn enforce_node_allocatable_cgroups(&self) -> Result<(), String> {
        if self.cgroup_root != CgroupName::root() {
            let manager = self.clone();
            tokio::spawn(async move { manager.enforce_root().await });
        }
        let config = &self.config;
        let system = (&config.system_reserved_cgroup, &config.system_reserved);
        let kube = (&config.kube_reserved_cgroup, &config.kube_reserved);
        for (key, (cgroup, reserved), compressible_only, what, updated) in [
            (
                ENFORCE_SYSTEM_RESERVED,
                system,
                false,
                "System Reserved",
                "system reserved",
            ),
            (
                ENFORCE_KUBE_RESERVED,
                kube,
                false,
                "Kube Reserved",
                "kube reserved",
            ),
            (
                ENFORCE_SYSTEM_RESERVED_COMPRESSIBLE,
                system,
                true,
                "System Reserved Compressible",
                "system reserved",
            ),
            (
                ENFORCE_KUBE_RESERVED_COMPRESSIBLE,
                kube,
                true,
                "Kube Reserved Compressible",
                "kube reserved",
            ),
        ] {
            if !config.enforces(key) {
                continue;
            }
            debug!("Enforcing {updated} on cgroup {cgroup}");
            if let Err(e) =
                self.enforce_existing_cgroup(cgroup, reserved.as_ref(), compressible_only)
            {
                let message = format!("Failed to enforce {what} Cgroup Limits on {cgroup:?}: {e}");
                (self.events)(
                    "Warning",
                    FAILED_NODE_ALLOCATABLE_ENFORCEMENT,
                    message.clone(),
                );
                return Err(message);
            }
            (self.events)(
                "Normal",
                NODE_ALLOCATABLE_ENFORCED,
                format!("Updated limits on {updated} cgroup {cgroup}"),
            );
        }
        Ok(())
    }

    /// `enforceExistingCgroup`: limit a cgroup the operator made.
    fn enforce_existing_cgroup(
        &self,
        cgroup: &str,
        reserved: Option<&ResourceList>,
        compressible_only: bool,
    ) -> Result<(), String> {
        let name = CgroupName::parse_cgroupfs(cgroup);
        let Some(mut config) = cgroup_config_internal(name, reserved, compressible_only) else {
            return Err(format!("{cgroup:?} cgroup is not configured properly"));
        };
        config.cpu_set = self.all_cpus.clone();
        if gate_enabled("MemoryQoS").unwrap_or(false) {
            if let Some(memory) = config.resources.memory {
                config
                    .resources
                    .unified
                    .insert(CGROUP2_MEMORY_MIN.to_string(), memory.to_string());
            }
        }
        self.cgroup_manager
            .validate(&config.name)
            .and_then(|()| self.cgroup_manager.update(&config))
            .map_err(|e| e.to_string())
    }

    /// `validateNodeAllocatable`: no resource may be reserved past its
    /// capacity.
    pub fn validate_node_allocatable(
        capacity: &ResourceList,
        reservation: &ResourceList,
    ) -> Result<(), String> {
        let errors: Vec<String> = reservation
            .iter()
            .filter_map(|(name, reserved)| {
                let capacity = capacity
                    .get(name)
                    .copied()
                    .unwrap_or_else(|| Quantity::from_value(0, reserved.format()));
                capacity.sub(reserved)?.is_negative().then(|| {
                    format!(
                        "Resource {name:?} has a reservation of {} but capacity of {}. Expected capacity >= reservation.",
                        reserved.canonical_string(),
                        capacity.canonical_string()
                    )
                })
            })
            .collect();
        if errors.is_empty() {
            return Ok(());
        }
        Err(format!(
            "invalid Node Allocatable configuration. {}",
            errors.join(" ")
        ))
    }
}

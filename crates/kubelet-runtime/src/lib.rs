//! The CRI runtime and what it stands on (volumes, the volume manager, images,
//! eviction, lifecycle and configuration), split out of `kubernetes-rs-kubelet`
//! so that editing the sync loop or the server does not rebuild them.

pub mod allocation {
    pub mod actuation;
    pub mod manager;
    pub mod resize_metrics;
    pub mod resize_status;
    pub mod state;
}
pub mod cgroup_manager;
pub mod cgroup_name;
pub mod config;
pub mod container_log_manager;
pub mod cpuset;
pub mod credentialprovider;
pub mod credentialprovider_plugin;
pub mod cri_runtime;
pub mod eviction;
pub mod flowcontrol;
pub mod hugepages;
pub mod image_gc;
pub mod image_manager;
pub mod labels;
pub mod legacy_logs;
pub mod lifecycle;
pub mod lifecycle_predicate;
pub mod managed_hosts;
pub mod memory_qos;
pub mod node_container_manager;
pub mod node_ip;
pub mod pidlimit;
pub mod pod_util;
pub mod preemption;
pub mod qos_container_manager;
pub mod qos_policy;
pub mod reason_cache;
pub mod runtime_state;
pub mod server_metrics_endpoints;
pub mod started_metrics;
pub mod static_pods;
pub mod swap_util;
pub mod userns;
pub mod volume_manager;
pub mod volumes;

// The moved modules refer to these as `crate::<name>`.
use kubernetes_rs_kubelet_core::{
    downward_api, events, go_selinux, machine_info, pod_dirs, podcertificate, removeall, runtime,
    token_manager,
};
use kubernetes_rs_kubelet_volume::volume_plugins;

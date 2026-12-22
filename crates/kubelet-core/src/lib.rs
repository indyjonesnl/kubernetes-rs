//! Leaf modules of the kubelet (pod directories, events, tokens, pod certificates,
//! fsquota, machine info and the volume helpers), split out of `kubernetes-rs-kubelet`
//! so that editing the sync loop or the volume plugins does not rebuild them.

pub mod atomic_writer;
pub mod clustertrustbundle;
pub mod cm_helpers;
pub mod downward_api;
pub mod events;
#[cfg(target_os = "linux")]
pub mod fsquota;
pub mod go_selinux;
pub mod go_selinux_label;
pub mod machine_info;
pub mod pod_dirs;
pub mod podcertificate;
pub mod removeall;
pub mod runtime;
pub mod server_metrics;
pub mod token_manager;
pub mod volume_ownership;

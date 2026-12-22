//! Volume plugins (`pkg/volume`) and the volume manager's desired/actual state
//! of world caches, split out of `kubernetes-rs-kubelet` so that editing the
//! sync loop does not rebuild them.

pub mod volume_manager {
    pub mod cache;
}
pub mod volume_plugins;

// The moved modules refer to these leaf modules as `crate::<name>`.
#[cfg(target_os = "linux")]
use kubernetes_rs_kubelet_core::fsquota;
use kubernetes_rs_kubelet_core::{
    atomic_writer, clustertrustbundle, cm_helpers, downward_api, events, go_selinux,
    go_selinux_label, machine_info, pod_dirs, podcertificate, removeall, runtime, server_metrics,
    token_manager, volume_ownership,
};

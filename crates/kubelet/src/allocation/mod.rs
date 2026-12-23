//! Pod resource allocation (`pkg/kubelet/allocation`, release-1.35).

pub use kubernetes_rs_kubelet_runtime::allocation::{
    actuation, manager, resize_metrics, resize_status, state,
};
pub mod wiring;

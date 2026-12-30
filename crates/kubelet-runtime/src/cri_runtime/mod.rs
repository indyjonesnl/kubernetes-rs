//! CRI-backed kubelet runtime (in progress).
//!
//! This module is the replacement for the bollard-based [`crate::runtime`]: it
//! drives a CRI v1 runtime (containerd → crun) via the `kubernetes-rs-cri`
//! client instead of the Docker API. The migration lands incrementally —
//! [`translate`] (Pod → CRI config mapping) is the foundation; the
//! `ContainerRuntime`-equivalent lifecycle methods build on it in later steps.

pub mod container_resources;
pub mod env_file;
pub mod host_policy;
pub mod image_volume_metrics;
pub mod probe;
pub mod probe_dialer;
mod probe_http;
pub mod runtime;
pub mod service_lister;
pub mod status;
pub mod translate;

pub use runtime::{CriContainerRuntime, CriRuntimeError, ProbeState, ProbedPod, RuntimePodStats};

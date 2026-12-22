//! Unit tests of `kubelet-core` modules.
#![allow(non_snake_case)]
mod atomic_writer;
mod clustertrustbundle;
mod downward_api;
mod events;
mod go_selinux;
mod go_selinux_label;
mod pod_dirs;
mod removeall;
mod server_metrics;
mod token_manager;
mod volume_ownership;

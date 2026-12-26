//! Single integration-test binary for this crate (one link step; add a test as `tests/it/<name>.rs` plus a `mod` line).
#![allow(non_snake_case)]
mod controller_history;
mod controller_ref_manager;
mod daemonset;
mod daemonset_events;
mod daemonset_surge;
mod daemonset_util;
mod deployment;
mod deployment_claim;
mod deployment_events;
mod deployment_handle_err;
mod deployment_rollback;
mod deployment_sync;
mod deployment_util;
mod pod_control;
mod pod_handler_reads;
mod replicaset;
mod replicationcontroller;
mod replicationcontroller_claim;
mod service_account_alias;
mod stateful_set_compatibility;
mod stateful_set_utils;
mod statefulset;
mod statefulset_events;
mod statefulset_pvc_retention;
mod statefulset_run;

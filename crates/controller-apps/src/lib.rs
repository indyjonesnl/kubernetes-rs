//! Workload (apps) controllers: Deployment, ReplicaSet, ReplicationController, DaemonSet and StatefulSet with their shared helpers (ref manager, controller history, pod control).
//! Split out of `kubernetes-rs-controller-manager` (#5473); the controller-manager re-exports each
//! module under its old path, so existing `controllers::<name>` paths keep working.

pub mod controller_history;
pub mod controller_ref_manager;
pub mod daemonset;
mod daemonset_events;
mod daemonset_surge;
pub mod daemonset_util;
pub mod deployment;
mod deployment_events;
mod deployment_informers;
mod deployment_recreate;
mod deployment_rollback;
mod deployment_sync;
pub mod deployment_util;
pub mod pod_control;
pub mod replicaset;
pub mod replicaset_metrics;
pub mod replicationcontroller;
pub mod stateful_set_revisions;
pub mod stateful_set_utils;
pub mod statefulset;
mod statefulset_events;

//! Node lifecycle and eviction controllers: node lifecycle (zones, queues, metrics), node IPAM, taint eviction, device-taint eviction, pod garbage collection and resource claims.
//! Split out of `kubernetes-rs-controller-manager` (#5473); the controller-manager re-exports each
//! module under its old path, so existing `controllers::<name>` paths keep working.

pub mod cidrset_metrics;
pub mod device_taint_eviction;
pub mod device_taint_eviction_metrics;
pub mod node;
mod node_events;
pub mod node_ipam;
pub mod node_lifecycle_metrics;
pub mod node_lifecycle_queue;
pub mod node_lifecycle_zone;
pub mod podgc;
pub mod podgc_metrics;
pub mod resourceclaim;
pub mod taint_eviction;
pub mod taint_eviction_timed_workers;
pub mod typed_workqueue;

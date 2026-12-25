//! Endpoints, EndpointSlice and EndpointSlice mirroring controllers and their trackers.
//! Split out of `kubernetes-rs-controller-manager` (#5473); the controller-manager re-exports each
//! module under its old path, so existing `controllers::<name>` paths keep working.

pub mod address_type;
pub mod endpoints;
pub mod endpoints_tracker;
pub mod endpointslice;
pub mod endpointslice_tracker;
pub mod endpointslicemirroring;
mod events;
pub mod pod_endpoints;
pub mod repack;
pub mod slice_reconciler;
pub mod topology_cache;
pub mod trafficdist;
pub mod trigger_time_tracker;

//! Single integration-test binary for this crate (one link step; add a test as `tests/it/<name>.rs` plus a `mod` line).
#![allow(non_snake_case)]
mod address_types;
mod endpoints;
mod endpoints_run;
mod endpoints_tracker;
mod endpointslice;
mod endpointslice_tracker;
mod events;
mod mirroring_controller;
mod mirroring_reconciler;
mod pod_endpoints;
mod pod_to_endpoint;
mod repack;
mod slice_reconciler;
mod topology;
mod trigger_time_tracker;

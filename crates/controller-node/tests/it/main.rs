//! Single integration-test binary for this crate (one link step; add a test as `tests/it/<name>.rs` plus a `mod` line).
#![allow(non_snake_case)]
mod cidrset_metrics;
mod device_taint_eviction;
mod node;
mod node_events;
mod node_ipam;
mod node_lifecycle_queue;
mod node_lifecycle_zone;
mod node_run;
mod podgc;
mod taint_eviction;
mod taint_eviction_timed_workers;
mod typed_workqueue;

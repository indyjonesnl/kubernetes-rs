//! Single integration-test binary for this crate (one link step; add a test as `tests/it/<name>.rs` plus a `mod` line).
#![allow(non_snake_case)]
mod pv_binder;
mod pv_hostpath_provisioner;
mod pv_metrics;
mod pv_recycler;
mod pv_sync_period;
mod volume_expansion;

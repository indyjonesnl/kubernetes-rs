//! Single integration-test binary for this crate (one link step; add a test as `tests/it/<name>.rs` plus a `mod` line).
#![allow(non_snake_case)]
mod csi_attacher;
mod csi_capacity;
mod csi_provisioner;
mod csi_snapshot_finalizer;
mod csi_topology;
mod pv_protection;
mod pvc_protection;
mod vac_protection;

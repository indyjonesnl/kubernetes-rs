//! The fake CSI driver is shared with `kubernetes-rs-kubelet-volume`'s tests.

#[path = "../../../kubelet-volume/tests/it/csi_fake.rs"]
mod shared;
pub use shared::*;

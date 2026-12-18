//! CSI storage controllers: external provisioner, attacher, resizer, snapshotter, capacity and topology, plus the PV/PVC/VAC protection controllers.
//! Split out of `kubernetes-rs-controller-manager` (#5473); the controller-manager re-exports each
//! module under its old path, so existing `controllers::<name>` paths keep working.

pub mod csi_attacher;
pub mod csi_capacity;
pub mod csi_capacity_metrics;
pub mod csi_capacity_refresh;
pub mod csi_provisioner;
pub mod csi_resizer;
pub mod csi_topology;
pub mod pv_protection;
pub mod pvc_protection;
pub mod vac_protection;
pub mod volume_snapshot;

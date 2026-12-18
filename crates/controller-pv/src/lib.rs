//! PV controllers: persistent-volume binder, recycler and volume expansion
//! Split out of `kubernetes-rs-controller-manager` (#5473); the controller-manager re-exports each
//! module under its old path, so existing `controllers::<name>` paths keep working.

pub mod pv_binder;
pub mod pv_recycler;
pub mod volume_expansion;

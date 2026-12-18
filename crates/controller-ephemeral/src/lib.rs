//! Ephemeral-volume and SELinux-warning controllers
//! Split out of `kubernetes-rs-controller-manager` (#5473); the controller-manager re-exports each
//! module under its old path, so existing `controllers::<name>` paths keep working.

pub mod ephemeral_volume;
pub mod ephemeral_volume_metrics;
pub mod selinux_warning;

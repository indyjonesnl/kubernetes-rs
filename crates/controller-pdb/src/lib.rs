//! PodDisruptionBudget and stale-pod-disruption controllers
//! Split out of `kubernetes-rs-controller-manager` (#5473); the controller-manager re-exports each
//! module under its old path, so existing `controllers::<name>` paths keep working.

pub mod pod_disruption_budget;

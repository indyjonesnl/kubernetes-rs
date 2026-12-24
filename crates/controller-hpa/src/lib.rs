//! HPA controllers: horizontal pod autoscaler, metrics client, behaviors and replica calculator
//! Split out of `kubernetes-rs-controller-manager` (#5473); the controller-manager re-exports each
//! module under its old path, so existing `controllers::<name>` paths keep working.

pub mod hpa;
pub mod hpa_behavior;
mod hpa_events;
pub mod hpa_metrics_client;
mod hpa_monitor;
pub mod hpa_pod_grouping;
pub mod hpa_replica_calculator;
mod hpa_selector;

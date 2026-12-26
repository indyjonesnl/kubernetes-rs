//! Batch workload controllers: Job and CronJob.
//! Split out of `kubernetes-rs-controller-manager` (#5473); the controller-manager re-exports each
//! module under its old path, so existing `controllers::<name>` paths keep working.

pub mod cronjob;
mod cronjob_metrics;
pub mod job;
mod job_metrics;
mod pod_failure_policy;

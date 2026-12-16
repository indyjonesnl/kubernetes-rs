//! Apps, batch, autoscaling and policy resource handlers of the kubernetes-rs api-server: Deployment, ReplicaSet, StatefulSet, DaemonSet, ControllerRevision, Job, CronJob, HorizontalPodAutoscaler and PodDisruptionBudget.
//! Split out of `kubernetes-rs-api-server` (#5497); the api-server re-exports each module as `handlers::<name>`,
//! so existing paths keep working.

pub mod controllerrevision;
pub mod cronjob;
pub mod daemonset;
pub mod deployment;
pub mod horizontalpodautoscaler;
pub mod job;
pub mod poddisruptionbudget;
pub mod registry;
pub mod replicaset;
pub mod routes;
pub mod statefulset;
pub mod watches;

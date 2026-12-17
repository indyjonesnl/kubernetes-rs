//! Helpers shared by the kubernetes-rs controllers: expectations, the controller utilities, the pod informer (and the
//! job-tracking finalizer it reads), the storage-backed list/watch adapter and the bootstrap-secret helpers.
//!
//! Split out of `kubernetes-rs-controller-manager` so the controller groups can become crates of their own.
//! `controller-core` stays the small crate the api-server also links; this one needs `kubernetes-rs-client`.

pub mod bootstrap_secret_util;
pub mod controller_helpers;
pub mod controller_utils;
pub mod expectations;
pub mod job_tracking;
pub mod name_collision_double;
pub mod pod_creation;
pub mod pod_informer;
pub mod quota_admission_double;
pub mod status_subresource_double;
pub mod storage_list_watch;
pub mod test_support;
pub mod uid_precondition_double;

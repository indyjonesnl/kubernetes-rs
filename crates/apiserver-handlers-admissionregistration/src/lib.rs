//! admissionregistration.k8s.io resource handlers of the kubernetes-rs api-server: ValidatingWebhookConfiguration,
//! MutatingWebhookConfiguration, ValidatingAdmissionPolicy (+ binding, v1beta1) and MutatingAdmissionPolicy (+ binding).
//! Split out of `kubernetes-rs-api-server` (#5497) as the first resource-group crate; the api-server re-exports each
//! module as `handlers::<name>`, so existing paths keep working.

pub mod admission_webhook;
pub mod mutating_admission_policy;
pub mod registry;
pub mod routes;
pub mod validating_admission_policy;
pub mod validating_admission_policy_v1beta1;

//! Authn/authz and PKI handlers: rbac, authentication, authorization(+review), certificates, clustertrustbundle(+v1alpha1), podcertificaterequest.
//! Split out of `kubernetes-rs-api-server` (#5497); the api-server re-exports each module as `handlers::<name>`,
//! so existing paths keep working.

pub mod authentication;
pub mod authorization;
pub mod authorization_review;
pub mod certificates;
pub mod clustertrustbundle;
pub mod clustertrustbundle_v1alpha1;
pub mod podcertificaterequest;
pub mod rbac;
pub mod registry;
mod review_admission;
pub mod routes;
pub mod watches;

//! Core-group config and identity handlers: configmap, secret, serviceaccount, namespace, componentstatus, event.
//! Split out of `kubernetes-rs-apiserver-handlers-core-misc` (#5497); that crate re-exports every module,
//! so existing paths keep working.

pub mod componentstatus;
pub mod configmap;
pub mod event;
pub mod namespace;
pub mod secret;
pub mod service_account;
pub mod watches;

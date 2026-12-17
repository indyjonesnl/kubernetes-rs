//! Core-group network handlers: service, endpoints, endpointslice (+ the discovery registry slice).
//! Split out of `kubernetes-rs-apiserver-handlers-core-misc` (#5497); that crate re-exports every module,
//! so existing paths keep working.

pub mod endpoints;
pub mod endpointslice;
pub mod registry;
pub mod service;
pub mod watches;

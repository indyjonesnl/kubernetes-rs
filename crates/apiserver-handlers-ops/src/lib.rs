//! Operational handlers: the flowcontrol API handlers, /metrics and the health endpoints.
//! Split out of `kubernetes-rs-api-server` (#5497); the api-server re-exports each module as `handlers::<name>`,
//! so existing paths keep working.

pub mod flowcontrol;
pub mod health;
pub mod metrics;
pub mod routes;

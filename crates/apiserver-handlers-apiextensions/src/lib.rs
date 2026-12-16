//! API extension handlers: crd, custom_resource, apiservice, ratcheting, custom_metrics, external_metrics, metric_selectors.
//! Split out of `kubernetes-rs-api-server` (#5497); the api-server re-exports each module as `handlers::<name>`,
//! so existing paths keep working.

pub mod apiservice;
pub mod crd;
pub mod custom_metrics;
pub mod custom_resource;
pub mod external_metrics;
pub mod metric_selectors;
pub mod ratcheting;
pub mod registry;
pub mod routes;
pub mod watches;

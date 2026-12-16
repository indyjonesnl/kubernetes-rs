//! The api-server aggregator layer: APIService proxying (`aggregator`, `aggregator_mux`, `upgrade_aware`),
//! aggregated discovery and the OpenAPI v2/v3 aggregators. Split out of `kubernetes-rs-api-server` (#5497); the
//! api-server re-exports each module at its old path, so existing `kubernetes_rs_api_server::<module>` paths keep working.
//! The modules call each other, so they move together.

pub mod aggregated_discovery;
pub mod aggregator;
pub mod aggregator_mux;
pub mod apiservice_registration;
pub mod openapi_aggregator;
pub mod openapiv3_aggregator;
pub mod upgrade_aware;

//! Lower layer of the kubernetes-rs api-server: auth, audit, flow control, watch cache and the other
//! modules that do not depend on `ApiServerState`. Split out of `kubernetes-rs-api-server` so an edit to a
//! handler no longer recompiles them (#5497). `kubernetes-rs-api-server` re-exports every module, so
//! existing `kubernetes_rs_api_server::<module>` paths keep working.

pub mod abac;
pub mod apiserver_identity;
pub mod apiserver_request_metrics;
pub mod audit;
pub mod audit_metrics;
#[cfg(test)]
mod audit_panic_tests;
pub mod authorization_config;
pub mod authorization_config_metrics;
pub mod authorization_match_conditions;
pub mod authorization_metrics;
pub mod authorization_reload;
pub mod authorization_webhook;
pub mod authorization_webhook_metrics;
pub mod authorizer;
pub mod cache_metrics;
pub mod cache_watcher;
pub mod deprecation;
pub mod dynamic_certificates;
pub mod egress_http;
pub mod egress_selector;
pub mod flow_control;
pub mod flow_control_conc_alloc;
pub mod flow_control_debug;
pub mod flow_control_integrator;
pub mod flow_control_metrics;
pub mod flow_control_queueset;
pub mod list_options;
pub mod list_revision;
pub mod node_graph_populator;
pub mod node_restriction;
pub mod patch;
pub mod post_start_hooks;
pub mod pre_shutdown_hooks;
pub mod request_scope;
pub mod response;
pub mod served_rest_mapper;
pub mod shared_informer_factory;
pub mod token_webhook;
pub mod watch_cache;

pub use kubernetes_rs_apiserver_registry as registry;
pub mod x509_metrics;

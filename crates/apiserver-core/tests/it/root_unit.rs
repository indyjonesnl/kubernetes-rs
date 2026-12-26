//! Unit tests moved out of `src/` so the lib is not compiled a second time as a test target.
#![allow(non_snake_case)]
mod apiserver_identity;
mod apiserver_request_metrics;
mod audit_impersonation;
mod audit_metrics;
mod audit_request_object;
mod authorization_config;
mod authorization_config_metrics;
mod authorization_metrics;
mod authorizer;
mod cache_watcher;
mod deprecation;
mod deprecation__warnings;
mod dynamic_certificates;
mod egress_http;
mod egress_selector;
mod flow_control_conc_alloc;
mod flow_control_integrator;
mod flow_control_metrics;
mod flow_control_queueset;
mod post_start_hooks;
mod request_info_impersonation;
mod watch_cache;

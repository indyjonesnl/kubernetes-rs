//! Middle layer of the kubernetes-rs api-server: request filters, authentication, encryption, OpenAPI and the
//! other modules that depend on `apiserver-core` but not on `ApiServerState`. Split out of
//! `kubernetes-rs-api-server` so an edit to a handler no longer recompiles them (#5497). The api-server
//! re-exports every module, so existing `kubernetes_rs_api_server::<module>` paths keep working.

pub mod audit_format;
pub mod audit_truncate;
pub mod audit_webhook;
pub mod authentication_config;
pub mod authentication_config_metrics;
pub mod authentication_reload;
pub mod authorization_filter;
pub mod autoregister;
pub mod baggage;
pub mod bootstrap_token_authenticator;
pub mod crd_openapi;
pub mod crdregistration;
pub mod debug_socket;
pub mod encryption_config;
pub mod encryption_config_metrics;
pub mod encryption_kms;
pub mod encryption_reload;
pub mod flow_control_filter;
pub mod flow_control_object_count;
pub mod flow_control_stats_poller;
pub mod flow_control_watch_tracker;
pub mod flow_control_work_estimator;
pub mod gnostic;
mod jose_jwk;
pub mod kmsv1;
pub mod kmsv2;
pub mod konnectivity;
pub mod kube_openapi;
pub mod legacy_token_tracking;
pub mod lifecycle;
pub mod max_in_flight_filter;
pub mod negotiated_error;
pub mod oidc_authenticator;
pub mod oidc_metrics;
pub mod openapi;
pub mod openapiconv;
pub mod peer_cert_acceptor;
pub mod request_header_authentication;
pub mod request_timeout;
pub mod storage_readiness_hook;
pub mod streaming;
pub mod trace_provider;
pub mod tracing_config;
pub mod watch_websocket;
pub mod watcher_bookmark;
pub mod webhook_transport;

pub use kubernetes_rs_apiserver_core::{
    apiserver_request_metrics, audit, audit_metrics, authorization_config, authorization_webhook,
    cache_watcher, dynamic_certificates, egress_http, egress_selector, flow_control,
    flow_control_metrics, flow_control_queueset, list_options, post_start_hooks, request_scope,
};
pub use kubernetes_rs_apiserver_registry as registry;

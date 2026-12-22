//! Unit tests moved out of `src/` so the lib is not compiled a second time as a test target.
#![allow(non_snake_case)]
mod audit_format;
mod audit_log_batch;
mod audit_truncate;
mod audit_webhook;
mod audit_webhook_egress;
mod debug_socket;
mod flow_control;
mod flow_control_filter;
mod flow_control_object_count;
mod flow_control_stats_poller;
mod flow_control_watch_tracker;
mod flow_control_work_estimator;
mod gnostic;
mod kube_openapi;
mod max_in_flight;
mod openapi;
mod openapiconv;
mod request_header_authentication;
mod request_timeout;
mod storage_readiness_hook;
mod streaming;
mod watcher_bookmark;

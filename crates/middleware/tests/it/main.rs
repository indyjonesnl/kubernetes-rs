//! Single integration-test binary for this crate.
//!
//! Cargo compiles and links every `tests/*.rs` as its own binary, each one
//! statically linking this crate plus its dependency graph. Keeping the tests
//! as modules of one target collapses those links into one.
//!
//! Add a new test file as `tests/it/<name>.rs` plus a `mod <name>;` line
//! below. A stray `tests/<name>.rs` still compiles -- it just silently
//! reintroduces a separate binary, which is what this layout avoids.
mod auth_unauthorized_status;
mod authentication_metrics_test;
mod authentication_metrics_wiring;
mod body_limit_mw;
mod component_timeout;
mod controllerrevision_request_decode;
mod cors_filter;
mod filter_latency;
mod gzip_response;
mod healthz_handler;
mod hsts_filter;
mod http_logging_chain;
mod legacy_token_observations;
mod lifecycle_filters;
mod lifecycle_signals;
mod mw_unit;
mod retry_after_filter;
mod secure_serving;
mod upstream_golden;
mod warning_request_recorder;

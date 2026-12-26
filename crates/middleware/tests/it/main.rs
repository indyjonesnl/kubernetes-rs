//! Single integration-test binary for this crate.
//!
//! Cargo compiles and links every `tests/*.rs` as its own binary, each one
//! statically linking this crate plus its dependency graph. Keeping the tests
//! as modules of one target collapses those links into one.
//!
//! Add a new test file as `tests/it/<name>.rs` plus a `mod <name>;` line
//! below. A stray `tests/<name>.rs` still compiles -- it just silently
//! reintroduces a separate binary, which is what this layout avoids.
mod anonymous_auth_disabled;
mod audiences_filter;
mod auth_unauthorized_status;
mod authentication_metrics_client_cert_expiration;
mod authentication_metrics_test;
mod authentication_metrics_wiring;
mod body_limit_mw;
mod component_timeout;
mod controllerrevision_request_decode;
mod cors_filter;
mod error_negotiation_cbor;
mod filter_latency;
mod gzip_response;
mod healthz_handler;
mod hsts_filter;
mod http2_connection_close;
mod http_logging_chain;
mod http_server_limits;
mod impersonation_constrained;
mod impersonation_legacy;
mod large_response_negotiation;
mod legacy_token_observations;
mod lifecycle_filters;
mod lifecycle_signals;
mod loopback_token_order;
mod mw_unit;
mod pretty_response;
mod retry_after_filter;
mod secure_serving;
mod secure_serving_sni_ip;
mod table_printer_meta;
mod table_printer_pod;
mod table_printers_core;
mod token_auth_file;
mod transform_created;
mod upstream_golden;
mod warning_request_recorder;
mod x509_cert_uid;
mod yaml_response;

/// Serializes the tests that read or flip the process-global
/// `UnauthenticatedHTTP2DOSMitigation` gate (read per request, like upstream).
pub(crate) static HTTP2_DOS_GATE: std::sync::Mutex<()> = std::sync::Mutex::new(());
mod protobuf_roundtrip_fuzz;

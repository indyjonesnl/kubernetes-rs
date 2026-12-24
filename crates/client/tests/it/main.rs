//! Single integration-test binary for this crate.
//!
//! Cargo compiles and links every `tests/*.rs` as its own binary, each one
//! statically linking this crate plus its dependency graph. Keeping the tests
//! as modules of one target collapses those links into one.
//!
//! Add a new test file as `tests/it/<name>.rs` plus a `mod <name>;` line
//! below. A stray `tests/<name>.rs` still compiles -- it just silently
//! reintroduces a separate binary, which is what this layout avoids.
mod cert_rotation_test;
mod compression_test;
mod config_test;
mod content_negotiation_test;
mod csaupgrade;
mod delta_fifo_test;
mod dynamic_test;
mod events_test;
mod exec_credential;
mod exec_credential_cache;
mod exec_credential_mtls;
mod exec_credential_roundtrip;
mod get_not_found_test;
mod http_retry;
mod index_test;
mod kubeconfig_credentials_test;
mod kubeconfig_loading;
mod list_envelope_test;
mod metadata_test;
mod oracle_watch;
mod pager_test;
mod process_batch_test;
mod protobuf_envelope_test;
mod proxy_url_test;
mod real_fifo_test;
mod reflector_consumer_test;
mod reflector_live_test;
mod reflector_test;
mod register_node_insecure_https_test;
mod rest_metrics_test;
mod resync_test;
mod retry_watcher_test;
mod synctrack_test;
mod tls_server_name_test;
mod token_file_test;
mod token_source_test;
mod urlbackoff_test;
mod user_agent_test;
mod warnings_test;
mod watch_list_test;
mod watch_test;
mod watch_until_test;
mod with_retry_http_test;
mod with_retry_test;

//! Single integration-test binary for this crate.
//!
//! Cargo compiles and links every `tests/*.rs` as its own binary, each one
//! statically linking this crate plus its dependency graph. Keeping the tests
//! as modules of one target collapses those links into one.
//!
//! Add a new test file as `tests/it/<name>.rs` plus a `mod <name>;` line
//! below. A stray `tests/<name>.rs` still compiles -- it just silently
//! reintroduces a separate binary, which is what this layout avoids.
mod bounded_frequency_runner;
mod categorize_endpoints;
mod configz_registry;
mod conformance_network_dns;
mod conformance_network_endpointslices_dns_headless;
mod conformance_network_hostport_protocols;
mod conformance_network_services_proxy;
mod conntrack_cleanup;
mod conntrack_netlink;
mod conntrack_sysctl;
mod endpoints_change_tracker;
mod endpointslice_cache_test;
mod health_check_sync;
mod init_only;
mod kubeproxy_config;
mod linebuffer_test;
mod local_detector_wiring;
mod localdetector;
mod masquerade_bit;
mod metrics_encoding;
mod node_ips;
mod node_net_cni_routes;
mod nodeport_addresses_test;
mod proxier_rules;
mod proxy_health_handlers;
mod proxy_reject;
mod sctp_rules;
mod serve_metrics_handlers;
mod service_change_tracker_test;
mod write_config_to;

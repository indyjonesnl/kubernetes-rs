//! Single integration-test binary for this crate.
//!
//! Cargo compiles and links every `tests/*.rs` as its own binary, each
//! one statically linking this crate plus the whole dependency graph. At
//! this crate's test count that made a one-line edit to `src/` pay for
//! that many link steps before a single test could run. Keeping the tests
//! as modules of one target collapses those into one link.
//!
//! Add a new test file as `tests/it/<name>.rs` plus a `mod <name>;` line
//! below. A stray `tests/<name>.rs` still compiles -- it just silently
//! reintroduces a separate binary, which is what this layout avoids.
mod apparmor_admission;
mod cas_retry_create_container_error_test;
mod cas_retry_heartbeat_test;
mod cas_retry_init_container_test;
mod cas_retry_pod_status_test;
mod cli_config_flags;
mod cli_flags;
mod client_split;
mod cni_only_networking;
mod completed_never_pod;
mod conformance_node_container_restart_policy;
mod conformance_node_ephemeral_containers;
mod conformance_node_exec_logs_downward;
mod conformance_node_image_volume;
mod conformance_node_pod_admission;
mod conformance_node_pod_level_resources;
mod conformance_node_pod_lifecycle;
mod conformance_node_pod_resize;
mod conformance_node_privileged;
mod conformance_node_probes_init_containers;
mod conformance_node_probes_sidecar;
mod conformance_node_runtime_lifecycle;
mod conformance_node_runtimeclass;
mod conformance_node_runtimeclass_extended;
mod conformance_node_secrets;
mod conformance_node_security_context;
mod conformance_node_termination_message_non_root;
mod conformance_node_variable_expansion;
mod conformance_storage_configmap_secret_projected;
mod conformance_storage_downwardapi_secrets_namespace;
mod conformance_storage_emptydir_hostpath;
mod container_log_manager;
mod coverage_qos;
mod created_container_restart;
mod cri_stats_provider;
mod cri_translate_e2e;
mod csi_fake;
mod declared_features;
mod device_wiring;
mod devicemanager_endpoint;
mod devicemanager_manager;
mod devicemanager_server;
mod dirs_unit;
mod dra_plugin_test;
mod ephemeral_containers_test;
mod etc_hosts_hostaliases_test;
mod eviction_notifier;
mod eviction_test;
mod flag_word_separators;
mod graceful_shutdown_wiring;
mod hosts_file_test;
mod image_pull_records;
mod image_pull_startup;
mod init_container_restart_test;
mod init_containers_test;
mod kubelet_bootstrap_loadclientconfig_test;
mod kubelet_bootstrap_test;
mod kubelet_cert_manager;
mod kubelet_csr_request_test;
mod kubelet_lifecycle_test;
mod kubelet_predicates_test;
mod lock_file;
#[cfg(target_os = "linux")]
mod network_util;
mod node_pressure_conditions;
mod node_registration_preserves_spec;
mod node_startup_latency;
mod node_stats;
mod nodeshutdown;
mod nodeshutdown_dbus;
mod oom_watcher;
mod oracle_allocation;
mod oracle_containerstatus;
mod oracle_nodealloc;
mod oracle_podconditions;
mod oracle_podips;
mod oracle_podphase;
mod oracle_podresize;
mod oracle_podstatus;
mod pluginmanager_unit;
mod pod_cidr_wiring;
mod pod_count_metrics;
mod pod_features_admission;
mod pod_overhead_test;
mod pod_startup_latency;
mod pod_worker_start_duration;
mod podresources_test;
mod pods_endpoint_test;
mod qos_policy;
mod readiness_probe_lifecycle;
mod reservation_test;
mod restart_count_wrap_test;
mod root_unit;
mod runtime_prestop_exit_test;
mod sandbox_condition;
mod sandbox_lookup_isolation;
mod sandbox_observation;
mod seccomp_default;
mod server_extended_test;
mod server_log_metrics;
mod server_stats_volume_unit;
mod server_volume_stats_metrics;
mod sidecar_containers_test;
mod static_pod_defaults_test;
mod static_pod_mirror_uid_test;
mod static_pods_test;
mod status_idempotency_test;
mod swap_wire_test;
mod sync_stack_budget;
mod termination_message_cap;
mod vol_unix_unit;
mod volume_plugins_unit;
mod volume_world;
mod watchdog_test;

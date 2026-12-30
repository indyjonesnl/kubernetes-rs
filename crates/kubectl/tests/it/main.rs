//! Single integration-test binary for this crate.
//!
//! Cargo compiles and links every `tests/*.rs` as its own binary, each one
//! statically linking this crate plus its dependency graph. Keeping the tests
//! as modules of one target collapses those links into one.
//!
//! Add a new test file as `tests/it/<name>.rs` plus a `mod <name>;` line
//! below. A stray `tests/<name>.rs` still compiles -- it just silently
//! reintroduces a separate binary, which is what this layout avoids.

/// The `kubectl` binary without a discovery cache. The default cache under
/// `$HOME` is keyed by host and port, and an ephemeral port reused from
/// another test's fake server would serve that server's discovery.
fn kubectl() -> std::process::Command {
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_kubectl"));
    // Nothing can be created below a device, so nothing is read back either.
    command.env("KUBECACHEDIR", "/dev/null");
    command
}

/// Every test runs the binary through [`kubectl`], or gives it a cache of its
/// own with `--cache-dir`.
#[test]
fn no_test_runs_the_binary_with_the_default_cache() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/it");
    let direct = concat!("env!(\"CARGO_BIN_EXE", "_kubectl\")");
    let offenders: Vec<_> = walkdir::WalkDir::new(dir)
        .into_iter()
        .map(|entry| entry.unwrap().into_path())
        .filter(|path| path.is_file() && !path.ends_with("main.rs"))
        .filter(|path| {
            let source = std::fs::read_to_string(path).unwrap();
            source.contains(direct) && !source.contains("--cache-dir")
        })
        .collect();
    assert!(
        offenders.is_empty(),
        "use crate::kubectl() or --cache-dir: {offenders:?}"
    );
}

mod annotate_wiring;
mod api_resources_flags;
mod api_versions;
mod apply_delete_source_errors;
mod apply_patch;
mod apply_prune;
mod apply_server_side;
mod apply_tests;
mod apply_validation;
mod attach_target;
mod auth_access_list;
mod auth_reconcile;
mod auth_tests;
mod autoscale_builder;
#[cfg(unix)]
mod broken_pipe;
mod certificate;
mod check_err;
mod cluster_info_dump;
mod cluster_info_services;
mod command_headers;
mod command_tests;
mod config_flags_tests;
mod config_modify;
mod config_set;
mod config_set_credentials;
mod config_set_properties;
mod config_view;
mod convert_kustomize;
mod cp_file_spec;
mod cp_retries;
mod create_deployment;
mod create_edit;
mod create_filename;
mod create_generator_flags;
mod create_ingress;
mod create_job_from;
mod create_namespace_enforcement;
mod create_pdb;
mod create_quota;
mod create_role;
mod create_rolebinding;
mod create_server_errors;
mod create_service_clusterip;
mod create_subcommand_flags;
mod create_token;
mod create_validation;
mod debug_attach;
mod debug_copy;
mod debug_custom;
mod debug_targets;
mod delete_dry_run;
mod delete_file;
mod delete_filenames;
mod delete_raw_interactive;
mod delete_wait;
mod describe_builder;
mod describe_core_a;
mod describe_events_tests;
mod describe_network;
mod describe_rbac_hpa;
mod describe_storage;
mod describe_tests;
mod describe_wiring;
mod describe_workloads;
mod diff_patch;
mod diff_prune;
mod discovery_errors;
mod drain_tests;
mod edit_command;
mod edit_editor_tests;
mod edit_last_applied;
mod events_command;
mod exec_attach_portforward_tests;
mod exec_filenames;
mod exec_websocket;
mod explain_args;
mod explain_openapiv2;
mod expose_builder;
mod filename_param;
mod get_category_all;
mod get_chunked_watch;
mod get_custom_columns;
mod get_filename;
mod get_generic_list;
mod get_ignore_not_found;
mod get_label_columns;
mod get_managed_fields;
mod get_multiple_names;
mod get_raw_subresource;
mod get_watch_events;
mod get_watch_name;
mod get_watch_printers;
mod get_watch_table;
mod go_filepath;
mod go_template;
mod info_commands_tests;
mod kc_unit;
mod kuberc;
mod kustomize_components;
mod kustomize_flags;
mod kustomize_generators;
mod kustomize_names;
mod kustomize_namespace;
mod kustomize_patches;
mod kustomize_replacements;
mod kustomize_yaml;
mod label_wiring;
mod logs_tests;
mod mock_client_example;
mod openapi_mock;
mod options;
mod pair_builder;
mod patch_wiring;
mod plugin_binary;
mod plugin_completion;
mod plugin_handler;
mod port_forward_address;
mod port_forward_target;
mod printers;
mod proxy_listen;
mod proxy_streaming;
mod proxy_transport;
mod proxy_upgrade;
mod proxy_www;
mod record_create;
mod record_edit;
mod replace_wiring;
mod rollout_builder;
mod rollout_builder_status;
mod rollout_controller_revision;
mod rollout_status_flags;
mod rollout_status_tests;
mod run_expose;
mod scale_patch_label_tests;
mod scale_wiring;
mod set_builder;
mod set_env_builder;
mod set_env_from;
mod set_record;
mod taint_selection;
mod terminal;
mod top_selectors;
mod top_tests;
mod verbosity;
mod version_command;
mod view_last_applied;
mod wait_filenames;
mod wait_tests;
mod wait_watch;
mod warnings_as_errors;
mod yaml_printers;

//! Single integration-test binary for this crate (one link step instead of one per file; see
//! `kubernetes-rs-common`'s `tests/it/main.rs`). Add a test as `tests/it/<name>.rs` plus a `mod <name>;` line.
mod cel_checker_shadow;
mod cel_crd_cost;
mod cel_crd_cost_goldens;
mod cel_ext_runtime;
mod cel_ext_sets;
mod cel_format;
mod cel_list_type;
mod cel_lists;
mod cel_mutation_types;
mod cel_net;
mod cel_openapi_resolver;
mod cel_output_types;
mod cel_policy_types;
mod cel_quantity;
mod cel_quantity_big;
mod cel_regex_lib;
mod cel_schema_types;
mod cel_schema_values;
mod cel_semver;
mod cel_struct_literals_test;
mod cel_two_var;
mod cel_typed_env;
mod cel_unit;
mod cel_urls;
mod oracle_crdratchet;
mod oracle_crdvalidate;

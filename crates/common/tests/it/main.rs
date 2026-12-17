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
mod authz_rbac_node;
mod cel_checker_shadow;
mod cel_crd_cost;
mod cel_crd_cost_goldens;
mod cel_ext_runtime;
mod cel_format;
mod cel_list_type;
mod cel_lists;
mod cel_mutation_types;
mod cel_net;
mod cel_openapi_resolver;
mod cel_output_types;
mod cel_policy_types;
mod cel_quantity;
mod cel_schema_types;
mod cel_schema_values;
mod cel_semver;
mod cel_struct_literals_test;
mod cel_typed_env;
mod cel_urls;
mod common_unit;
mod crd_jsonschemaprops_roundtrip_test;
mod decode_parity;
mod defaults_hostpath;
mod defaults_sa_token;
mod defaults_token_request;
mod fuzz_roundtrip_jsonproto_test;
mod intorstring_lossy_type_guard;
mod ipaddress_test;
mod k8s_openapi_parity;
mod list_empty_items_invariant_test;
mod local_gates;
mod managed_fields_roundtrip_test;
mod metrics_wire_shape_test;
mod null_field_deserialization_test;
mod qos_pod_class;
mod quantity_decode_test;
mod quantity_normalization_test;
mod quantity_wire_canonical_test;
mod query_bool_guard;
mod rbac_rule_allows;
mod roundtrip_apps_v1;
mod roundtrip_batch;
mod roundtrip_core_v1;
mod roundtrip_networking;
mod roundtrip_rbac_storage;
mod sa_external_tokens_test;
mod secret_data_roundtrip_test;
mod servicecidr_test;
mod storage_value_cbc;
mod storage_value_transformer;
mod wire_field_shape_guard;

mod cel_ext_sets;
mod cel_regex_lib;
mod field_selector_escape;
mod oracle_authznode;
mod oracle_crdratchet;
mod oracle_crdvalidate;
mod oracle_selectable_fields;
mod oracle_selectors;
mod wait_backoff;

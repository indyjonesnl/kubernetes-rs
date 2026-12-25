//! Single integration-test binary for this crate.
//!
//! Cargo compiles and links every `tests/*.rs` as its own binary, each one
//! statically linking this crate plus its dependency graph. Keeping the tests
//! as modules of one target collapses those links into one.
//!
//! Add a new test file as `tests/it/<name>.rs` plus a `mod <name>;` line
//! below. A stray `tests/<name>.rs` still compiles -- it just silently
//! reintroduces a separate binary, which is what this layout avoids.
mod admissionregistration_mutating_policy;
mod authorization_selector_attributes;
mod conformance_affinity_proto_test;
mod conformance_configmap_envfrom_prefixes_test;
mod conformance_container_status_allocated_proto_test;
mod conformance_dra_proto_test;
mod conformance_duration_proto_test;
mod conformance_envvar_valuefrom_proto_test;
mod conformance_events_microtime_test;
mod conformance_inline_asymmetry_sweep_test;
mod conformance_intorstring_proto_test;
mod conformance_jobspec_proto_test;
mod conformance_podspec_newer_proto_test;
mod conformance_quantity_proto_test;
mod conformance_rawextension_proto_test;
mod conformance_secret_data_proto_test;
mod conformance_status_conditions_proto_test;
mod conformance_volume_localobjectref_proto_test;
mod controllerrevision_decode;
mod crd_items_roundtrip;
mod decode_errors;
mod decoder_overflow;
mod empty_pointer_strings;
mod flowcontrol_wire;
mod go_zero_field_emission;
mod ingress_inline_and_apigroup;
mod list_kinds_registered;
mod objectmeta_self_link;
mod oracle_protoenvelope;
mod plain_zero_scalars;
mod plain_zero_scalars_models;
mod plain_zero_scalars_table;
mod podcertificaterequest_wire;
mod scalar_decoders;
mod tokenrequest_roundtrip;
mod upstream_testdata_present;

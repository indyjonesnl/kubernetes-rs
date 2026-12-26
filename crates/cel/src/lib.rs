//! The CEL engine of kubernetes-rs: the evaluator, the Kubernetes CEL library (lists, sets, regex, urls, ip/cidr,
//! quantity, semver, format, authorizer), cost estimation, the per-use-case environments (admission, CRD validation,
//! authentication, authorization, DRA) and the OpenAPI schema validator that runs CEL rules.
//!
//! Split out of `kubernetes-rs-common` so the crates that never evaluate CEL (the node components, `kubectl`,
//! storage, the client) neither rebuild on a CEL change nor compile the `cel` crate.

pub mod cel;
pub mod cel_authn;
pub mod cel_authz;
pub mod cel_authz_library;
pub mod cel_checker_shadow;
mod cel_conversions;
pub mod cel_cost;
pub mod cel_crd_cost;
pub mod cel_dra;
pub mod cel_dra_decls;
pub mod cel_env;
pub mod cel_ext_sets;
pub mod cel_format;
pub mod cel_k8s_libs;
pub mod cel_list_types;
pub mod cel_lists;
pub mod cel_metrics;
pub mod cel_mutation_types;
pub mod cel_net;
pub mod cel_openapi_resolver;
mod cel_optional_lists;
pub mod cel_policy_types;
pub mod cel_regex;
mod cel_regex_fold;
pub mod cel_schema_types;
pub mod cel_semver;
mod cel_string_format;
pub mod cel_struct;
mod cel_two_var;
mod cel_unstructured;
pub mod cel_urls;
pub mod cel_versions;
mod go_parse_float;
pub mod openapi_validate;
mod quantity_dec;

pub use cel::{CELContext, CELEvaluator};

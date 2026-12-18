//! API-machinery meta validation and the structural-schema validators that sit on it.
//!
//! These are the pieces of `kubernetes-rs-validation` that the CRD structural-schema code (defaulting, pruning,
//! `ObjectMeta` coercion) needs, split out so a crate that only defaults custom resources
//! (`kubernetes-rs-admission-webhook`) no longer pulls in every per-resource validator.
//! `kubernetes_rs_validation` re-exports all three modules, so existing paths keep working.
//!
//! - [`metav1`]: `k8s.io/apimachinery/pkg/apis/meta/v1/validation` (the part that needs the resource types).
//! - [`objectmeta`]: `k8s.io/apimachinery/pkg/api/validation/objectmeta.go` and `generic.go`.
//! - [`structural`]: the validators on top of `kubernetes_rs_common::structural`
//!   (`apiextensions-apiserver/pkg/apiserver/schema/*`).

pub mod metav1;
pub mod objectmeta;
pub mod structural;

pub use kubernetes_rs_validation_base::{field, go_regexp, gomail};

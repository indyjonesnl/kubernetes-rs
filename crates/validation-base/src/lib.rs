//! Validation primitives with no dependency on the resource types.
//!
//! These are the pieces of `k8s.io/apimachinery/pkg/util/validation` and
//! `.../apis/meta/v1/validation` that every other validator (and the types
//! themselves) builds on. They live in their own crate so the resource types
//! and the per-resource validators in `kubernetes-rs-common` no longer form a
//! cycle. `kubernetes_rs_common::validation` re-exports them, so existing paths
//! keep working.

pub mod field;
pub mod go_regexp;
pub mod gomail;
pub mod ip;
pub mod metav1;
pub mod node_labels;
pub mod objectmeta;
pub mod sloppy;

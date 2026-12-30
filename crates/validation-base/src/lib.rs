//! Validation primitives with no dependency on the resource types.
//!
//! These are the pieces of `k8s.io/apimachinery/pkg/util/validation` and
//! `.../apis/meta/v1/validation` that every other validator (and the types
//! themselves) builds on. They live in their own crate so the resource types
//! and the per-resource validators (`kubernetes-rs-validation`) no longer form a
//! cycle. `kubernetes_rs_validation` re-exports them, so existing paths keep working.

pub mod field;
pub mod go_regexp;
pub mod gomail;
pub mod ip;
pub mod isprint;
pub mod metav1;
pub mod node_labels;
pub mod objectmeta;
pub mod pod_log_options;
pub mod resourceversion;
pub mod sloppy;

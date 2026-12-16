//! ClusterIP / NodePort allocators (`pkg/registry/core/service/{ipallocator,portallocator,allocator}`), split out of
//! `kubernetes-rs-apiserver-registry` (#5497). They depend on nothing in the registry, so the registry, the
//! endpoints layer and the Service strategy all use them without a cycle, and editing the registry no longer
//! rebuilds them.

pub mod alloc;
pub mod allocator;
pub mod ipallocator;
pub mod ipranges;
pub mod portallocator;

/// `errors.NewInternalError(err)` (apimachinery/pkg/api/errors/errors.go:387); the same 3-line helper as
/// `kubernetes_rs_apiserver_registry::rest::internal_error`, kept local so this crate does not depend on the registry.
pub(crate) fn internal_error(msg: impl std::fmt::Display) -> kubernetes_rs_common::Error {
    kubernetes_rs_common::Error::Internal(format!("Internal error occurred: {msg}"))
}

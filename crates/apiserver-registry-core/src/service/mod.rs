//! The Service registry — ports of `pkg/registry/core/service` (strategy),
//! its `storage` (the Store hooks), `allocator` and `portallocator`.

// The allocators live in their own crate (#5497); re-exported so `core::service::{alloc, ...}` paths keep working.
pub use kubernetes_rs_apiserver_service_alloc::{
    alloc, allocator, ipallocator, ipranges, portallocator,
};
pub mod storage;
pub mod strategy;

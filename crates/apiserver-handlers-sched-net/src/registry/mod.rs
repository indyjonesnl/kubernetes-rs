//! Registry slices owned by this handler group (moved out of `kubernetes-rs-apiserver-registry`, #5497):
//! only these handlers use them, so an edit here no longer rebuilds the shared registry crate.

pub mod coordination;
pub mod node;
pub mod resource;
pub mod scheduling;

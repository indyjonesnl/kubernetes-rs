//! The base types every Kubernetes resource is built from: `ObjectMeta`, `TypeMeta`, `Status`, the list types,
//! `Quantity`, the serde helpers and the delete-options types. Split out of `kubernetes-rs-common` (#5473) so that
//! the resource types and everything above them compile without the validators, authorizers and CEL code that
//! share a crate with them. `kubernetes-rs-common` re-exports each module under its old path.

pub mod deletion;
pub mod quantity;
pub mod serde_helpers;
pub mod types;

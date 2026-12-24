//! Leaf helpers split out of `kubernetes-rs-api-server` so that the registry
//! and the handlers can both depend on them without depending on each other
//! (the `registry -> handlers` back-edge that kept the api-server a single
//! compilation unit). Upstream layering: `pkg/apis/*/v1/defaults.go` and the
//! CRD validation live below `pkg/registry`.
//!
//! This crate must never depend on `kubernetes-rs-api-server`.

pub mod cel_validation;
pub mod defaults;
pub mod filtering;
pub mod group_defaults;
pub mod validation;

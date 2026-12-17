//! The structural-schema types live in [`kubernetes_rs_common::structural`] (the field manager and the CRD OpenAPI builder need
//! them, and they sit below the validators); this module re-exports them and adds the validators that need
//! `validation::objectmeta` and the rest of the validators.

pub use kubernetes_rs_common::structural::*;

pub mod defaulting;
pub mod listtype;
pub mod objectmeta;
pub mod prune;
pub mod prunenulls;

//! Single integration-test binary for this crate (one link step; add a test as `tests/it/<name>.rs` plus a `mod` line).
#![allow(non_snake_case)]
mod metav1;
mod objectmeta;
mod structural;
mod structural_defaulting;
mod structural_listtype;
mod structural_objectmeta;
mod structural_prune;
mod structural_prunenulls;
mod unit_metav1;
mod unit_objectmeta;

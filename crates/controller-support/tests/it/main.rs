//! Single integration-test binary for this crate (one link step; add a test as `tests/it/<name>.rs` plus a `mod` line).
#![allow(non_snake_case)]
mod controller_utils;
mod expectations;
mod job_tracking;
mod pod_creation;
mod pod_informer;

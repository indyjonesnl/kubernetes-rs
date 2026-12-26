//! Single integration-test binary for this crate (one link step; add a test as `tests/it/<name>.rs` plus a `mod` line).
#![allow(non_snake_case)]
mod garbage_collector;
mod gc_aggregated;
mod gc_api;
mod gc_api_mode_watch;
mod gc_discovery;
mod namespace;
mod resource_quota;
mod storage_version_migrator;

//! Single integration-test binary for this crate.
//!
//! Cargo compiles and links every `tests/*.rs` as its own binary, each one
//! statically linking this crate plus its dependency graph. Keeping the tests
//! as modules of one target collapses those links into one.
//!
//! Add a new test file as `tests/it/<name>.rs` plus a `mod <name>;` line
//! below. A stray `tests/<name>.rs` still compiles -- it just silently
//! reintroduces a separate binary, which is what this layout avoids.
mod apply_direct_backend_fieldmanager;
mod continue_token_test;
mod etcd_encryption_test;
mod etcd_list_paginated;
mod etcd_prefix_clean;
mod etcd_prefix_live;
mod etcd_unix_socket;
mod event_bus_integration;
mod patch_status_direct_backend;
mod patch_strategic_merge_direct_backend;
mod prepare_key_test;
mod readiness_check_test;
mod rhino_bus_test;
mod rhino_bus_ttl_test;
mod rhino_busy_contention_test;
mod rhino_encryption_test;
mod stor_unit;
mod storage_codec_test;
mod storage_media_type_backend_test;
mod strategic_merge_applier_reachable;
mod update_status_test;

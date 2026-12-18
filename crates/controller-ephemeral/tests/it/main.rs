//! Single integration-test binary for this crate (one link step; add a test as `tests/it/<name>.rs` plus a `mod` line).
#![allow(non_snake_case)]
mod ephemeral_volume;
mod selinux_warning;
mod selinux_warning_cache;
mod selinux_warning_events;
mod selinux_warning_metrics;
mod selinux_warning_translator;

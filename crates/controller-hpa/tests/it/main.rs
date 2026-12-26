//! Single integration-test binary for this crate (one link step; add a test as `tests/it/<name>.rs` plus a `mod` line).
#![allow(non_snake_case)]
mod hpa;
mod hpa_behavior;
mod hpa_conditions;
mod hpa_events;
mod hpa_metrics_client;
mod hpa_monitor;
mod hpa_pod_grouping;
mod hpa_replica_calculator;
mod pods;
mod scale;

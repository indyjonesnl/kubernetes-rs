//! Single integration-test binary for this crate.
//!
//! Cargo compiles and links every `tests/*.rs` as its own binary, each one
//! statically linking this crate plus its dependency graph. Keeping the tests
//! as modules of one target collapses those links into one.
//!
//! Add a new test file as `tests/it/<name>.rs` plus a `mod <name>;` line
//! below. A stray `tests/<name>.rs` still compiles -- it just silently
//! reintroduces a separate binary, which is what this layout avoids.
mod api_informers;
mod api_mode_test;
mod assumed_pod_delete;
mod cli_flags;
mod conformance_scheduling_node_affinity;
mod conformance_scheduling_predicates_affinity;
mod conformance_scheduling_preemption_conditions;
mod conformance_scheduling_priority_preemption_hostport;
mod coverage_affinity_taints;
mod coverage_topology_preempt_score;
mod dra_claim_feed;
mod dra_post_filter;
mod dra_taints;
mod extender;
mod extender_bind_preempt;
mod extender_cycle;
mod handler_latency;
mod handlers_sync;
mod healthz;
mod informer_startup;
mod metrics_resources;
mod oracle_preempt;
mod oracle_schedqueue;
mod oracle_scheduler;
mod parallelize;
mod post_filter_plugins;
mod predicates_test;
mod preempt_support;
mod preemption_test;
mod preemption_victim_identity_test;
mod profile_node_scoring;
mod profile_plugin_sets;
mod queue_plugins;
mod rbac_allowlist_test;
mod sched_unit;
mod scheduler_metrics;
mod scheduler_metrics_cache;
mod scheduler_metrics_plugins;
mod scheduler_metrics_queue;
mod scheduler_preemption_test;
mod scheduler_test;
mod scheduling_failure_condition;
mod score_plugins;
mod skip_pod_schedule;

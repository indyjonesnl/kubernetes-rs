//! Cases for the flags_node_lifecycle flag group.

use chrono::Duration;
use clap::Parser;
use kubernetes_rs_controller_manager::controllers::node::NodeController;
use kubernetes_rs_controller_manager::flags_node_lifecycle::NodeLifecycleFlags;
use kubernetes_rs_storage::MemoryStorage;
use std::sync::Arc;

#[derive(Parser)]
struct Wrap {
    #[command(flatten)]
    f: NodeLifecycleFlags,
}

fn parse(a: &[&str]) -> NodeLifecycleFlags {
    let mut v = vec!["cm"];
    v.extend(a);
    Wrap::try_parse_from(v).unwrap().f
}

#[test]
fn defaults_match_upstream() {
    let f = parse(&[]);
    assert_eq!(f, NodeLifecycleFlags::default());
    assert_eq!(f.node_startup_grace_period, Duration::seconds(60));
    assert_eq!(f.node_monitor_grace_period, Duration::seconds(50));
}

#[test]
fn overrides_parse() {
    let f = parse(&[
        "--node-monitor-grace-period=40s",
        "--node-startup-grace-period=2m",
    ]);
    assert_eq!(f.node_monitor_grace_period, Duration::seconds(40));
    assert_eq!(f.node_startup_grace_period, Duration::seconds(120));
}

#[test]
fn negative_durations_accepted_like_pflag() {
    let f = parse(&["--node-monitor-grace-period=-5s"]);
    assert_eq!(f.node_monitor_grace_period, Duration::seconds(-5));
}

#[test]
fn flags_are_applied_to_the_controller() {
    let f = parse(&[
        "--node-monitor-grace-period=40s",
        "--node-startup-grace-period=2m",
    ]);
    let c = NodeController::new(Arc::new(MemoryStorage::new()))
        .with_grace_periods(f.node_startup_grace_period, f.node_monitor_grace_period);
    assert_eq!(c.node_startup_grace_period, Duration::seconds(120));
    assert_eq!(c.node_monitor_grace_period, Duration::seconds(40));
}

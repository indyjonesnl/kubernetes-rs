//! Cases for the flags_node_lifecycle flag group.

use clap::Parser;
use kubernetes_rs_controller_manager::flags_node_lifecycle::NodeLifecycleFlags;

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
fn defaults_not_reported() {
    let f = parse(&[]);
    assert_eq!(f, NodeLifecycleFlags::default());
    assert!(f.given().is_empty());
}

#[test]
fn overrides_parse_and_are_reported() {
    let f = parse(&[
        "--node-monitor-grace-period=40s",
        "--node-startup-grace-period=2m",
    ]);
    assert_eq!(
        f.node_monitor_grace_period,
        std::time::Duration::from_secs(40)
    );
    assert_eq!(
        f.given(),
        vec!["--node-startup-grace-period", "--node-monitor-grace-period"]
    );
}

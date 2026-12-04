//! Cases for the flags_sync_period_volume flag group.

use clap::Parser;
use kubernetes_rs_controller_manager::flags_sync_period_volume::SyncPeriodVolumeFlags;

#[derive(Parser)]
struct Wrap {
    #[command(flatten)]
    f: SyncPeriodVolumeFlags,
}

fn parse(a: &[&str]) -> SyncPeriodVolumeFlags {
    let mut v = vec!["cm"];
    v.extend(a);
    Wrap::try_parse_from(v).unwrap().f
}

#[test]
fn defaults_not_reported() {
    let f = parse(&[]);
    assert_eq!(f, SyncPeriodVolumeFlags::default());
    assert!(f.given().is_empty());
}

#[test]
fn overrides_parse_and_are_reported() {
    let f = parse(&[
        "--namespace-sync-period=1m",
        "--enable-hostpath-provisioner",
        "--enable-dynamic-provisioning=false",
    ]);
    assert_eq!(f.namespace_sync_period, std::time::Duration::from_secs(60));
    assert_eq!(
        f.given(),
        vec![
            "--namespace-sync-period",
            "--enable-hostpath-provisioner",
            "--enable-dynamic-provisioning"
        ]
    );
}

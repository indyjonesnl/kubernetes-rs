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
    assert_eq!(f.namespace_sync_period, 60_000_000_000);
    // --enable-hostpath-provisioner is honoured, so it is not reported.
    assert!(f.enable_hostpath_provisioner);
    // --enable-dynamic-provisioning is honoured too.
    assert!(!f.enable_dynamic_provisioning);
    assert_eq!(f.given(), vec!["--namespace-sync-period"]);
}

/// pflag DurationVar uses time.ParseDuration, which accepts negative values;
/// upstream Validate() (namespacecontroller.go:53) does not reject them.
#[test]
fn negative_durations_are_accepted_like_go() {
    let f = parse(&[
        "--namespace-sync-period=-5s",
        "--pvclaimbinder-sync-period",
        "-1m",
    ]);
    assert_eq!(f.namespace_sync_period, -5_000_000_000);
    assert_eq!(f.pvclaimbinder_sync_period, -60_000_000_000);
    assert_eq!(
        f.given(),
        vec!["--namespace-sync-period", "--pvclaimbinder-sync-period"]
    );
}

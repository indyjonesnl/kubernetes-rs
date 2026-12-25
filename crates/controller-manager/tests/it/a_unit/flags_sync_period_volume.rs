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
    // --namespace-sync-period is honoured, so it is not reported.
    assert!(f.given().is_empty());
    assert_eq!(
        f.namespace_resync_period(),
        Some(std::time::Duration::from_secs(60))
    );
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
    // A negative informer resync period means no resync.
    assert_eq!(f.namespace_resync_period(), None);
    assert_eq!(
        f.pv_claim_binder_sync_period(),
        std::time::Duration::from_millis(1)
    );
}

#[test]
fn sync_periods_default_and_have_the_informer_floor() {
    let f = parse(&[]);
    assert_eq!(
        f.namespace_resync_period(),
        Some(std::time::Duration::from_secs(300))
    );
    assert_eq!(
        f.pv_claim_binder_sync_period(),
        std::time::Duration::from_secs(15)
    );
    // client-go raises a shorter informer resync to minimumResyncPeriod.
    assert_eq!(
        parse(&["--namespace-sync-period=1ms"]).namespace_resync_period(),
        Some(std::time::Duration::from_secs(1))
    );
    assert_eq!(
        f.resource_quota_resync_period(),
        Some(std::time::Duration::from_secs(300))
    );
    let f = parse(&["--resource-quota-sync-period=1m"]);
    assert_eq!(
        f.resource_quota_resync_period(),
        Some(std::time::Duration::from_secs(60))
    );
    // --resource-quota-sync-period is honoured, so it is not reported.
    assert!(f.given().is_empty());
    // `resyncPeriod() > 0`: zero or negative disables the full resync.
    assert_eq!(
        parse(&["--resource-quota-sync-period=0s"]).resource_quota_resync_period(),
        None
    );
}

//! Cases for the `--concurrent-*-syncs` flag group (options_test.go:530, 1182-1240).

use clap::Parser;
use kubernetes_rs_controller_manager::flags_concurrent_syncs::ConcurrentSyncsFlags;

#[derive(Parser)]
struct Wrap {
    #[command(flatten)]
    f: ConcurrentSyncsFlags,
}

fn parse(a: &[&str]) -> ConcurrentSyncsFlags {
    let mut v = vec!["cm"];
    v.extend(a);
    Wrap::try_parse_from(v).unwrap().f
}

#[test]
fn defaults_validate_and_are_not_reported() {
    let f = parse(&[]);
    assert_eq!(f, ConcurrentSyncsFlags::default());
    assert!(f.validate().is_empty());
    assert!(f.given().is_empty());
}

#[test]
fn zero_is_rejected_where_upstream_validates() {
    let errs = parse(&["--concurrent-cron-job-syncs=0"]).validate();
    assert!(
        errs.iter()
            .any(|e| e.contains("concurrent-cron-job-syncs must be greater than 0")),
        "{errs:?}"
    );
    let errs = parse(&["--concurrent-daemonset-syncs=0"]).validate();
    assert!(
        errs.iter()
            .any(|e| e.contains("concurrent-daemonset-syncs must be greater than 0")),
        "{errs:?}"
    );
    let errs = parse(&["--concurrent-ephemeralvolume-syncs=0"]).validate();
    assert!(
        errs.iter()
            .any(|e| e.contains("concurrent-ephemeralvolume-syncs must be greater than 0")),
        "{errs:?}"
    );
    let errs = parse(&["--concurrent-horizontal-pod-autoscaler-syncs=0"]).validate();
    assert!(
        errs.iter().any(
            |e| e.contains("concurrent-horizontal-pod-autoscaler-syncs must be greater than 0")
        ),
        "{errs:?}"
    );
    let errs = parse(&["--concurrent-job-syncs=0"]).validate();
    assert!(
        errs.iter()
            .any(|e| e.contains("concurrent-job-syncs must be greater than 0")),
        "{errs:?}"
    );
    let errs = parse(&["--concurrent-statefulset-syncs=0"]).validate();
    assert!(
        errs.iter()
            .any(|e| e.contains("concurrent-statefulset-syncs must be greater than 0")),
        "{errs:?}"
    );
}

#[test]
fn vap_validation() {
    let errs = parse(&["--concurrent-validating-admission-policy-status-syncs=0"]).validate();
    assert_eq!(errs, vec!["must be positive, got 0".to_string()]);
}

#[test]
fn device_taint_eviction_flag() {
    let f = parse(&[]);
    assert_eq!(f.concurrent_device_taint_eviction_syncs, 8);
    let errs = parse(&["--concurrent-device-taint-eviction-syncs=0"]).validate();
    assert_eq!(
        errs,
        vec!["concurrent-device-taint-eviction-syncs must be greater than zero, got 0".to_string()]
    );
    assert_eq!(
        parse(&["--concurrent-device-taint-eviction-syncs=3"]).given(),
        vec!["--concurrent-device-taint-eviction-syncs"]
    );
}

#[test]
fn non_default_reported() {
    let f = parse(&["--concurrent-gc-syncs=30", "--concurrent-job-syncs=10"]);
    assert_eq!(
        f.given(),
        vec!["--concurrent-gc-syncs", "--concurrent-job-syncs"]
    );
    assert!(f.validate().is_empty());
}

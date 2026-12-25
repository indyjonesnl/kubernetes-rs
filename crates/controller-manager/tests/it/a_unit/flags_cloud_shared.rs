//! Cases for the flags_cloud_shared flag group.

use clap::Parser;
use kubernetes_rs_controller_manager::cli::Args;

fn parse(a: &[&str]) -> Args {
    let mut v = vec!["kube-controller-manager"];
    v.extend(a);
    Args::try_parse_from(v).unwrap()
}

/// A kube-controller-manager command line that names the cloud-shared and
/// service-controller flags starts.
#[test]
fn upstream_cloud_flags_are_accepted() {
    let args = parse(&[
        "--cloud-provider=external",
        "--cloud-config=/etc/cloud.conf",
        "--cidr-allocator-type=RangeAllocator",
        "--external-cloud-volume-plugin=gce",
        "--allow-untagged-cloud",
        "--route-reconciliation-period=10s",
        "--node-sync-period=0s",
        "--concurrent-service-syncs=5",
    ]);
    assert!(args.cloud_shared_flags.validate().is_empty());
    // None of them would do anything upstream without an in-tree provider.
    assert!(args.ignored_upstream_flags().is_empty());
}

#[test]
fn content_type_is_reported_as_ignored() {
    let args = parse(&["--kube-api-content-type=application/json"]);
    assert_eq!(args.ignored_upstream_flags(), ["--kube-api-content-type"]);
}

/// options.go:485-487.
#[test]
fn only_the_range_allocator_is_available() {
    assert!(parse(&[]).cloud_shared_flags.validate().is_empty());
    assert!(parse(&["--cidr-allocator-type="])
        .cloud_shared_flags
        .validate()
        .is_empty());
    assert_eq!(
        parse(&["--cidr-allocator-type=CloudAllocator"])
            .cloud_shared_flags
            .validate(),
        ["built-in cloud providers are disabled. The ipam CloudAllocator is not available"]
    );
}

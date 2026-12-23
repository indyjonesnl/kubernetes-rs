//! Regression guard for removed flags: the netstack (spec 001-remove-netlink, US3)
//! and the in-process DNS server (cluster DNS is the CoreDNS add-on).
//!
//! The all-in-one binary must NOT accept the removed in-process networking
//! or DNS flags. Per clarification Q1 (contracts/cli-flags.md), they are deleted
//! outright — not kept as no-op aliases — so clap must reject them with an
//! "unexpected argument" error and a non-zero exit.

use std::process::Command;

fn rejects_flag(flag: &str) {
    let out = Command::new(env!("CARGO_BIN_EXE_kubernetes-rs"))
        .arg(flag)
        .output()
        .expect("spawn kubernetes-rs binary");

    assert!(
        !out.status.success(),
        "binary unexpectedly accepted removed flag {flag:?}"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("unexpected argument") || stderr.contains(flag),
        "expected clap to reject {flag:?}; stderr was:\n{stderr}"
    );
}

#[test]
fn rejects_pod_network_mode() {
    rejects_flag("--pod-network-mode=cni");
}

#[test]
fn rejects_netstack_pod_cidr() {
    rejects_flag("--netstack-pod-cidr=10.244.0.0/16");
}

#[test]
fn rejects_netstack_service_cidr() {
    rejects_flag("--netstack-service-cidr=10.96.0.0/12");
}

#[test]
fn rejects_disable_dns() {
    rejects_flag("--disable-dns");
}

#[test]
fn rejects_dns_bind() {
    rejects_flag("--dns-bind=0.0.0.0:53");
}

/// kube-apiserver has no switch that bypasses authentication and authorization.
#[test]
fn rejects_skip_auth() {
    rejects_flag("--skip-auth");
}

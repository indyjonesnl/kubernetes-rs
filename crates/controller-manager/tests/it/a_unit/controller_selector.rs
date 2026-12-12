//! `--controllers` semantics (`IsControllerEnabled`,
//! staging/src/k8s.io/controller-manager/app/helper.go; helper_test.go).

use kubernetes_rs_controller_core::known_controllers::KNOWN_CONTROLLERS;
use kubernetes_rs_controller_manager::controller_selector::*;

fn sel(a: &[&str]) -> ControllerSelector {
    ControllerSelector::new(&a.iter().map(|s| s.to_string()).collect::<Vec<_>>())
}

#[test]
fn every_mapped_name_is_a_known_controller() {
    for (display, name) in UPSTREAM_NAMES {
        assert!(KNOWN_CONTROLLERS.contains(name), "{display} -> {name}");
    }
    let mut seen = std::collections::HashSet::new();
    for (display, _) in UPSTREAM_NAMES {
        assert!(seen.insert(*display), "duplicate {display}");
    }
}

#[test]
fn empty_flag_means_all_controllers() {
    let s = sel(&[]);
    assert!(s.is_enabled("Deployment controller"));
    assert!(s.is_enabled("Namespace controller"));
}

#[test]
fn explicit_names_and_disables() {
    let s = sel(&["*", "-job-controller"]);
    assert!(!s.is_enabled("Job controller"));
    assert!(s.is_enabled("Deployment controller"));
    // Without `*` only the named controllers run.
    let s = sel(&["namespace-controller"]);
    assert!(s.is_enabled("Namespace controller"));
    assert!(!s.is_enabled("Deployment controller"));
}

#[test]
fn aliases_resolve() {
    let s = sel(&["*", "-podgc", "-csrcleaner"]);
    assert!(!s.is_enabled("PodGC controller"));
    assert!(!s.is_enabled("CSR cleaner controller"));
    assert!(s.is_enabled("Job controller"));
}

#[test]
fn spawns_without_an_upstream_counterpart_always_run() {
    let s = sel(&["namespace-controller"]);
    assert!(s.is_enabled("Ingress controller"));
    assert_eq!(upstream_name("Ingress controller"), None);
}

/// helper.go `IsControllerEnabled`: disabled-by-default controllers need an
/// explicit name; the kubernetes-rs flags only lift the default.
#[test]
fn disabled_by_default_controllers_follow_controllers_flag() {
    let off = sel(&[]);
    assert!(!off.is_enabled("BootstrapSigner controller"));
    let explicit = sel(&["*", "bootstrap-signer-controller"]);
    assert!(explicit.is_enabled("BootstrapSigner controller"));
    assert!(!explicit.is_enabled("TokenCleaner controller"));
    // The flag lifts the default; `-name` still wins over the flag.
    let flagged = sel(&[]).enable_by_flag(&[("token-cleaner-controller", true)]);
    assert!(flagged.is_enabled("TokenCleaner controller"));
    let vetoed = sel(&["*", "-token-cleaner-controller"])
        .enable_by_flag(&[("token-cleaner-controller", true)]);
    assert!(!vetoed.is_enabled("TokenCleaner controller"));
}

/// Signing and approving are selected independently, as upstream's two
/// controllers are (`IsControllerEnabled`, helper.go:60).
#[test]
fn csr_signing_and_approving_are_independent() {
    assert!(sel(&[]).csr_signing_enabled() && sel(&[]).csr_approving_enabled());
    let no_sign = sel(&["*", "-certificatesigningrequest-signing-controller"]);
    assert!(!no_sign.csr_signing_enabled() && no_sign.csr_approving_enabled());
    let no_approve = sel(&["*", "-csrapproving"]);
    assert!(no_approve.csr_signing_enabled() && !no_approve.csr_approving_enabled());
    let only_signing = sel(&["csrsigning"]);
    assert!(only_signing.csr_signing_enabled() && !only_signing.csr_approving_enabled());
    let only_approving = sel(&["csrapproving"]);
    assert!(!only_approving.csr_signing_enabled() && only_approving.csr_approving_enabled());
}

/// Every `spawn_controller!` site in main.rs is either mapped to an upstream
/// controller or explicitly listed as independent of `--controllers`.
#[test]
fn every_spawn_is_classified() {
    let src = include_str!("../../../src/main.rs");
    let mut names = Vec::new();
    let mut rest = src;
    while let Some(i) = rest.find("spawn_controller!(") {
        rest = &rest[i + "spawn_controller!(".len()..];
        let t = rest.trim_start();
        if let Some(stripped) = t.strip_prefix('"') {
            names.push(stripped[..stripped.find('"').unwrap()].to_string());
        }
    }
    assert!(names.len() > 40, "found {} spawn sites", names.len());
    for n in &names {
        assert!(
            upstream_name(n).is_some() || INDEPENDENT_OF_CONTROLLERS_FLAG.contains(&n.as_str()),
            "spawn {n:?} is in neither UPSTREAM_NAMES nor INDEPENDENT_OF_CONTROLLERS_FLAG"
        );
    }
    for n in INDEPENDENT_OF_CONTROLLERS_FLAG {
        assert!(
            names.iter().any(|s| s == n),
            "stale independent entry {n:?}"
        );
        assert!(upstream_name(n).is_none(), "{n:?} is mapped as well");
    }
}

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

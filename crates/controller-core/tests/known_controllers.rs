//! Cases for the known-controllers table
//! (`cmd/kube-controller-manager/app/controller_descriptor.go`,
//! `controller_descriptor_test.go` `TestControllerNamesDeclaration`-style checks).

use kubernetes_rs_controller_core::controller_selection::is_controller_enabled;
use kubernetes_rs_controller_core::known_controllers::*;
use std::collections::HashSet;

#[test]
fn names_are_unique_and_sorted() {
    let set: HashSet<_> = KNOWN_CONTROLLERS.iter().collect();
    assert_eq!(set.len(), KNOWN_CONTROLLERS.len());
    let mut sorted = KNOWN_CONTROLLERS.to_vec();
    sorted.sort();
    assert_eq!(sorted, KNOWN_CONTROLLERS);
}

// `NewControllerDescriptors`: "alias %q conflicts with a controller name"
// and aliases must point at a registered controller.
#[test]
fn aliases_resolve_and_do_not_shadow_names() {
    let known: HashSet<_> = KNOWN_CONTROLLERS.iter().copied().collect();
    let mut seen = HashSet::new();
    for (alias, target) in CONTROLLER_ALIASES {
        assert!(known.contains(target), "{alias} -> unknown {target}");
        assert!(!known.contains(alias), "alias {alias} shadows a controller");
        assert!(seen.insert(*alias), "duplicate alias {alias}");
    }
}

#[test]
fn disabled_by_default_are_known() {
    for n in DISABLED_BY_DEFAULT {
        assert!(KNOWN_CONTROLLERS.contains(n));
    }
}

#[test]
fn flag_validation_uses_the_table() {
    let v = |a: &[&str]| {
        validate_controllers_flag(&a.iter().map(|s| s.to_string()).collect::<Vec<_>>())
    };
    assert!(v(&["*", "-job", "csrsigning", "-podgc"]).is_empty());
    assert_eq!(
        v(&["*", "-nope"]),
        vec!["\"nope\" is not in the list of known controllers"]
    );
}

#[test]
fn star_leaves_default_off_controllers_disabled() {
    let off = disabled_by_default();
    let star = vec!["*".to_string()];
    assert!(is_controller_enabled("job-controller", &off, &star));
    assert!(!is_controller_enabled(
        "token-cleaner-controller",
        &off,
        &star
    ));
    let named = vec!["*".to_string(), "token-cleaner-controller".to_string()];
    assert!(is_controller_enabled(
        "token-cleaner-controller",
        &off,
        &named
    ));
}

#[test]
fn aliases_are_replaced_keeping_the_disable_prefix() {
    let got = resolve_controller_aliases(&[
        "*".to_string(),
        "-csrsigning".to_string(),
        "job".to_string(),
        "ttl-controller".to_string(),
        "-unknown".to_string(),
    ]);
    assert_eq!(
        got,
        vec![
            "*",
            "-certificatesigningrequest-signing-controller",
            "job-controller",
            "ttl-controller",
            "-unknown"
        ]
    );
}

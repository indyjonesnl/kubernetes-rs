//! Cases for `IsControllerEnabled` / `Validate` (helper.go:59-80,
//! options/generic.go:109-140; cf. controllermanager_test.go).

use kubernetes_rs_controller_core::controller_selection::{
    is_controller_enabled, validate_controllers,
};
use std::collections::{HashMap, HashSet};

fn v(s: &[&str]) -> Vec<String> {
    s.iter().map(|x| x.to_string()).collect()
}

#[test]
fn enabled_semantics() {
    let off: HashSet<&str> = ["bootstrapsigner"].into();
    // star: everything except disabled-by-default
    assert!(is_controller_enabled("deployment", &off, &v(&["*"])));
    assert!(!is_controller_enabled("bootstrapsigner", &off, &v(&["*"])));
    // explicit enable beats disabled-by-default; explicit disable beats star
    assert!(is_controller_enabled(
        "bootstrapsigner",
        &off,
        &v(&["*", "bootstrapsigner"])
    ));
    assert!(!is_controller_enabled(
        "deployment",
        &off,
        &v(&["*", "-deployment"])
    ));
    // no star: only named controllers
    assert!(is_controller_enabled(
        "deployment",
        &off,
        &v(&["deployment"])
    ));
    assert!(!is_controller_enabled("job", &off, &v(&["deployment"])));
    assert!(!is_controller_enabled("job", &off, &v(&[])));
}

#[test]
fn validate_reports_unknown_names_only() {
    let all = ["deployment", "job", "bootstrapsigner"];
    let aliases: HashMap<&str, &str> = [("legacy-job", "job")].into();
    assert!(validate_controllers(
        &v(&["*", "deployment", "-job", "legacy-job"]),
        &all,
        &aliases
    )
    .is_empty());
    assert_eq!(
        validate_controllers(&v(&["-nope", "job", "bogus"]), &all, &aliases),
        vec![
            "\"nope\" is not in the list of known controllers".to_string(),
            "\"bogus\" is not in the list of known controllers".to_string()
        ]
    );
}

// generic_test.go / helper.go cases: first match wins, order matters.
#[test]
fn first_match_wins() {
    let off: HashSet<&str> = HashSet::new();
    assert!(is_controller_enabled(
        "deployment",
        &off,
        &v(&["deployment", "-deployment"])
    ));
    assert!(!is_controller_enabled(
        "deployment",
        &off,
        &v(&["-deployment", "deployment"])
    ));
}

#[test]
fn validate_alias_unknown_and_empty_known() {
    let all = ["deployment", "job"];
    let aliases: HashMap<&str, &str> = [("legacy-job", "job")].into();
    // "-legacy-job" with an alias is valid.
    assert!(validate_controllers(&v(&["-legacy-job"]), &all, &aliases).is_empty());
    // "--deployment": only one "-" is trimmed (strings.TrimPrefix).
    assert_eq!(
        validate_controllers(&v(&["--deployment"]), &all, &aliases),
        vec!["\"-deployment\" is not in the list of known controllers".to_string()]
    );
    // ["*"] with an empty known list: no errors.
    assert!(validate_controllers(&v(&["*"]), &[], &HashMap::new()).is_empty());
    // %q escaping in the message.
    assert_eq!(
        validate_controllers(&v(&["a\"b\n"]), &all, &aliases),
        vec!["\"a\\\"b\\n\" is not in the list of known controllers".to_string()]
    );
}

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

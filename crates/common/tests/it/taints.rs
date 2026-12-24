//! Cases of `TestTolerationToleratesTaint`
//! (staging/src/k8s.io/api/core/v1/toleration_test.go) and
//! `TestFindMatchingUntoleratedTaint`
//! (staging/src/k8s.io/component-helpers/scheduling/corev1/helpers_test.go).

use kubernetes_rs_common::resources::{Taint, Toleration};
use kubernetes_rs_common::taints::*;

fn toleration(key: &str, operator: &str, value: &str, effect: &str) -> Toleration {
    serde_json::from_value(serde_json::json!({
        "key": key, "operator": operator, "value": value, "effect": effect
    }))
    .unwrap()
}

fn taint(key: &str, value: &str, effect: &str) -> Taint {
    serde_json::from_value(serde_json::json!({"key": key, "value": value, "effect": effect}))
        .unwrap()
}

#[test]
fn toleration_tolerates_taint_table() {
    let t = |tol: (&str, &str, &str, &str), tnt: (&str, &str), gate: bool| {
        toleration_tolerates_taint(
            &toleration(tol.0, tol.1, tol.2, tol.3),
            &taint(tnt.0, tnt.1, "NoSchedule"),
            gate,
        )
    };
    assert!(t(
        ("foo", "Exists", "", "NoSchedule"),
        ("foo", "bar"),
        false
    ));
    assert!(t(("", "Exists", "", ""), ("foo", "bar"), false));
    assert!(t(("foo", "", "bar", ""), ("foo", "bar"), false));
    assert!(!t(("foo", "Equal", "baz", ""), ("foo", "bar"), false));
    assert!(!t(
        ("foo", "Exists", "", "NoExecute"),
        ("foo", "bar"),
        false
    ));
    assert!(!t(("foo", "Gt", "100", ""), ("foo", "200"), false));
    assert!(t(("foo", "Gt", "100", ""), ("foo", "200"), true));
    assert!(!t(("foo", "Lt", "100", ""), ("foo", "200"), true));
    assert!(t(("foo", "Lt", "-1", ""), ("foo", "-2"), true));
    assert!(!t(("foo", "Gt", "0100", ""), ("foo", "200"), true));
    assert!(!t(("foo", "Gt", "100", ""), ("foo", "+200"), true));
}

#[test]
fn first_untolerated_filtered_taint_is_found() {
    let taints = [
        taint("soft", "", "PreferNoSchedule"),
        taint("a", "1", "NoSchedule"),
        taint("b", "2", "NoExecute"),
    ];
    let tolerations = [toleration("a", "Equal", "1", "")];
    let found =
        find_matching_untolerated_taint(&taints, &tolerations, is_do_not_schedule_taint, false);
    assert_eq!(found.map(|t| t.key.as_str()), Some("b"));
}

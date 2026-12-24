//! `taint/utils_test.go` and `parseTaints` (release-1.35).

use kubernetes_rs_kubectl::commands::taint::*;
use serde_json::{json, Value};

fn taint(key: &str, value: &str, effect: &str) -> Taint {
    Taint {
        key: key.into(),
        value: value.into(),
        effect: effect.into(),
    }
}

fn specs(s: &[&str]) -> Vec<String> {
    s.iter().map(|s| s.to_string()).collect()
}

#[test]
fn parse_taints_splits_additions_and_removals() {
    let (add, remove) = parse_taints(&specs(&[
        "a=b:NoSchedule",
        "c:NoExecute",
        "d=e:PreferNoSchedule-",
        "example.com/f-",
    ]))
    .unwrap();
    assert_eq!(
        add,
        [taint("a", "b", "NoSchedule"), taint("c", "", "NoExecute")]
    );
    assert_eq!(
        remove,
        [
            taint("d", "", "PreferNoSchedule"),
            taint("example.com/f", "", "")
        ]
    );
}

#[test]
fn parse_taints_rejects_what_upstream_rejects() {
    for (bad, message) in [
        (&["a=b:Bad"][..], "invalid taint effect: Bad"),
        (&["a"], "invalid taint spec: a"),
        (&["a=b"], "invalid taint spec: a=b"),
        (&["a=b=c:NoSchedule"], "invalid taint spec"),
        (&["a:NoSchedule:x"], "invalid taint spec"),
        (&["a=b c:NoSchedule"], "invalid taint spec"),
        (&["-x:NoSchedule"], "invalid taint spec"),
        (&["a=b-"], "invalid taint spec"),
        (
            &["a=b:NoSchedule", "a=c:NoSchedule"],
            "duplicated taints with the same key and effect: a=c:NoSchedule",
        ),
    ] {
        let err = parse_taints(&specs(bad)).unwrap_err().to_string();
        assert!(err.contains(message), "{bad:?}: {err}");
    }
}

fn run(
    old: &[Value],
    overwrite: bool,
    add: &[Taint],
    remove: &[Taint],
) -> Result<(&'static str, Vec<Value>), String> {
    reorganize_taints(old, overwrite, add, remove).map_err(|e| e.to_string())
}

#[test]
fn reorganize_names_the_operation() {
    let old = [json!({"key": "a", "value": "1", "effect": "NoSchedule"})];
    let (op, new) = run(&old, false, &[taint("b", "", "NoExecute")], &[]).unwrap();
    assert_eq!((op, new.len()), ("tainted", 2));
    let (op, new) = run(&old, false, &[], &[taint("a", "", "")]).unwrap();
    assert_eq!((op, new.len()), ("untainted", 0));
    let (op, _) = run(
        &old,
        false,
        &[taint("b", "", "NoExecute")],
        &[taint("a", "", "NoSchedule")],
    )
    .unwrap();
    assert_eq!(op, "modified");
    let (op, new) = run(&old, true, &[taint("a", "2", "NoSchedule")], &[]).unwrap();
    assert_eq!(op, "modified");
    assert_eq!(
        new,
        [json!({"key": "a", "value": "2", "effect": "NoSchedule"})]
    );
    assert_eq!(
        run(&old, false, &[], &[taint("a", "", "NoExecute")]).unwrap_err(),
        "taint \"a:NoExecute\" not found"
    );
}

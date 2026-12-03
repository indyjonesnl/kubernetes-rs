//! Ported from `pkg/controller/history/controller_history_test.go`
//! (TestFindEqualRevisions, TestSortControllerRevisions, name/hash helpers).

use kubernetes_rs_common::resources::ControllerRevision;
use kubernetes_rs_controller_manager::controllers::controller_history::*;
use serde_json::json;

fn rev(name: &str, revision: i64, data: serde_json::Value) -> ControllerRevision {
    ControllerRevision::new(name, "ns", revision).with_data(data)
}

#[test]
fn fnv1_32_matches_go_hash_fnv_new32() {
    // Published FNV-1 32-bit vectors (the Go package's fnv_test.go golden32).
    assert_eq!(fnv1_32(b""), 0x811c_9dc5);
    assert_eq!(fnv1_32(b"a"), 0x050c_5d7e);
    assert_eq!(fnv1_32(b"foobar"), 0x31f0_b262);
}

#[test]
fn safe_encode_string_uses_the_rand_alphabet() {
    // '0' (48) % 27 = 21 -> '4'; '1' (49) -> 22 -> '5'.
    assert_eq!(safe_encode_string("01"), "45");
    assert!(safe_encode_string("0123456789")
        .chars()
        .all(|c| "bcdfghjklmnpqrstvwxz2456789".contains(c)));
}

#[test]
fn hash_depends_on_data_and_collision_probe() {
    let a = rev("a", 1, json!({"x": 1}));
    let same = rev("b", 9, json!({"x": 1}));
    let other = rev("c", 1, json!({"x": 2}));
    assert_eq!(
        hash_controller_revision(&a, None),
        hash_controller_revision(&same, None)
    );
    assert_ne!(
        hash_controller_revision(&a, None),
        hash_controller_revision(&other, None)
    );
    assert_ne!(
        hash_controller_revision(&a, None),
        hash_controller_revision(&a, Some(0))
    );
    assert_ne!(
        hash_controller_revision(&a, Some(0)),
        hash_controller_revision(&a, Some(1))
    );
}

#[test]
fn revision_name_truncates_long_prefix() {
    assert_eq!(controller_revision_name("web", "abc"), "web-abc");
    let long = "p".repeat(300);
    let n = controller_revision_name(&long, "abc");
    assert_eq!(n.len(), 223 + 1 + 3);
}

#[test]
fn find_equal_revisions_and_sort() {
    let mut revs = vec![
        rev("c", 3, json!({"v": "x"})),
        rev("a", 1, json!({"v": "x"})),
        rev("b", 1, json!({"v": "y"})),
    ];
    sort_controller_revisions(&mut revs);
    // same revision number falls back to name
    assert_eq!(
        revs.iter()
            .map(|r| r.metadata.name.as_str())
            .collect::<Vec<_>>(),
        ["a", "b", "c"]
    );
    let needle = rev("n", 0, json!({"v": "x"}));
    let eq = find_equal_revisions(&revs, &needle);
    assert_eq!(
        eq.iter()
            .map(|r| r.metadata.name.as_str())
            .collect::<Vec<_>>(),
        ["a", "c"]
    );
    assert!(find_equal_revisions(&revs, &rev("n", 0, json!({"v": "z"}))).is_empty());
}

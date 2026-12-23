//! Ported from `stateful_set_utils_test.go`: TestGetParentNameAndOrdinal,
//! TestGetPodName-style naming, TestIsMemberOf, TestAscendingOrdinal,
//! TestGetPersistentVolumeClaimName.

use kubernetes_rs_controller_apps::stateful_set_utils::*;

#[test]
fn parent_name_and_ordinal() {
    assert_eq!(get_parent_name_and_ordinal("foo-1"), ("foo".to_string(), 1));
    // non-member name: no "-<digits>" suffix, or a leading-digit-only name
    assert_eq!(get_parent_name_and_ordinal("1-bar"), (String::new(), -1));
    assert_eq!(get_parent_name_and_ordinal("foo"), (String::new(), -1));
    assert_eq!(get_parent_name_and_ordinal("foo-"), (String::new(), -1));
    // the suffix is the LAST -digits group; the parent keeps earlier dashes
    assert_eq!(
        get_parent_name_and_ordinal("a-b-12"),
        ("a-b".to_string(), 12)
    );
    assert_eq!(get_parent_name_and_ordinal("foo-0"), ("foo".to_string(), 0));
    // ordinal beyond int32: regexp matches (parent set) but ParseInt fails
    assert_eq!(
        get_parent_name_and_ordinal("foo-99999999999"),
        ("foo".to_string(), -1)
    );
}

#[test]
fn names_roundtrip_and_membership() {
    assert_eq!(get_pod_name("web", 3), "web-3");
    assert_eq!(get_ordinal(&get_pod_name("web", 3)), 3);
    assert_eq!(
        get_persistent_volume_claim_name("web", "data", 2),
        "data-web-2"
    );
    assert!(is_member_of("web", "web-0"));
    assert!(!is_member_of("web", "other-0"));
    assert!(!is_member_of("web", "web"));
}

#[test]
fn ascending_ordinal_sorts_numerically() {
    let mut pods: Vec<String> = ["w-10", "w-2", "w-1", "w-0"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    sort_ascending_ordinal(&mut pods);
    assert_eq!(pods, ["w-0", "w-1", "w-2", "w-10"]);
}

#[test]
fn descending_ordinal_sorts_numerically() {
    let mut pods: Vec<String> = ["w-1", "w-10", "w-0", "w-2"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    sort_descending_ordinal_by(&mut pods, |n| n);
    assert_eq!(pods, ["w-10", "w-2", "w-1", "w-0"]);
}

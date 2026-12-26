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

/// `TestClaimOwnerUpToDateEdgeCases` and `TestUpdateClaimOwnerRefForSetAndPod`:
/// for every policy, with the pod in and out of range, the refs written are
/// the only ones accepted.
#[test]
fn claim_owners_follow_the_retention_policy() {
    use kubernetes_rs_common::resources::{PersistentVolumeClaim, Pod, StatefulSet};
    use kubernetes_rs_controller_apps::stateful_set_utils::{
        is_claim_owner_up_to_date, update_claim_owner_ref_for_set_and_pod,
    };
    use serde_json::json;

    let pod: Pod = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "web-1", "uid": "pod-uid"},
        "spec": {"containers": []}
    }))
    .unwrap();

    // (whenDeleted, whenScaled, pod in range, owner kinds)
    let cases: [(&str, &str, bool, &[&str]); 8] = [
        ("Retain", "Retain", true, &[]),
        ("Retain", "Retain", false, &[]),
        ("Delete", "Retain", true, &["StatefulSet"]),
        ("Delete", "Retain", false, &["StatefulSet"]),
        ("Retain", "Delete", true, &[]),
        ("Retain", "Delete", false, &["Pod"]),
        ("Delete", "Delete", true, &["StatefulSet"]),
        ("Delete", "Delete", false, &["Pod"]),
    ];
    for (when_deleted, when_scaled, in_range, want) in cases {
        let case = format!("{when_deleted}/{when_scaled} in_range={in_range}");
        let set: StatefulSet = serde_json::from_value(json!({
            "apiVersion": "apps/v1", "kind": "StatefulSet",
            "metadata": {"name": "web", "uid": "set-uid"},
            "spec": {"serviceName": "web",
                "persistentVolumeClaimRetentionPolicy":
                    {"whenDeleted": when_deleted, "whenScaled": when_scaled},
                "selector": {}, "template": {"spec": {"containers": []}}}
        }))
        .unwrap();
        // Start from a claim both own without controlling it.
        let mut claim: PersistentVolumeClaim = serde_json::from_value(json!({
            "apiVersion": "v1", "kind": "PersistentVolumeClaim",
            "metadata": {"name": "data-web-1", "ownerReferences": [
                {"apiVersion": "apps/v1", "kind": "StatefulSet", "name": "web", "uid": "set-uid"},
                {"apiVersion": "v1", "kind": "Pod", "name": "web-1", "uid": "pod-uid"}
            ]},
            "spec": {}
        }))
        .unwrap();
        assert!(
            !is_claim_owner_up_to_date(&claim, &set, &pod, in_range),
            "{case}"
        );

        update_claim_owner_ref_for_set_and_pod(&mut claim, &set, &pod, in_range);

        let refs = claim.metadata.owner_references.clone().unwrap_or_default();
        let kinds: Vec<&str> = refs.iter().map(|r| r.kind.as_str()).collect();
        assert_eq!(kinds, want, "{case}");
        assert!(refs.iter().all(|r| r.controller == Some(true)), "{case}");
        assert!(
            is_claim_owner_up_to_date(&claim, &set, &pod, in_range),
            "{case}"
        );
    }
}

//! Pure StatefulSet naming helpers.
//!
//! Port of `pkg/controller/statefulset/stateful_set_utils.go`:
//! `statefulPodRegex` / `getParentNameAndOrdinal` (:57-76), `getParentName`
//! (:78), `getOrdinal` (:84), `getStartOrdinal` / `getEndOrdinal` /
//! `podInOrdinalRange` (:91-108), `getPodName` (:111), `getPersistentVolumeClaimName`
//! (:117), `isMemberOf` (:123), the PVC retention ownerReferences (:171-385), `ascendingOrdinal` and `descendingOrdinal` (:650-681), with
//! the upstream tables (`stateful_set_utils_test.go`).

/// `getParentNameAndOrdinal`: split `<set>-<ordinal>`; `("", -1)` for a name
/// that does not end in `-<digits>` or whose ordinal overflows an `int32`
use kubernetes_rs_common::resources::StatefulSet;

/// (`strconv.ParseInt(..., 10, 32)`).
pub fn get_parent_name_and_ordinal(pod_name: &str) -> (String, i32) {
    // regexp "(.*)-([0-9]+)$": greedy parent, then the last "-digits" suffix.
    let Some(dash) = pod_name.rfind('-') else {
        return (String::new(), -1);
    };
    let (parent, digits) = (&pod_name[..dash], &pod_name[dash + 1..]);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return (String::new(), -1);
    }
    // The match succeeds, so `parent` is returned even if the ordinal does
    // not fit in an int32 (then the ordinal stays -1).
    match digits.parse::<i32>() {
        Ok(i) => (parent.to_string(), i),
        Err(_) => (parent.to_string(), -1),
    }
}

/// `getParentName`.
pub fn get_parent_name(pod_name: &str) -> String {
    get_parent_name_and_ordinal(pod_name).0
}

/// `getOrdinal`.
pub fn get_ordinal(pod_name: &str) -> i32 {
    get_parent_name_and_ordinal(pod_name).1
}

/// `getPodName`.
pub fn get_pod_name(set_name: &str, ordinal: i32) -> String {
    format!("{set_name}-{ordinal}")
}

/// `getPersistentVolumeClaimName` (the format is relied on by zone spreading
/// in `ChooseZoneForVolume`).
pub fn get_persistent_volume_claim_name(set_name: &str, claim_name: &str, ordinal: i32) -> String {
    format!("{claim_name}-{set_name}-{ordinal}")
}

/// `isMemberOf`.
pub fn is_member_of(set_name: &str, pod_name: &str) -> bool {
    get_parent_name(pod_name) == set_name
}

/// `getStartOrdinal`: `spec.ordinals.start`, 0 when unset.
pub fn get_start_ordinal(set: &StatefulSet) -> i32 {
    set.spec
        .ordinals
        .as_ref()
        .and_then(|o| o.start)
        .unwrap_or(0)
}

/// `getEndOrdinal`: the last ordinal, inclusive.
pub fn get_end_ordinal(set: &StatefulSet) -> i32 {
    get_start_ordinal(set)
        .saturating_add(set.spec.replicas.unwrap_or(1))
        .saturating_sub(1)
}

/// `podInOrdinalRange`.
pub fn pod_in_ordinal_range(set: &StatefulSet, pod_name: &str) -> bool {
    (get_start_ordinal(set)..=get_end_ordinal(set)).contains(&get_ordinal(pod_name))
}

/// `ascendingOrdinal`: sort pod names by ordinal (stable, as `sort.Sort` on
/// distinct ordinals is).
pub fn sort_ascending_ordinal(pod_names: &mut [String]) {
    sort_ascending_ordinal_by(pod_names, |n| n);
}

/// `ascendingOrdinal` over anything that has a pod name.
pub fn sort_ascending_ordinal_by<T>(pods: &mut [T], name: impl Fn(&T) -> &str) {
    pods.sort_by_key(|p| get_ordinal(name(p)));
}

/// `descendingOrdinal`.
pub fn sort_descending_ordinal_by<T>(pods: &mut [T], name: impl Fn(&T) -> &str) {
    pods.sort_by_key(|p| std::cmp::Reverse(get_ordinal(name(p))));
}

/// The PVC retention half of `stateful_set_utils.go`: which ownerReferences a
/// claim carries under `spec.persistentVolumeClaimRetentionPolicy` (:171-385).
/// The garbage collector does the deleting.
mod retention {
    use kubernetes_rs_common::resources::{PersistentVolumeClaim, Pod, StatefulSet};
    use kubernetes_rs_common::types::{ObjectMeta, OwnerReference};

    /// The set or the pod, as `matchesRef` and `addControllerRef` see it.
    struct Owner<'a> {
        api_version: &'static str,
        kind: &'static str,
        meta: &'a ObjectMeta,
    }

    fn set_owner(set: &StatefulSet) -> Owner<'_> {
        Owner {
            api_version: "apps/v1",
            kind: "StatefulSet",
            meta: &set.metadata,
        }
    }

    fn pod_owner(pod: &Pod) -> Owner<'_> {
        Owner {
            api_version: "v1",
            kind: "Pod",
            meta: &pod.metadata,
        }
    }

    fn refs(claim: &PersistentVolumeClaim) -> &[OwnerReference] {
        claim.metadata.owner_references.as_deref().unwrap_or(&[])
    }

    /// `getPersistentVolumeClaimRetentionPolicy`, as whether each half is
    /// `Delete`: `(whenDeleted, whenScaled)`. Anything else is `Retain`.
    pub fn claim_retention_policy(set: &StatefulSet) -> (bool, bool) {
        let policy = set.spec.persistent_volume_claim_retention_policy.as_ref();
        (
            policy.and_then(|p| p.when_deleted.as_deref()) == Some("Delete"),
            policy.and_then(|p| p.when_scaled.as_deref()) == Some("Delete"),
        )
    }

    fn matches_ref(reference: &OwnerReference, owner: &Owner) -> bool {
        owner.api_version == reference.api_version
            && owner.kind == reference.kind
            && reference.name == owner.meta.name
    }

    fn has_owner_ref(claim: &PersistentVolumeClaim, owner: &Owner) -> bool {
        refs(claim).iter().any(|r| r.uid == owner.meta.uid)
    }

    fn stale(claim: &PersistentVolumeClaim, owner: &Owner) -> bool {
        refs(claim)
            .iter()
            .find(|r| matches_ref(r, owner))
            .is_some_and(|r| r.uid != owner.meta.uid)
    }

    /// `hasStaleOwnerRef` for the pod: what `PodClaimIsStale` asks.
    pub fn has_stale_pod_ref(claim: &PersistentVolumeClaim, pod: &ObjectMeta) -> bool {
        stale(
            claim,
            &Owner {
                api_version: "v1",
                kind: "Pod",
                meta: pod,
            },
        )
    }

    /// `hasUnexpectedController`: under a `Delete` policy, a controller other
    /// than this set or pod.
    pub fn has_unexpected_controller(
        claim: &PersistentVolumeClaim,
        set: &StatefulSet,
        pod: &Pod,
    ) -> bool {
        if claim_retention_policy(set) == (false, false) {
            return false;
        }
        let (set, pod) = (set_owner(set), pod_owner(pod));
        for reference in refs(claim) {
            if let Some(us) = [&set, &pod].into_iter().find(|o| matches_ref(reference, o)) {
                if reference.uid != us.meta.uid {
                    return true;
                }
                continue;
            }
            if reference.controller == Some(true) {
                return true;
            }
        }
        false
    }

    fn has_non_controller_owner(claim: &PersistentVolumeClaim, set: &Owner, pod: &Owner) -> bool {
        refs(claim)
            .iter()
            .any(|r| (r.uid == set.meta.uid || r.uid == pod.meta.uid) && r.controller != Some(true))
    }

    /// `isClaimOwnerUpToDate`. `pod_in_range` is `podInOrdinalRange`.
    pub fn is_claim_owner_up_to_date(
        claim: &PersistentVolumeClaim,
        set: &StatefulSet,
        pod: &Pod,
        pod_in_range: bool,
    ) -> bool {
        let (s, p) = (set_owner(set), pod_owner(pod));
        // A claim of a previous, presumably deleted, owner is not touched.
        if stale(claim, &s) || stale(claim, &p) {
            return true;
        }
        if has_unexpected_controller(claim, set, pod) {
            return !(has_owner_ref(claim, &s) || has_owner_ref(claim, &p));
        }
        if has_non_controller_owner(claim, &s, &p) {
            return false;
        }
        let scaled_down = !pod_in_range;
        let (set_ref, pod_ref) = match claim_retention_policy(set) {
            (false, false) => (false, false),
            (true, false) => (true, false),
            (false, true) => (false, scaled_down),
            (true, true) => (!scaled_down, scaled_down),
        };
        has_owner_ref(claim, &s) == set_ref && has_owner_ref(claim, &p) == pod_ref
    }

    /// `updateClaimOwnerRefForSetAndPod`.
    pub fn update_claim_owner_ref_for_set_and_pod(
        claim: &mut PersistentVolumeClaim,
        set: &StatefulSet,
        pod: &Pod,
        pod_in_range: bool,
    ) {
        let unexpected = has_unexpected_controller(claim, set, pod);
        let (s, p) = (set_owner(set), pod_owner(pod));
        let mut new_refs = refs(claim).to_vec();
        // Scrub any ownerRefs to our set and pod.
        new_refs.retain(|r| !matches_ref(r, &s) && !matches_ref(r, &p));
        if !unexpected {
            let scaled_down = !pod_in_range;
            let (when_deleted, when_scaled) = claim_retention_policy(set);
            if when_scaled && scaled_down {
                add_controller_ref(&mut new_refs, &p);
            }
            if when_deleted && !(when_scaled && scaled_down) {
                add_controller_ref(&mut new_refs, &s);
            }
        }
        claim.metadata.owner_references = (!new_refs.is_empty()).then_some(new_refs);
    }

    fn add_controller_ref(refs: &mut Vec<OwnerReference>, owner: &Owner) {
        if refs.iter().any(|r| r.uid == owner.meta.uid) {
            return;
        }
        refs.push(OwnerReference {
            api_version: owner.api_version.to_string(),
            kind: owner.kind.to_string(),
            name: owner.meta.name.clone(),
            uid: owner.meta.uid.clone(),
            controller: Some(true),
            block_owner_deletion: Some(true),
        });
    }
}

pub use retention::{
    claim_retention_policy, has_stale_pod_ref, has_unexpected_controller,
    is_claim_owner_up_to_date, update_claim_owner_ref_for_set_and_pod,
};

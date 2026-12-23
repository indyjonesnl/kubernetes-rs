//! Pure StatefulSet naming helpers.
//!
//! Port of `pkg/controller/statefulset/stateful_set_utils.go`:
//! `statefulPodRegex` / `getParentNameAndOrdinal` (:57-76), `getParentName`
//! (:78), `getOrdinal` (:84), `getPodName` (:111), `getPersistentVolumeClaimName`
//! (:117), `isMemberOf` (:123), `ascendingOrdinal` and `descendingOrdinal` (:650-681), with
//! the upstream tables (`stateful_set_utils_test.go`).

/// `getParentNameAndOrdinal`: split `<set>-<ordinal>`; `("", -1)` for a name
/// that does not end in `-<digits>` or whose ordinal overflows an `int32`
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

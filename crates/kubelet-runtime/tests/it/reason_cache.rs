//! `pkg/kubelet/reason_cache_test.go`.

use kubernetes_rs_kubelet_runtime::reason_cache::{
    ReasonCache, ReasonItem, MAX_REASON_CACHE_ENTRIES,
};

fn item(reason: &'static str) -> ReasonItem {
    ReasonItem {
        reason,
        message: "message".into(),
    }
}

#[test]
fn a_failure_is_kept_until_removed() {
    let cache = ReasonCache::default();
    cache.add("uid", "a", item("RunContainerError"));
    assert_eq!(cache.get("uid", "a"), Some(item("RunContainerError")));
    assert_eq!(cache.get("uid", "b"), None);
    assert_eq!(cache.get("other", "a"), None);
    cache.remove("uid", "a");
    assert_eq!(cache.get("uid", "a"), None);
}

#[test]
fn the_least_recently_used_entry_is_dropped_when_full() {
    let cache = ReasonCache::default();
    for i in 0..MAX_REASON_CACHE_ENTRIES {
        cache.add("uid", &i.to_string(), item("CreateContainerError"));
    }
    assert!(cache.get("uid", "0").is_some());
    cache.add("uid", "new", item("CreateContainerError"));
    assert!(cache.get("uid", "0").is_some());
    assert!(cache.get("uid", "1").is_none());
    assert!(cache.get("uid", "new").is_some());
}

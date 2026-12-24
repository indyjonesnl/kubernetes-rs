//! Ported from `pkg/controller/history/controller_history_test.go`
//! (TestFindEqualRevisions, TestSortControllerRevisions, name/hash helpers).

use kubernetes_rs_common::resources::ControllerRevision;
use kubernetes_rs_controller_apps::controller_history::*;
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

// TestNewControllerRevision-style: owner ref, labels, name, hash label.
#[test]
fn new_controller_revision_sets_owner_labels_name_and_hash() {
    let parent = RevisionParent {
        api_version: "apps/v1",
        kind: "StatefulSet",
        name: "web",
        uid: "u-1",
    };
    let mut labels = std::collections::HashMap::new();
    labels.insert("app".to_string(), "web".to_string());
    let cr = new_controller_revision(&parent, &labels, json!({"x": 1}), 3, None);
    let hash = hash_controller_revision(&cr, None);
    assert_eq!(cr.revision, 3);
    assert_eq!(cr.metadata.name, format!("web-{hash}"));
    let l = cr.metadata.labels.as_ref().unwrap();
    assert_eq!(l["app"], "web");
    assert_eq!(l[CONTROLLER_REVISION_HASH_LABEL], hash);
    let o = &cr.metadata.owner_references.as_ref().unwrap()[0];
    assert_eq!((o.kind.as_str(), o.uid.as_str()), ("StatefulSet", "u-1"));
    assert_eq!(
        (o.controller, o.block_owner_deletion),
        (Some(true), Some(true))
    );
    // The collision probe changes the hash (and so the name).
    let cr2 = new_controller_revision(&parent, &labels, json!({"x": 1}), 3, Some(1));
    assert_ne!(cr.metadata.name, cr2.metadata.name);
}

// byRevision.Less: equal revision, older creationTimestamp sorts first.
#[test]
fn sort_orders_equal_revisions_by_creation_ascending_then_name() {
    use chrono::{TimeZone, Utc};
    let mut a = rev("b", 1, json!({}));
    let mut b = rev("a", 1, json!({}));
    a.metadata.creation_timestamp = Some(Utc.with_ymd_and_hms(2020, 1, 1, 0, 0, 0).unwrap());
    b.metadata.creation_timestamp = Some(Utc.with_ymd_and_hms(2021, 1, 1, 0, 0, 0).unwrap());
    let mut v = vec![b.clone(), a.clone()];
    sort_controller_revisions(&mut v);
    assert_eq!(v[0].metadata.name, "b");
}

// CreateControllerRevision (controller_history.go:221-249); cf.
// controller_history_test.go TestRealHistory_CreateControllerRevision.
mod create {
    use super::*;
    use async_trait::async_trait;
    use std::collections::HashMap;
    use std::sync::Mutex;

    #[derive(Default)]
    struct Fake {
        store: Mutex<HashMap<String, ControllerRevision>>,
    }

    #[async_trait]
    impl ControllerRevisionClient for Fake {
        async fn create(
            &self,
            _ns: &str,
            r: &ControllerRevision,
        ) -> Result<ControllerRevision, CreateRevisionError> {
            let mut s = self.store.lock().unwrap();
            if s.contains_key(&r.metadata.name) {
                return Err(CreateRevisionError::AlreadyExists);
            }
            s.insert(r.metadata.name.clone(), r.clone());
            Ok(r.clone())
        }
        async fn get(&self, _ns: &str, name: &str) -> anyhow::Result<ControllerRevision> {
            Ok(self.store.lock().unwrap()[name].clone())
        }
    }

    #[tokio::test]
    async fn nil_collision_count_is_an_error() {
        let c = Fake::default();
        let r = rev("x", 1, json!({"a": 1}));
        let err = create_controller_revision(&c, "p", "ns", &r, None)
            .await
            .unwrap_err();
        assert_eq!(err.to_string(), "collisionCount should not be nil");
    }

    #[tokio::test]
    async fn creates_under_parent_hash_name() {
        let c = Fake::default();
        let r = rev("ignored", 1, json!({"a": 1}));
        let mut cc = 0;
        let got = create_controller_revision(&c, "p", "ns", &r, Some(&mut cc))
            .await
            .unwrap();
        assert_eq!(
            got.metadata.name,
            controller_revision_name("p", &hash_controller_revision(&r, Some(0)))
        );
        assert_eq!(cc, 0);
    }

    #[tokio::test]
    async fn identical_existing_revision_is_returned_without_bumping() {
        let c = Fake::default();
        let r = rev("ignored", 1, json!({"a": 1}));
        let mut cc = 0;
        let first = create_controller_revision(&c, "p", "ns", &r, Some(&mut cc))
            .await
            .unwrap();
        let again = create_controller_revision(&c, "p", "ns", &r, Some(&mut cc))
            .await
            .unwrap();
        assert_eq!(first.metadata.name, again.metadata.name);
        assert_eq!(cc, 0);
        assert_eq!(c.store.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn colliding_name_with_other_data_bumps_collision_count() {
        let c = Fake::default();
        let r = rev("ignored", 1, json!({"a": 1}));
        // Squat the name hash(probe 0) with different data.
        let squat_name = controller_revision_name("p", &hash_controller_revision(&r, Some(0)));
        c.store.lock().unwrap().insert(
            squat_name.clone(),
            rev(&squat_name, 9, json!({"other": true})),
        );
        let mut cc = 0;
        let got = create_controller_revision(&c, "p", "ns", &r, Some(&mut cc))
            .await
            .unwrap();
        assert_eq!(cc, 1);
        assert_eq!(
            got.metadata.name,
            controller_revision_name("p", &hash_controller_revision(&r, Some(1)))
        );
    }
}

/// Hashes of `getPatch` output computed in Go (`HashControllerRevision`,
/// pkg/controller/history/controller_history.go:92-104): `json.Marshal` escapes
/// `<`, `>`, `&`, U+2028 and U+2029 in the hashed bytes.
#[test]
fn hash_matches_upstream_over_marshalled_data() {
    let patch = |command: Option<&str>| {
        let mut container = serde_json::json!({"name": "web", "image": "nginx"});
        if let Some(command) = command {
            container["command"] = serde_json::json!(["sh", "-c", command]);
        }
        serde_json::json!({"spec": {"template": {
            "$patch": "replace",
            "metadata": {"labels": {"app": "web"}},
            "spec": {"containers": [container]},
        }}})
    };
    let plain = rev("r", 1, patch(None));
    assert_eq!(hash_controller_revision(&plain, None), "cb4d6c4bd");
    assert_eq!(hash_controller_revision(&plain, Some(3)), "96fccfb99");
    let escaped = rev("r", 1, patch(Some("a < b && c > d\u{2028}\u{2029}")));
    assert_eq!(hash_controller_revision(&escaped, None), "78dccbdc4f");
    assert_eq!(hash_controller_revision(&escaped, Some(3)), "778cd97bcb");
}

/// `HashControllerRevision` takes the data as it is: an `int64` that a
/// `float64` cannot hold, as the DaemonSet `getPatch` keeps it
/// (pkg/controller/daemon/update.go, `apimachinery/pkg/util/json`), is not
/// rounded. Hashes computed in Go.
#[test]
fn hash_keeps_int64_precision() {
    let data = serde_json::json!({"spec": {"template": {
        "$patch": "replace",
        "spec": {"terminationGracePeriodSeconds": 9_007_199_254_740_993_i64},
    }}});
    let revision = rev("r", 1, data);
    assert_eq!(hash_controller_revision(&revision, None), "6f6c6b88dc");
    assert_eq!(hash_controller_revision(&revision, Some(3)), "688c55dc86");
}

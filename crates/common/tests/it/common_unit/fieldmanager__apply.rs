//! Unit tests moved from `src/fieldmanager/apply.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use chrono::{SubsecRound, Utc};
    pub use kubernetes_rs_common::fieldmanager::fieldset::{
        field_kind, key_element, typed_key_element, FieldKind, Set,
    };
    pub use kubernetes_rs_common::fieldmanager::schema::{ListKind, Type};
    pub use kubernetes_rs_common::fieldmanager::versionconverter::UpdateFailure;
    pub use kubernetes_rs_common::fieldmanager::{
        build_manager_identifier, remove_managed_fields, strip_set, FieldManager, Managed,
        VersionedSet, OPERATION_APPLY,
    };
    pub use serde_json::{Map, Value};
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_common::fieldmanager::apply::*;
    use serde_json::json;

    /// Ported from the removed top-level-key engine's
    /// `test_metadata_merge_preserves_system_fields`: an applied configuration
    /// never overrides the live object's system-owned metadata, while its user
    /// fields (labels) survive.
    #[test]
    fn retain_live_system_metadata_keeps_live_system_fields_and_applied_labels() {
        let live = json!({"metadata": {
            "name": "p", "uid": "abc-123", "resourceVersion": "100",
            "creationTimestamp": "2024-01-01T00:00:00Z"}});
        let mut applied = json!({"metadata": {
            "name": "p", "uid": "forged", "generation": 9, "labels": {"app": "test"}}});
        retain_live_system_metadata(&mut applied, Some(&live));
        assert_eq!(applied["metadata"]["uid"], "abc-123");
        assert_eq!(applied["metadata"]["resourceVersion"], "100");
        assert_eq!(
            applied["metadata"]["creationTimestamp"],
            "2024-01-01T00:00:00Z"
        );
        assert!(applied["metadata"].get("generation").is_none());
        assert_eq!(applied["metadata"]["labels"]["app"], "test");
    }

    fn names(v: &Value) -> Vec<String> {
        v.as_array()
            .unwrap()
            .iter()
            .map(|i| {
                i.as_str()
                    .map(str::to_string)
                    .unwrap_or_else(|| i["name"].as_str().unwrap().to_string())
            })
            .collect()
    }

    fn set_type() -> Type {
        Type::List {
            elem: Box::new(Type::Scalar(
                kubernetes_rs_common::fieldmanager::schema::ScalarKind::Untyped,
            )),
            kind: ListKind::Set,
        }
    }

    /// merge/set_test.go "apply_twice_reorder": the merged set follows the
    /// applied order (`mergingWalker.visitListItems`, typed/merge.go).
    #[test]
    fn set_merge_follows_the_applied_order() {
        let live = json!(["a", "b", "c", "d"]);
        let config = json!(["a", "d", "c", "b"]);
        assert_eq!(
            merge_typed(&live, &config, &set_type()).unwrap(),
            json!(["a", "d", "c", "b"])
        );
    }

    /// merge/set_test.go "apply_update_apply_reorder": an update reordered the
    /// list, the applier restores its order.
    #[test]
    fn set_merge_restores_the_applied_order() {
        let live = json!(["a", "d", "c", "b"]);
        let config = json!(["a", "b", "c", "d"]);
        assert_eq!(
            merge_typed(&live, &config, &set_type()).unwrap(),
            json!(["a", "b", "c", "d"])
        );
    }

    /// A live item the applier does not list keeps its place; a new applied
    /// item is added (typed/merge.go:196-296).
    #[test]
    fn set_merge_keeps_live_only_items_and_adds_applied_ones() {
        let live = json!(["a", "b"]);
        let config = json!(["b", "c"]);
        assert_eq!(
            merge_typed(&live, &config, &set_type()).unwrap(),
            json!(["a", "b", "c"])
        );
    }

    /// The oracle case `dep_container_order_follows_apply`: a map-keyed list
    /// takes the applied order for the shared items.
    #[test]
    fn keyed_list_merge_follows_the_applied_order() {
        let ty = Type::List {
            elem: Box::new(Type::Deduced),
            kind: ListKind::Map(vec![("name".to_string(), None)]),
        };
        let live = json!([{"name": "c1", "image": "i1"}, {"name": "c2", "image": "i2"}]);
        let config = json!([{"name": "c2", "image": "i2"}, {"name": "c1", "image": "i1"}]);
        let merged = merge_typed(&live, &config, &ty).unwrap();
        assert_eq!(names(&merged), vec!["c2", "c1"]);
    }

    /// `value.Equals` (value/value.go:142-215): `1` and `1.0` are the same
    /// number, nested too.
    #[test]
    fn values_equal_treats_integral_floats_as_ints() {
        use kubernetes_rs_common::fieldmanager::fieldset::values_equal;
        assert!(values_equal(&json!(1), &json!(1.0)));
        assert!(values_equal(
            &json!({"a": [1, 2.0]}),
            &json!({"a": [1.0, 2]})
        ));
        assert!(!values_equal(&json!(1), &json!(1.5)));
        assert!(!values_equal(&json!(1), &json!("1")));
        assert!(!values_equal(&json!({"a": 1}), &json!({"a": 1, "b": 1})));
    }

    fn numeric_set_type() -> Type {
        Type::List {
            elem: Box::new(Type::Scalar(
                kubernetes_rs_common::fieldmanager::schema::ScalarKind::Numeric,
            )),
            kind: ListKind::Set,
        }
    }

    /// A set element is the value, so `1` and `1.0` are one element
    /// (`PathElement.Equals` -> `value.Equals`, fieldpath/element.go:133-155).
    #[test]
    fn set_merge_unifies_an_int_and_an_equal_float() {
        let ty = numeric_set_type();
        let merged = merge_typed(&json!([1]), &json!([1.0]), &ty).unwrap();
        assert_eq!(merged.as_array().unwrap().len(), 1, "{merged}");
        let merged = merge_typed(&json!([1.0]), &json!([1]), &ty).unwrap();
        assert_eq!(merged.as_array().unwrap().len(), 1, "{merged}");
        // The applied item wins, as the applied value replaces the live scalar.
        let merged = merge_typed(&json!([1, 2.5]), &json!([2.5, 1.0, 3]), &ty).unwrap();
        assert_eq!(merged.as_array().unwrap().len(), 3, "{merged}");
    }

    /// The path element of an int and of an integral float is the same
    /// `v:1` (`SerializePathElement` writes a float64 with no fraction as `1`),
    /// so an ownership recorded as `v:1` is found for a live `1.0`, and a
    /// `v:1.0` read from `managedFields` is the same element as `v:1`.
    #[test]
    fn set_element_paths_are_numeric_aware() {
        use kubernetes_rs_common::fieldmanager::fieldset::{
            canonical, set_element_key, Fields, Set,
        };
        assert_eq!(set_element_key(&json!(1)), "v:1");
        assert_eq!(set_element_key(&json!(1.0)), "v:1");
        assert_eq!(set_element_key(&json!(1.5)), "v:1.5");
        assert_eq!(canonical(&json!({"a": [1.0, 2]})), json!({"a": [1, 2]}));
        let ty = Type::Struct(kubernetes_rs_common::fieldmanager::schema::StructType {
            fields: [("l".to_string(), numeric_set_type())].into(),
            atomic: false,
            unknown_legacy: false,
            closed: true,
            additional: None,
        });
        let owned = Fields::of_typed(&json!({"l": [1]}), &ty).to_field_set();
        let live = Fields::of_typed(&json!({"l": [1.0]}), &ty).to_field_set();
        assert_eq!(owned.to_fields_v1(), live.to_fields_v1());
        let stored = Set::from_root_fields_v1(&json!({"f:l": {"v:1.0": {}}})).unwrap();
        assert_eq!(stored.to_fields_v1(), json!({"f:l": {"v:1": {}}}));
    }

    /// A no-op apply of `1.0` over a live `1` changes nothing, so the new
    /// manager's entry carries no time (`Updater.Apply` returns a nil object,
    /// merge/update.go:246-248, and `managedFieldsUpdater.Apply` stamps only a
    /// non-nil result, managedfieldsupdater.go:73-85), while its ownership of
    /// the field is recorded.
    #[test]
    fn noop_apply_of_an_equal_float_keeps_the_timestamp_unset() {
        let fm = FieldManager::new(
            "example.com/v1",
            None,
            kubernetes_rs_common::fieldmanager::ResetFields::new(),
        )
        .with_schema(Some(std::sync::Arc::new(Type::Deduced)))
        .with_gvk("example.com/v1", "Widget");
        let base = |spec: Value| {
            json!({"apiVersion": "example.com/v1", "kind": "Widget",
                   "metadata": {"name": "w"}, "spec": spec})
        };
        let live = fm
            .apply_value(None, &base(json!({"i": 1, "s": "x"})), "m1", false)
            .unwrap();
        let after = fm
            .apply_value(Some(&live), &base(json!({"i": 1.0})), "m2", false)
            .unwrap();
        let entries = after["metadata"]["managedFields"].as_array().unwrap();
        let entry = |m: &str| entries.iter().find(|e| e["manager"] == m).unwrap();
        assert!(entry("m1").get("time").is_some_and(|t| !t.is_null()));
        assert!(
            entry("m2").get("time").is_none_or(|t| t.is_null()),
            "{}",
            entry("m2")
        );
        assert!(entry("m2")["fieldsV1"]["f:spec"]["f:i"].is_object());
        assert_eq!(after["spec"], live["spec"]);
    }

    // 2^53 + 1 rounds to 2^53 as a float64: `value.Equals` (value/value.go
    // :142-161) converts the int with `float64(i)` as soon as a float is involved.
    const BIG_INT: i64 = 9_007_199_254_740_993;
    const BIG_INT_EXACT: i64 = 9_007_199_254_740_992;
    const BIG_FLOAT: f64 = 9_007_199_254_740_992.0;

    /// `PathElement.Equals` of a set element is `value.Equals`: the int
    /// `2^53+1` and the float `2^53` are one element, the ints `2^53` and
    /// `2^53+1` are two (equality is not transitive, so no key string holds it).
    #[test]
    fn set_merge_follows_value_equals_above_2_pow_53() {
        let ty = numeric_set_type();
        let merged = merge_typed(&json!([BIG_INT]), &json!([BIG_FLOAT]), &ty).unwrap();
        assert_eq!(merged.as_array().unwrap().len(), 1, "{merged}");
        let merged = merge_typed(&json!([BIG_FLOAT]), &json!([BIG_INT]), &ty).unwrap();
        assert_eq!(merged.as_array().unwrap().len(), 1, "{merged}");
        let merged = merge_typed(&json!([BIG_INT_EXACT]), &json!([BIG_INT]), &ty).unwrap();
        assert_eq!(merged.as_array().unwrap().len(), 2, "{merged}");
    }

    /// The same identity for the key fields of an associative list (`k:`).
    #[test]
    fn keyed_list_merge_follows_value_equals_above_2_pow_53() {
        let ty = Type::List {
            elem: Box::new(Type::Deduced),
            kind: ListKind::Map(vec![("port".to_string(), None)]),
        };
        let merged = merge_typed(
            &json!([{"port": BIG_INT, "a": 1}]),
            &json!([{"port": BIG_FLOAT, "b": 2}]),
            &ty,
        )
        .unwrap();
        let items = merged.as_array().unwrap();
        assert_eq!(items.len(), 1, "{merged}");
        assert_eq!(items[0]["a"], 1);
        assert_eq!(items[0]["b"], 2);
        let merged = merge_typed(
            &json!([{"port": BIG_INT_EXACT}]),
            &json!([{"port": BIG_INT}]),
            &ty,
        )
        .unwrap();
        assert_eq!(merged.as_array().unwrap().len(), 2, "{merged}");
    }

    const NEG_A: i64 = -9_007_199_254_740_992;
    const NEG_B: i64 = -9_007_199_254_740_993;

    fn path_of(kind: &str, spelling: &str) -> Vec<String> {
        match kind {
            "v" => vec![format!("v:{spelling}")],
            _ => vec![format!("k:{{\"port\":{spelling}}}")],
        }
    }

    fn set_of(kind: &str, order: &[&str]) -> Set {
        let mut s = Set::new();
        for sp in order {
            s.insert(&path_of(kind, sp));
        }
        s
    }

    fn keys_of(s: &Set) -> Vec<String> {
        let mut out: Vec<String> = s.members().into_iter().map(|p| p[0].clone()).collect();
        out.sort();
        out
    }

    /// `PathElementSet` is a sorted slice searched with `Less` and `Equals`
    /// (fieldpath/element.go:257-271, :346-357), so which of several equal
    /// elements a probe finds is decided by `Compare` order: with A = int
    /// -2^53, B = int -(2^53+1) (B sorts first) and C = float -2^53, both A and B
    /// equal C but not each other.
    #[test]
    fn insert_and_has_find_the_first_equal_element_in_compare_order() {
        let (a, b, c) = (NEG_A.to_string(), NEG_B.to_string(), format!("{NEG_A}.0"));
        for kind in ["v", "k"] {
            let el = |s: &str| path_of(kind, s)[0].clone();
            // A, B then C: C is found equal to B and not inserted.
            let s = set_of(kind, &[&a, &b, &c]);
            assert_eq!(keys_of(&s), {
                let mut v = vec![el(&a), el(&b)];
                v.sort();
                v
            });
            // B, A then C: the same set.
            let s = set_of(kind, &[&b, &a, &c]);
            assert_eq!(keys_of(&s).len(), 2);
            // C first: A and B are each found equal to C.
            let s = set_of(kind, &[&c, &a, &b]);
            assert_eq!(keys_of(&s), vec![el(&c)]);
            // The wire form: two members against one.
            assert_eq!(
                set_of(kind, &[&a, &b, &c])
                    .to_fields_v1()
                    .as_object()
                    .unwrap()
                    .len(),
                2
            );
            assert_eq!(
                set_of(kind, &[&c, &a, &b])
                    .to_fields_v1()
                    .as_object()
                    .unwrap()
                    .len(),
                1
            );
            // Has: every spelling is found in {B, A}.
            let s = set_of(kind, &[&a, &b]);
            assert!(s.has(&path_of(kind, &c)));
        }
    }

    /// The child of a found element hangs under the first equal element in
    /// `Compare` order (B), not under the first in spelling order (A).
    #[test]
    fn descend_attaches_under_the_first_equal_element_in_compare_order() {
        let (a, b, c) = (NEG_A.to_string(), NEG_B.to_string(), format!("{NEG_A}.0"));
        for kind in ["v", "k"] {
            let mut s = Set::new();
            for (sp, f) in [(&a, "f:p"), (&b, "f:p"), (&c, "f:q")] {
                let mut p = path_of(kind, sp);
                p.push(f.to_string());
                s.insert(&p);
            }
            let mut members = s.members();
            members.sort();
            let mut want = vec![];
            for (sp, f) in [(&a, "f:p"), (&b, "f:p"), (&b, "f:q")] {
                let mut p = path_of(kind, sp);
                p.push(f.to_string());
                want.push(p);
            }
            want.sort();
            assert_eq!(members, want);
        }
    }

    /// `PathElementSet.Union` / `Intersection` / `Difference` are merge walks
    /// over the two sorted slices (element.go:274-340).
    #[test]
    fn set_algebra_walks_the_sorted_slices() {
        let (a, b, c) = (NEG_A.to_string(), NEG_B.to_string(), format!("{NEG_A}.0"));
        for kind in ["v", "k"] {
            let el = |s: &str| path_of(kind, s)[0].clone();
            let both = set_of(kind, &[&b, &a]);
            let one = set_of(kind, &[&c]);
            // Union: C replaces B (the equal pair), A is left over: {C, A}
            // for a leaf member (the element of s2 is kept, :284-285).
            let mut want = vec![el(&c), el(&a)];
            want.sort();
            assert_eq!(keys_of(&both.union(&one)), want, "{kind} union");
            // Intersection keeps the element of s.
            assert_eq!(keys_of(&both.intersection(&one)), vec![el(&b)]);
            // Difference drops the equal pair (B) and keeps A.
            assert_eq!(keys_of(&both.difference(&one)), vec![el(&a)]);
            assert_eq!(keys_of(&both.recursive_difference(&one)), vec![el(&a)]);
        }
    }

    /// Upstream's `visitListItems` loop does not advance for live items
    /// [A, B] against the applied [C] (it loops forever in Go); ours stops with an
    /// explicit internal error, never replacing the list.
    #[test]
    fn non_transitive_identities_fail_the_list_merge_instead_of_hanging() {
        let ty = numeric_set_type();
        let err = merge_typed(&json!([NEG_A, NEG_B]), &json!([NEG_A as f64]), &ty).unwrap_err();
        assert!(err.contains("no progress"), "{err}");
    }

    /// `Set` keeps `Members` and `Children` as two collections
    /// (fieldpath/set.go:32-39): a member B and a child C that compare equal
    /// without being the same element stay one each, in either insert order;
    /// the wire form conflates them as `emitContentsV1` does (equal elements
    /// are written once, with `.`).
    #[test]
    fn member_and_child_of_equal_comparing_elements_stay_separate() {
        let (a, b, c) = (NEG_A.to_string(), NEG_B.to_string(), format!("{NEG_A}.0"));
        let member = vec![format!("v:{b}")];
        let child = vec![format!("v:{c}"), "f:x".to_string()];
        let want = {
            let mut w = vec![member.clone(), child.clone()];
            w.sort();
            w
        };
        let wire = json!({"v:-9007199254740992": {".": {}, "f:x": {}}});
        for order in [0, 1] {
            let mut s = Set::new();
            if order == 0 {
                s.insert(&member);
                s.insert(&child);
            } else {
                s.insert(&child);
                s.insert(&member);
            }
            let mut got = s.members();
            got.sort();
            assert_eq!(got, want, "order {order}");
            assert!(s.has(&member) && s.has(&child));
            assert_eq!(s.to_fields_v1(), wire, "order {order}");
        }
        // Union, then lookups through the other spelling, then serialize.
        let mut s1 = Set::new();
        s1.insert(&member);
        let mut s2 = Set::new();
        s2.insert(&child);
        let u = s1.union(&s2);
        assert!(u.has(&member));
        assert!(u.has(&child));
        assert!(u.has(&[format!("v:{a}"), "f:x".to_string()]));
        assert_eq!(u.to_fields_v1(), wire);
        // Across the two collections: members and children never cancel.
        assert_eq!(s1.difference(&s2), s1);
        assert_eq!(s2.difference(&s1), s2);
        assert!(s1.intersection(&s2).is_empty());
        assert_eq!(s1.recursive_difference(&s2), s1);
        // A member equal to the child's element removes only the member.
        let mut m = Set::new();
        m.insert(&[format!("v:{c}")]);
        assert!(u.difference(&m).has(&child));
        assert!(!u.difference(&m).has(&member));
        // Recursive difference removes the member and everything below it.
        assert!(u.recursive_difference(&m).is_empty());
    }

    /// `readIterV1` (fieldpath/serialize.go:185-195) drops an entry whose
    /// path element type this version does not know and reports a malformed
    /// one of a known type (`DeserializePathElement`, serialize-pe.go:84-127).
    #[test]
    fn fields_v1_skips_unknown_path_element_types_and_rejects_malformed_ones() {
        let s = Set::from_root_fields_v1(&json!({
            "f:a": {".": {}, "f:b": {}},
            "x:future": {"f:c": {}},
            "z:other": {},
        }))
        .unwrap();
        let mut m = s.members();
        m.sort();
        assert_eq!(
            m,
            vec![
                vec!["f:a".to_string()],
                vec!["f:a".to_string(), "f:b".to_string()]
            ]
        );
        // Only unknown types: an empty set, not an error.
        assert!(Set::from_root_fields_v1(&json!({"x:1": {}}))
            .unwrap()
            .is_empty());
        // An unknown type below a known one is dropped there too.
        let s = Set::from_root_fields_v1(&json!({"f:a": {"q:1": {}, "f:b": {}}})).unwrap();
        assert_eq!(
            s.members(),
            vec![vec!["f:a".to_string(), "f:b".to_string()]]
        );
        // Malformed: too short, no colon, or a known type that does not parse.
        for bad in ["f", "", "ab", "v:{", "k:notjson", "k:[1]", "i:abc"] {
            let obj = json!({ "f:ok": {}, bad: {} });
            assert!(Set::from_root_fields_v1(&obj).is_none(), "{bad:?}");
        }
        // Well-formed known types still decode.
        assert!(
            Set::from_root_fields_v1(&json!({"i:3": {}, "v:1": {}, "k:{\"a\":1}": {}})).is_some()
        );
    }

    /// `toFieldSetWalker.visitListItems` (typed/tofieldset.go:88-130): a
    /// path element seen twice is a member itself, once, and none of its
    /// occurrences is descended into; the other items are as usual.
    #[test]
    fn duplicate_list_items_are_members_and_not_descended() {
        use kubernetes_rs_common::fieldmanager::fieldset::Fields;
        use kubernetes_rs_common::fieldmanager::schema::StructType;
        let item = Type::Struct(StructType {
            fields: [
                (
                    "name".to_string(),
                    Type::Scalar(kubernetes_rs_common::fieldmanager::schema::ScalarKind::String),
                ),
                (
                    "a".to_string(),
                    Type::Scalar(kubernetes_rs_common::fieldmanager::schema::ScalarKind::Numeric),
                ),
                (
                    "b".to_string(),
                    Type::Scalar(kubernetes_rs_common::fieldmanager::schema::ScalarKind::Numeric),
                ),
            ]
            .into(),
            atomic: false,
            unknown_legacy: false,
            closed: true,
            additional: None,
        });
        let list = Type::List {
            elem: Box::new(item),
            kind: ListKind::Map(vec![("name".to_string(), None)]),
        };
        let ty = Type::Struct(StructType {
            fields: [
                ("l".to_string(), list),
                ("s".to_string(), numeric_set_type()),
            ]
            .into(),
            atomic: false,
            unknown_legacy: false,
            closed: true,
            additional: None,
        });
        let obj = json!({
            "l": [
                {"name": "x", "a": 1},
                {"name": "y", "a": 2},
                {"name": "x", "b": 2},
                {"name": "x", "a": 3}
            ],
            "s": [1, 2, 1.0, 1]
        });
        let set = Fields::of_typed(&obj, &ty).to_field_set();
        let mut m = set.members();
        m.sort();
        let p = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let mut want = vec![
            p(&["f:l", "k:{\"name\":\"x\"}"]),
            p(&["f:l", "k:{\"name\":\"y\"}"]),
            p(&["f:l", "k:{\"name\":\"y\"}", "f:a"]),
            p(&["f:l", "k:{\"name\":\"y\"}", "f:name"]),
            p(&["f:s", "v:1"]),
            p(&["f:s", "v:2"]),
        ];
        want.sort();
        assert_eq!(m, want);
        assert_eq!(
            set.to_fields_v1(),
            json!({
                "f:l": {
                    "k:{\"name\":\"x\"}": {},
                    "k:{\"name\":\"y\"}": {".": {}, "f:a": {}, "f:name": {}}
                },
                "f:s": {"v:1": {}, "v:2": {}}
            })
        );
    }

    /// Field-set paths: the two ints stay two members; a set owned in a
    /// `managedFields` entry (read back as float64s, serialize-pe.go:57-66) is
    /// found for the live int that rounds to it.
    #[test]
    fn field_set_paths_follow_value_equals_above_2_pow_53() {
        use kubernetes_rs_common::fieldmanager::fieldset::{Fields, Set};
        let ty = Type::Struct(kubernetes_rs_common::fieldmanager::schema::StructType {
            fields: [("l".to_string(), numeric_set_type())].into(),
            atomic: false,
            unknown_legacy: false,
            closed: true,
            additional: None,
        });
        let two = Fields::of_typed(&json!({"l": [BIG_INT_EXACT, BIG_INT]}), &ty).to_field_set();
        assert_eq!(two.members().len(), 2);
        let stored = Set::from_root_fields_v1(&json!({"f:l": {"v:9007199254740993": {}}})).unwrap();
        let live = Fields::of_typed(&json!({"l": [BIG_INT]}), &ty).to_field_set();
        assert_eq!(stored.intersection(&live).members().len(), 1);
        assert!(stored.difference(&live).is_empty());
        let live_float = Fields::of_typed(&json!({"l": [BIG_FLOAT]}), &ty).to_field_set();
        assert_eq!(live_float.union(&live).members().len(), 1);
        // The wire form writes the float as the integer.
        assert_eq!(
            live_float.to_fields_v1(),
            json!({"f:l": {"v:9007199254740992": {}}})
        );
    }
}

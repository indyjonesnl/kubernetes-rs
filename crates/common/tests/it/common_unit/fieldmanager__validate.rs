//! Tests for `fieldmanager::validate` (`typed/validate.go` of structured-merge-diff).
#![allow(unused_imports, dead_code)]

mod tests {
    use kubernetes_rs_common::fieldmanager::schema::*;
    use kubernetes_rs_common::fieldmanager::validate::validate;
    use serde_json::{json, Value};
    use std::collections::BTreeMap;

    fn st(fields: &[(&str, Type)], closed: bool, additional: Option<Type>) -> Type {
        Type::Struct(StructType {
            fields: fields
                .iter()
                .map(|(k, t)| (k.to_string(), t.clone()))
                .collect::<BTreeMap<_, _>>(),
            atomic: false,
            unknown_legacy: false,
            closed,
            additional: additional.map(Box::new),
        })
    }

    fn sc(k: ScalarKind) -> Type {
        Type::Scalar(k)
    }

    fn list(elem: Type, kind: ListKind) -> Type {
        Type::List {
            elem: Box::new(elem),
            kind,
        }
    }

    fn item() -> Type {
        st(
            &[
                ("name", sc(ScalarKind::String)),
                ("v", sc(ScalarKind::Numeric)),
            ],
            true,
            None,
        )
    }

    fn keyed() -> Type {
        list(item(), ListKind::Map(vec![("name".into(), None)]))
    }

    fn root(t: Type) -> Type {
        st(&[("f", t)], true, None)
    }

    fn check(t: Type, v: Value) -> Option<String> {
        validate(&json!({ "f": v }), &root(t))
    }

    #[test]
    fn numeric_accepts_int_and_float_rejects_string() {
        assert_eq!(check(sc(ScalarKind::Numeric), json!(1)), None);
        assert_eq!(check(sc(ScalarKind::Numeric), json!(1.5)), None);
        assert_eq!(
            check(sc(ScalarKind::Numeric), json!("x")).unwrap(),
            ".f: expected numeric (int or float), got string"
        );
    }

    #[test]
    fn null_scalar_is_accepted() {
        assert_eq!(check(sc(ScalarKind::String), Value::Null), None);
        assert_eq!(check(sc(ScalarKind::Numeric), Value::Null), None);
    }

    #[test]
    fn string_and_boolean_messages() {
        assert_eq!(
            check(sc(ScalarKind::String), json!(5)).unwrap(),
            ".f: expected string, got &value.valueUnstructured{Value:5}"
        );
        assert_eq!(
            check(sc(ScalarKind::Boolean), json!("x")).unwrap(),
            ".f: expected boolean, got &{x}"
        );
    }

    #[test]
    fn untyped_scalar_rejects_object_and_array() {
        assert_eq!(check(sc(ScalarKind::Untyped), json!("a")), None);
        assert_eq!(check(sc(ScalarKind::Untyped), json!(3)), None);
        assert_eq!(
            check(sc(ScalarKind::Untyped), json!({"a": 1})).unwrap(),
            ".f: expected any scalar, got &{map[a:1]}"
        );
        assert_eq!(
            check(sc(ScalarKind::Untyped), json!([1])).unwrap(),
            ".f: expected any scalar, got &{[1]}"
        );
        assert_eq!(check(sc(ScalarKind::Any), json!({"a": 1})), None);
    }

    #[test]
    fn duplicate_associative_keys_are_rejected() {
        assert_eq!(
            check(keyed(), json!([{"name": "a"}, {"name": "a"}])).unwrap(),
            ".f: duplicate entries for key [name=\"a\"]"
        );
        assert_eq!(check(keyed(), json!([{"name": "a"}, {"name": "b"}])), None);
    }

    #[test]
    fn missing_associative_key_names_the_element() {
        assert_eq!(
            check(keyed(), json!([{"name": "a"}, {"v": 1}])).unwrap(),
            ".f: element 1: associative list with keys has an element that omits all key fields [\"name\"] (and doesn't have default values for any key fields)"
        );
    }

    #[test]
    fn missing_key_stops_the_list_but_keeps_earlier_errors() {
        // Element 0 is wrong, element 1 has no key, element 2 is never seen.
        let e = check(
            keyed(),
            json!([{"name": "a", "v": "x"}, {"v": 1}, {"name": 5}]),
        )
        .unwrap();
        assert_eq!(
            e,
            "errors:\n  .f[name=\"a\"].v: expected numeric (int or float), got string\n  .f: element 1: associative list with keys has an element that omits all key fields [\"name\"] (and doesn't have default values for any key fields)"
        );
    }

    #[test]
    fn key_default_stands_in_for_an_omitted_key() {
        let t = list(
            item(),
            ListKind::Map(vec![("name".into(), Some(json!("d")))]),
        );
        assert_eq!(check(t.clone(), json!([{"v": 1}])), None);
        assert_eq!(
            check(t, json!([{"v": 1}, {"name": "d"}])).unwrap(),
            ".f: duplicate entries for key [name=\"d\"]"
        );
    }

    #[test]
    fn keyed_list_elements_must_be_maps() {
        assert_eq!(
            check(keyed(), json!([null])).unwrap(),
            ".f: element 0: associative list with keys may not have a null element"
        );
        assert_eq!(
            check(keyed(), json!(["a"])).unwrap(),
            ".f: element 0: associative list with keys may not have non-map elements"
        );
    }

    fn set() -> Type {
        list(sc(ScalarKind::String), ListKind::Set)
    }

    /// `observedKeys.Has(pe)` (typed/validate.go:144-146) is `PathElement.Equals`,
    /// which compares set values by `value.Equals`: `1` and `1.0` duplicate.
    #[test]
    fn numeric_set_duplicates_follow_value_equality() {
        let ty = list(sc(ScalarKind::Numeric), ListKind::Set);
        assert_eq!(check(ty.clone(), json!([1, 2.5])), None);
        assert_eq!(
            check(ty.clone(), json!([1, 1.0])).unwrap(),
            ".f: duplicate entries for key [=1]"
        );
        assert_eq!(
            check(ty, json!([2.0, 2])).unwrap(),
            ".f: duplicate entries for key [=2]"
        );
    }

    /// `value.Equals` is not an equivalence above 2^53: the int `2^53+1` equals
    /// the float `2^53`, but not the int `2^53` (value/value.go:142-161).
    #[test]
    fn numeric_set_duplicates_above_2_pow_53() {
        let ty = list(sc(ScalarKind::Numeric), ListKind::Set);
        assert!(check(
            ty.clone(),
            json!([9007199254740993_i64, 9007199254740992.0_f64])
        )
        .is_some());
        assert!(check(
            ty.clone(),
            json!([9007199254740992.0_f64, 9007199254740993_i64])
        )
        .is_some());
        assert_eq!(
            check(ty, json!([9007199254740992_i64, 9007199254740993_i64])),
            None
        );
    }

    #[test]
    fn set_members_are_primitives() {
        assert_eq!(check(set(), json!(["a", "b"])), None);
        assert_eq!(
            check(set(), json!(["a", "a"])).unwrap(),
            ".f: duplicate entries for key [=\"a\"]"
        );
        assert_eq!(
            check(set(), json!(["a", null])).unwrap(),
            ".f: element 1: associative list without keys has an element that's an explicit null"
        );
        assert_eq!(
            check(set(), json!([{"a": 1}])).unwrap(),
            ".f: element 0: associative list without keys has an element that's a map type"
        );
        assert_eq!(
            check(set(), json!([["a"]])).unwrap(),
            ".f: element 0: not supported: associative list with lists as elements"
        );
    }

    #[test]
    fn closed_struct_rejects_undeclared_field() {
        let t = st(&[("a", sc(ScalarKind::String))], true, None);
        assert_eq!(check(t.clone(), json!({"a": "x"})), None);
        assert_eq!(
            check(t, json!({"a": "x", "b": 1})).unwrap(),
            ".f.b: field not declared in schema"
        );
    }

    #[test]
    fn additional_properties_validate_unknown_fields() {
        let t = st(
            &[("a", sc(ScalarKind::String))],
            false,
            Some(sc(ScalarKind::Numeric)),
        );
        assert_eq!(check(t.clone(), json!({"a": "x", "b": 1})), None);
        assert_eq!(
            check(t, json!({"a": "x", "b": "no"})).unwrap(),
            ".f.b: expected numeric (int or float), got string"
        );
    }

    #[test]
    fn preserve_unknown_subtree_is_accepted() {
        let t = st(&[("a", sc(ScalarKind::String))], false, None);
        assert_eq!(
            check(t, json!({"a": "x", "anything": {"deep": [1, {"x": 2}]}})),
            None
        );
        assert_eq!(check(Type::Deduced, json!({"x": [1, 2]})), None);
    }

    #[test]
    fn map_and_list_shape_errors() {
        let t = st(&[("a", sc(ScalarKind::String))], true, None);
        assert_eq!(check(t, json!("s")).unwrap(), ".f: expected map, got &{s}");
        assert_eq!(
            check(keyed(), json!("c1")).unwrap(),
            ".f: expected list, got &{c1}"
        );
        assert_eq!(check(keyed(), Value::Null), None);
    }

    #[test]
    fn several_errors_render_as_a_list() {
        let t = st(
            &[
                ("a", sc(ScalarKind::String)),
                ("b", sc(ScalarKind::Numeric)),
            ],
            true,
            None,
        );
        assert_eq!(
            check(t, json!({"a": 1, "b": "x", "c": 0})).unwrap(),
            "errors:\n  .f.a: expected string, got &value.valueUnstructured{Value:1}\n  .f.b: expected numeric (int or float), got string\n  .f.c: field not declared in schema"
        );
    }

    #[test]
    fn object_root_may_carry_metadata_undeclared() {
        let t = st(&[("spec", sc(ScalarKind::String))], true, None);
        assert_eq!(
            validate(
                &json!({"apiVersion": "v1", "kind": "K", "metadata": {"name": "n"}, "spec": "x"}),
                &t
            ),
            None
        );
    }
}

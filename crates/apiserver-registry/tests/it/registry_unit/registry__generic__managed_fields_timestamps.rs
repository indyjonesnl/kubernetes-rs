//! `IgnoreManagedFieldsTimestampsTransformer`
//! (`apiserver/pkg/endpoints/handlers/fieldmanager/equality.go`).

use kubernetes_rs_apiserver_registry::generic::managed_fields_timestamps::{
    equal_ignoring_value_at_path, ignore_managed_fields_timestamps,
};
use kubernetes_rs_common::resources::ConfigMap;
use serde_json::{json, Value};

const OLD_TIME: &str = "2020-01-01T00:00:00Z";
const NEW_TIME: &str = "2021-06-06T06:06:06Z";

/// `TestEqualIgnoringValueAtPath` (equality_test.go).
#[test]
fn equal_ignoring_value_at_path_table() {
    let obj = |env: &str, managed: Value, spec: Value| json!({"metadata": {"labels": {"env": env}, "managedFields": managed}, "spec": spec});
    let same = |spec: Value| obj("dev", json!([]), spec);
    let field = json!({"field": "value"});
    let cases = [
        ("identical", same(field.clone()), same(field.clone()), true),
        (
            "different metadata label value",
            same(field.clone()),
            obj("prod", json!([]), field.clone()),
            false,
        ),
        (
            "different spec value",
            same(json!({"field": "value1"})),
            same(json!({"field": "value2"})),
            false,
        ),
        (
            "extra spec field",
            same(json!({"field": "value1", "otherField": "other"})),
            same(json!({"field": "value1"})),
            false,
        ),
        (
            "different spec field",
            same(json!({"field": "value1"})),
            same(json!({"field": "value1", "otherField": "other"})),
            false,
        ),
        (
            "different managed fields should be ignored",
            obj("dev", json!([{"manager": "client1"}]), field.clone()),
            obj("dev", json!([{"manager": "client2"}]), field.clone()),
            true,
        ),
        (
            "wrong type for metadata result in differences being ignored",
            json!({"metadata": ["something"], "spec": field}),
            json!({"metadata": ["something else"], "spec": field}),
            true,
        ),
    ];
    let path = ["metadata", "managedFields"];
    for (name, a, b, want) in cases {
        assert_eq!(equal_ignoring_value_at_path(&a, &b, &path), want, "{name}");
        assert_eq!(equal_ignoring_value_at_path(&b, &a, &path), want, "{name}");
    }
}

fn config_map(time: &str, extra: Value) -> ConfigMap {
    let mut v = json!({
        "apiVersion": "v1", "kind": "ConfigMap",
        "metadata": {"name": "c", "managedFields": [{"manager": "m", "time": time}]},
    });
    v.as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    serde_json::from_value(v).unwrap()
}

fn time_after_transform(unstructured: bool) -> Value {
    let old = config_map(OLD_TIME, json!({}));
    let mut new = config_map(NEW_TIME, json!({"data": {}}));
    ignore_managed_fields_timestamps(&mut new, &old, unstructured).unwrap();
    serde_json::to_value(&new).unwrap()["metadata"]["managedFields"][0]["time"].clone()
}

/// A typed object compares with `equality.Semantic`: an empty map is a nil one.
/// An unstructured one does not (`len(aMap) != len(bMap)`, equality.go:94).
#[test]
fn nil_and_empty_differ_only_for_unstructured_objects() {
    assert_eq!(time_after_transform(false), json!(OLD_TIME));
    assert_eq!(time_after_transform(true), json!(NEW_TIME));
}

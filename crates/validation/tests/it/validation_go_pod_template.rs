//! Expected bytes come from upstream's own conversion and `json.Marshal`
//! (`conformance/oracle/gointernal`).

use kubernetes_rs_validation::go_pod_template::{go_json, semantically_equal};
use serde_json::{json, Value};

fn oracle() -> Value {
    serde_json::from_str(include_str!(
        "../../../../conformance/oracle/gointernal/expected.json"
    ))
    .unwrap()
}

fn cases() -> Vec<(String, Value, String)> {
    oracle()["cases"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| {
            let text = |k: &str| c[k].as_str().unwrap().to_string();
            (
                text("id"),
                serde_json::from_str(&text("v1")).unwrap(),
                text("internal"),
            )
        })
        .collect()
}

#[test]
fn committed_table_is_the_generated_one() {
    let table: Value =
        serde_json::from_str(include_str!("../../src/go_pod_template.json")).unwrap();
    assert_eq!(table, oracle()["schema"]);
}

#[test]
fn renders_like_go() {
    for (id, v1, internal) in cases() {
        assert_eq!(go_json(&v1), internal, "{id}");
    }
}

/// The same through our typed `PodTemplateSpec`, which is what validation holds.
#[test]
fn renders_like_go_after_a_typed_round_trip() {
    for (id, mut v1, _) in cases() {
        // Our `ObjectMeta` writes times to the second (#5831).
        if id == "fractional-first-second" {
            continue;
        }
        // Our `ObjectMeta` has no `selfLink`, which nothing sets or reads.
        for pointer in [
            "/metadata",
            "/spec/volumes/0/ephemeral/volumeClaimTemplate/metadata",
        ] {
            if let Some(meta) = v1.pointer_mut(pointer).and_then(Value::as_object_mut) {
                meta.remove("selfLink");
            }
        }
        let typed: kubernetes_rs_resources::PodTemplateSpec =
            serde_json::from_value(v1.clone()).unwrap();
        // `PodSpec::containers` is a plain `Vec`: absent reads back as empty.
        if v1.pointer("/spec/containers").is_none_or(Value::is_null) {
            v1["spec"]["containers"] = json!([]);
        }
        assert_eq!(
            go_json(&serde_json::to_value(&typed).unwrap()),
            go_json(&v1),
            "{id}"
        );
    }
}

#[test]
fn equality_is_semantic() {
    let template = |spec: Value| json!({ "spec": spec });
    let equal = |a: Value, b: Value| semantically_equal(&template(a), &template(b));
    assert!(equal(json!({}), json!({"volumes": [], "nodeSelector": {}})));
    assert!(equal(
        json!({}),
        json!({"securityContext": {}, "hostNetwork": false})
    ));
    // Quantities compare by value, not by how they were written.
    let requests = |q: &str| {
        json!({"volumes": [{"name": "d", "ephemeral": {"volumeClaimTemplate": {"spec":
            {"resources": {"requests": {"storage": q}}}}}}]})
    };
    assert!(equal(requests("1Gi"), requests("1073741824")));
    assert!(equal(requests("1"), requests("1000m")));
    assert!(!equal(requests("1Gi"), requests("1G")));
    // A written-out zero time is the zero value, and offsets do not matter.
    let at = |t: &str| json!({"metadata": {"creationTimestamp": t}});
    assert!(semantically_equal(&json!({}), &at("0001-01-01T00:00:00Z")));
    assert!(semantically_equal(
        &at("2020-01-02T04:04:05+01:00"),
        &at("2020-01-02T03:04:05Z")
    ));
    // Comparison and `IsZero` keep the nanoseconds `MarshalJSON` drops.
    assert!(!semantically_equal(
        &json!({}),
        &at("0001-01-01T00:00:00.5Z")
    ));
    assert!(!semantically_equal(
        &at("2020-01-02T03:04:05.5Z"),
        &at("2020-01-02T03:04:05Z")
    ));
    // A nil pointer is not a pointer to an empty value.
    assert!(!equal(json!({}), json!({"affinity": {}})));
    assert!(!equal(
        json!({}),
        json!({"terminationGracePeriodSeconds": 0})
    ));
}

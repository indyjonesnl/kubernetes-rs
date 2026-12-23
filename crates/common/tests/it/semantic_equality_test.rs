//! `equality.Semantic` over the JSON of built-in objects
//! (`apimachinery/third_party/forked/golang/reflect/deep_equal.go`,
//! `apimachinery/pkg/api/equality/semantic.go`).

use kubernetes_rs_common::equality::semantic_equal_ignoring_managed_fields_time as equal;
use serde_json::{json, Value};

fn pod(metadata: Value, spec: Value) -> Value {
    json!({"apiVersion": "v1", "kind": "Pod", "metadata": metadata, "spec": spec})
}

fn specs_equal(a: Value, b: Value) -> bool {
    let (a, b) = (pod(json!({}), a), pod(json!({}), b));
    let forward = equal(a.clone(), b.clone());
    assert_eq!(forward, equal(b, a), "not symmetric");
    forward
}

#[test]
fn nil_and_empty_maps_and_slices_are_equal_at_any_depth() {
    assert!(specs_equal(
        json!({"containers": [{"name": "c", "args": [], "ports": null,
                               "resources": {"limits": {}, "requests": null}}],
               "nodeSelector": {}, "tolerations": []}),
        json!({"containers": [{"name": "c"}]}),
    ));
    assert!(equal(
        pod(
            json!({"name": "p", "labels": {}, "annotations": {}}),
            json!({})
        ),
        pod(json!({"name": "p"}), json!({})),
    ));
    // Nil and empty inside a slice element of a map value.
    let csr = |extra: Value| {
        json!({"apiVersion": "certificates.k8s.io/v1", "kind": "CertificateSigningRequest",
               "spec": {"extra": extra}})
    };
    assert!(equal(csr(json!({"k": []})), csr(json!({"k": null}))));
    // A key with an empty value is still a key: the maps differ in length.
    assert!(!equal(csr(json!({"k": []})), csr(json!({}))));
}

#[test]
fn nil_pointer_differs_from_pointer_to_zero() {
    let volume = |source: Value| {
        let mut v = json!({"name": "v"});
        v.as_object_mut()
            .unwrap()
            .extend(source.as_object().unwrap().clone());
        json!({"volumes": [v]})
    };
    // *EmptyDirVolumeSource
    assert!(!specs_equal(
        volume(json!({"emptyDir": {}})),
        volume(json!({}))
    ));
    // *int64
    assert!(!specs_equal(json!({"activeDeadlineSeconds": 0}), json!({})));
    // *bool
    assert!(!specs_equal(
        json!({"automountServiceAccountToken": false}),
        json!({})
    ));
}

#[test]
fn unset_value_field_is_the_zero_value() {
    assert!(specs_equal(
        json!({"hostNetwork": false, "nodeName": "", "securityContext": {},
               "containers": [{"name": "c", "resources": {}, "stdin": false}]}),
        json!({"containers": [{"name": "c"}]}),
    ));
}

#[test]
fn quantities_compare_by_value() {
    let limits = |memory: &str, cpu: &str| {
        json!({"containers": [{"name": "c",
                "resources": {"limits": {"memory": memory, "cpu": cpu}}}]})
    };
    assert!(specs_equal(limits("1Gi", "1"), limits("1024Mi", "1000m")));
    assert!(!specs_equal(limits("1Gi", "1"), limits("1G", "1")));
}

#[test]
fn times_compare_by_instant_and_managed_fields_times_are_ignored() {
    let meta = |created: &str, time: &str, manager: &str| {
        pod(
            json!({"creationTimestamp": created,
                   "managedFields": [{"manager": manager, "time": time}]}),
            json!({}),
        )
    };
    assert!(equal(
        meta("2026-01-01T00:00:00Z", "2026-01-01T00:00:00Z", "m"),
        meta("2026-01-01T01:00:00+01:00", "2027-01-01T00:00:00Z", "m"),
    ));
    assert!(!equal(
        meta("2026-01-01T00:00:00Z", "2026-01-01T00:00:00Z", "m"),
        meta("2026-01-01T00:00:00Z", "2026-01-01T00:00:00Z", "n"),
    ));
}

//! `kubectl convert` (pkg/kubectl/cmd/convert/convert.go,
//! convert_test.go `TestConvertObject`).

use kubernetes_rs_kubectl::commands::convert::*;
use serde_json::json;

fn hpa_v1() -> serde_json::Value {
    json!({"apiVersion": "autoscaling/v1", "kind": "HorizontalPodAutoscaler",
        "metadata": {"name": "h"},
        "spec": {"scaleTargetRef": {"kind": "Deployment", "name": "d"}, "minReplicas": 1, "maxReplicas": 5, "targetCPUUtilizationPercentage": 80},
        "status": {"currentReplicas": 0, "desiredReplicas": 0, "currentCPUUtilizationPercentage": 40}})
}

fn pod() -> serde_json::Value {
    json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "p"}})
}

fn run(
    objs: &[serde_json::Value],
    ver: &str,
    force_list: bool,
) -> (anyhow::Result<serde_json::Value>, String) {
    let mut err = Vec::new();
    let r = convert_all(objs, ver, force_list, &mut err);
    (r, String::from_utf8(err).unwrap())
}

// convert_test.go "v1 HPA to v2beta1 HPA" / "v2beta1 HPA to v1 HPA", at v2.
#[test]
fn hpa_v1_to_v2_and_back() {
    let v2 = convert_object(&hpa_v1(), "autoscaling/v2").unwrap();
    assert_eq!(v2["apiVersion"], "autoscaling/v2");
    let m = &v2["spec"]["metrics"][0]["resource"];
    assert_eq!(m["name"], "cpu");
    assert_eq!(m["target"]["averageUtilization"], 80);
    assert!(v2["spec"].get("targetCPUUtilizationPercentage").is_none());
    assert_eq!(
        v2["status"]["currentMetrics"][0]["resource"]["current"]["averageUtilization"],
        40
    );
    // conversion.go:333-342: the raw current metrics are always kept in the
    // current-metrics annotation, so the round trip adds exactly that one.
    let mut back = convert_object(&v2, "autoscaling/v1").unwrap();
    let ann = back["metadata"]["annotations"]
        .as_object_mut()
        .unwrap()
        .remove("autoscaling.alpha.kubernetes.io/current-metrics");
    assert!(ann.is_some());
    back["metadata"]
        .as_object_mut()
        .unwrap()
        .remove("annotations");
    assert_eq!(back, hpa_v1());
}

// conversion.go:280-373: what v1 cannot hold goes to annotations and returns.
#[test]
fn hpa_v2_non_cpu_metrics_and_behavior_round_trip_through_annotations() {
    let mut v2 = convert_object(&hpa_v1(), "autoscaling/v2").unwrap();
    v2["spec"]["metrics"].as_array_mut().unwrap().push(json!(
        {"type": "Resource", "resource": {"name": "memory",
            "target": {"type": "Utilization", "averageUtilization": 50}}}));
    v2["spec"]["behavior"] = json!({"scaleDown": {"stabilizationWindowSeconds": 60}});
    let v1 = convert_object(&v2, "autoscaling/v1").unwrap();
    assert_eq!(v1["spec"]["targetCPUUtilizationPercentage"], 80);
    assert!(v1["spec"].get("behavior").is_none());
    let ann = &v1["metadata"]["annotations"];
    assert!(ann["autoscaling.alpha.kubernetes.io/metrics"]
        .as_str()
        .unwrap()
        .contains("memory"));
    assert!(ann["autoscaling.alpha.kubernetes.io/behavior"].is_string());
    assert!(ann["autoscaling.alpha.kubernetes.io/current-metrics"].is_string());
    let back = convert_object(&v1, "autoscaling/v2").unwrap();
    // conversion.go:380-395: annotation metrics first, then the CPU metric.
    let mut want = v2["spec"]["metrics"].as_array().unwrap().clone();
    want.rotate_left(1);
    assert_eq!(back["spec"]["metrics"], json!(want));
    assert_eq!(
        back["spec"]["behavior"]["scaleDown"]["stabilizationWindowSeconds"],
        60
    );
    assert!(back["metadata"].get("annotations").is_none());
}

// convert.go:168-173: no --output-version targets PrioritizedVersionsForGroup
// (autoscaling: v2 first), so a v1 HPA is converted, not cloned.
#[test]
fn default_version_is_the_prioritized_one() {
    let (r, err) = run(&[hpa_v1()], "", false);
    assert_eq!(err, "");
    let o = r.unwrap();
    assert_eq!(o["apiVersion"], "autoscaling/v2");
    assert_eq!(o["spec"]["metrics"][0]["resource"]["name"], "cpu");
    // core Pod is already at its only version.
    assert_eq!(run(&[pod()], "", false).0.unwrap(), pod());
}

// convert.go:188-195: a not-registered conversion error is printed and the
// rest of the objects are still converted.
#[test]
fn not_registered_conversion_warns_and_continues() {
    let (r, err) = run(&[pod(), hpa_v1()], "autoscaling/v2", false);
    let o = r.unwrap();
    assert!(
        err.starts_with("no kind \"Pod\" is registered for version \"autoscaling/v2\""),
        "{err}"
    );
    // one object left -> not wrapped in a List
    assert_eq!(o["kind"], "HorizontalPodAutoscaler");
    assert_eq!(o["apiVersion"], "autoscaling/v2");
}

// convert.go:157-166: kinds outside the scheme pass through as runtime.Unknown
// when a version is given, and yield nothing when it is not.
#[test]
fn unregistered_kinds_pass_through_or_are_dropped() {
    let cr = json!({"apiVersion": "example.com/v1", "kind": "Widget", "metadata": {"name": "w"}});
    let (r, err) = run(&[cr.clone(), hpa_v1()], "autoscaling/v2", false);
    assert_eq!(err, "");
    let l = r.unwrap();
    assert_eq!(l["kind"], "List");
    assert_eq!(l["items"][0], cr);
    assert_eq!(l["items"][1]["apiVersion"], "autoscaling/v2");
    let (r, _) = run(&[cr, hpa_v1()], "", false);
    assert_eq!(r.unwrap()["kind"], "HorizontalPodAutoscaler");
}

// An explicit version is a single candidate: its error is returned.
#[test]
fn explicit_unimplemented_conversion_is_an_error_not_a_clone() {
    let d = json!({"apiVersion": "apps/v1beta1", "kind": "Deployment", "metadata": {"name": "d"}});
    let (r, _) = run(&[d], "apps/v1", false);
    assert!(r.unwrap_err().to_string().contains("not implemented"));
}

// convert.go:260,281-300: the default candidates are the group's prioritized
// versions. apps/v1 comes first and we cannot convert to it: explicit error,
// not a "successful" identity at the old version.
#[test]
fn default_version_unsupported_newer_candidate_is_an_error() {
    let d = json!({"apiVersion": "apps/v1beta1", "kind": "Deployment", "metadata": {"name": "d"}});
    let (r, _) = run(&[d], "", false);
    assert!(r.unwrap_err().to_string().contains("not implemented"));
}

// An object already at the first (newest) candidate is identity.
#[test]
fn default_version_identity_at_the_newest_candidate() {
    let d = json!({"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": "d"}});
    let (r, err) = run(std::slice::from_ref(&d), "", false);
    assert_eq!(err, "");
    assert_eq!(r.unwrap(), d);
}

// Earlier candidates where the kind is not registered (admissionregistration
// v1 has no MutatingAdmissionPolicy) are skipped; a later one succeeds.
#[test]
fn default_version_skips_candidates_without_the_kind() {
    let m = json!({"apiVersion": "admissionregistration.k8s.io/v1beta1",
        "kind": "MutatingAdmissionPolicy", "metadata": {"name": "m"}});
    let (r, err) = run(std::slice::from_ref(&m), "", false);
    assert_eq!(err, "");
    assert_eq!(r.unwrap(), m);
}

// convert.go:108-138 and the singleItemImplied rule.
#[test]
fn list_wrapping_and_validation() {
    assert_eq!(
        run(&[], "", false).0.unwrap_err().to_string(),
        "no objects passed to convert"
    );
    let (r, _) = run(&[hpa_v1()], "autoscaling/v2", true);
    let l = r.unwrap();
    assert_eq!(
        (l["apiVersion"].as_str(), l["kind"].as_str()),
        (Some("v1"), Some("List"))
    );
    assert_eq!(l["items"][0]["apiVersion"], "autoscaling/v2");
    assert!(run(&[hpa_v1()], "a/b/c", false).0.is_err());
    let (r, _) = run(&[hpa_v1(), pod()], "", false);
    assert_eq!(r.unwrap()["items"].as_array().unwrap().len(), 2);
}

// cli-runtime FlattenListVisitor: list inputs become their items.
#[test]
fn flatten_expands_lists_recursively() {
    let list = json!({"apiVersion": "v1", "kind": "List", "items": [pod(), hpa_v1()]});
    let podlist = json!({"apiVersion": "v1", "kind": "PodList",
        "items": [{"metadata": {"name": "q"}}]});
    let flat = flatten(vec![list, podlist, hpa_v1()]);
    assert_eq!(flat.len(), 4);
    assert_eq!(flat[0], pod());
    assert_eq!(flat[2]["kind"], "Pod");
    assert_eq!(flat[2]["apiVersion"], "v1");
    // a one-item List input is unwrapped to a single object unless forced
    let one = flatten(vec![
        json!({"apiVersion": "v1", "kind": "List", "items": [hpa_v1()]}),
    ]);
    let (r, _) = run(&one, "", false);
    assert_eq!(r.unwrap()["kind"], "HorizontalPodAutoscaler");
}

// A typed list is a list through its `Items` field (`meta.IsListType`), so one
// with `items: null` or none flattens to nothing, and `Run` then fails
// (convert.go:172 "no objects passed to convert").
#[test]
fn flatten_empty_typed_lists_yield_no_objects() {
    for list in [
        json!({"apiVersion": "v1", "kind": "PodList", "items": null}),
        json!({"apiVersion": "v1", "kind": "PodList"}),
        json!({"apiVersion": "v1", "kind": "List"}),
    ] {
        let flat = flatten(vec![list.clone()]);
        assert!(flat.is_empty(), "{list}: {flat:?}");
        let e = run(&flat, "", true).0.unwrap_err().to_string();
        assert_eq!(e, "no objects passed to convert");
        // The input check precedes the output version parse (convert.go:171-180).
        let e = run(&flat, "a/b/c", true).0.unwrap_err().to_string();
        assert_eq!(e, "no objects passed to convert");
    }
}

// An unregistered kind decodes as unstructured, which is a list only if
// `items` is an array (unstructured.go `IsList`).
#[test]
fn flatten_keeps_an_unregistered_list_kind_without_items() {
    let custom = json!({"apiVersion": "example.com/v1", "kind": "FooList", "items": null});
    assert_eq!(flatten(vec![custom.clone()]), [custom]);
}

//! `kubectl convert` (pkg/kubectl/cmd/convert/convert.go).

use kubernetes_rs_kubectl::commands::convert::*;
use serde_json::json;

fn hpa_v1() -> serde_json::Value {
    json!({"apiVersion": "autoscaling/v1", "kind": "HorizontalPodAutoscaler",
        "metadata": {"name": "h"},
        "spec": {"scaleTargetRef": {"kind": "Deployment", "name": "d"}, "maxReplicas": 5, "targetCPUUtilizationPercentage": 80},
        "status": {"currentCPUUtilizationPercentage": 40}})
}

#[test]
fn hpa_v1_to_v2_and_back() {
    let v2 = convert_object(&hpa_v1(), "autoscaling/v2").unwrap();
    assert_eq!(v2["apiVersion"], "autoscaling/v2");
    assert_eq!(
        v2["spec"]["metrics"][0]["resource"]["target"]["averageUtilization"],
        80
    );
    assert!(v2["spec"].get("targetCPUUtilizationPercentage").is_none());
    assert_eq!(convert_object(&v2, "autoscaling/v1").unwrap(), hpa_v1());
}

#[test]
fn identity_and_unregistered() {
    assert_eq!(
        convert_object(&hpa_v1(), "autoscaling/v1").unwrap(),
        hpa_v1()
    );
    let e = convert_object(&json!({"apiVersion": "v1", "kind": "Pod"}), "apps/v1").unwrap_err();
    assert!(
        e.to_string()
            .starts_with("no kind \"Pod\" is registered for version \"apps/v1\""),
        "{e}"
    );
}

#[test]
fn v2_with_non_cpu_metrics_cannot_go_to_v1() {
    let mut v2 = convert_object(&hpa_v1(), "autoscaling/v2").unwrap();
    v2["spec"]["metrics"].as_array_mut().unwrap().push(json!({"type": "Resource", "resource": {"name": "memory", "target": {"type": "Utilization", "averageUtilization": 50}}}));
    assert!(convert_object(&v2, "autoscaling/v1").is_err());
}

#[test]
fn convert_all_wraps_lists_and_validates() {
    assert_eq!(
        convert_all(&[], "", false).unwrap_err().to_string(),
        "no objects passed to convert"
    );
    assert_eq!(convert_all(&[hpa_v1()], "", false).unwrap(), hpa_v1());
    let l = convert_all(&[hpa_v1()], "autoscaling/v2", true).unwrap();
    assert_eq!(l["kind"], "List");
    assert_eq!(l["items"][0]["apiVersion"], "autoscaling/v2");
    assert!(convert_all(&[hpa_v1()], "a/b/c", false).is_err());
}

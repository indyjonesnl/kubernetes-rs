//! The scale target of a custom resource is read and written through its CRD's
//! `scale` subresource (horizontal.go:793-815).

use kubernetes_rs_common::resources::{CrossVersionObjectReference, HorizontalPodAutoscaler};
use kubernetes_rs_controller_hpa::hpa::HorizontalPodAutoscalerController;
use kubernetes_rs_storage::{build_key, MemoryStorage, Storage};
use serde_json::{json, Value};
use std::sync::Arc;

#[tokio::test]
async fn custom_resource_is_scaled_through_its_scale_paths() {
    let storage = Arc::new(MemoryStorage::new());
    let crd = json!({
        "apiVersion": "apiextensions.k8s.io/v1",
        "kind": "CustomResourceDefinition",
        "metadata": {"name": "widgets.example.com"},
        "status": {
            "acceptedNames": {"kind": "Widget", "plural": "widgets"},
            "conditions": [{"type": "Established", "status": "True"}]
        },
        "spec": {
            "group": "example.com",
            "names": {"kind": "Widget", "plural": "widgets"},
            "versions": [{"name": "v1", "served": true, "subresources": {"scale": {
                "specReplicasPath": ".spec.size",
                "statusReplicasPath": ".status.size"
            }}}]
        }
    });
    let crd_key = build_key("customresourcedefinitions", None, "widgets.example.com");
    let _: Value = storage.create(&crd_key, &crd).await.unwrap();
    let key = build_key("example_com_widgets", Some("default"), "w");
    let widget = json!({
        "apiVersion": "example.com/v1",
        "kind": "Widget",
        "metadata": {"name": "w", "namespace": "default"},
        "spec": {"size": 2},
        "status": {"size": 2}
    });
    let _: Value = storage.create(&key, &widget).await.unwrap();

    let hpa = HorizontalPodAutoscalerController::new(storage.clone());
    let target = CrossVersionObjectReference {
        kind: "Widget".to_string(),
        name: "w".to_string(),
        api_version: Some("example.com/v1".to_string()),
    };
    assert_eq!(
        hpa.get_current_replicas("default", &target).await.unwrap(),
        2
    );
    hpa.scale_target("default", &target, 5).await.unwrap();
    let stored: Value = storage.get(&key).await.unwrap();
    assert_eq!(stored["spec"]["size"], 5);

    let unknown = CrossVersionObjectReference {
        kind: "Gadget".to_string(),
        ..target
    };
    let error = hpa
        .get_current_replicas("default", &unknown)
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("no matches for kind \"Gadget\""),
        "{error}"
    );
}

/// horizontal.go:405-411: the scale's selector string does not parse.
#[tokio::test]
async fn an_unparsable_scale_selector_is_refused() {
    let storage = Arc::new(MemoryStorage::new());
    let crd = json!({
        "apiVersion": "apiextensions.k8s.io/v1",
        "kind": "CustomResourceDefinition",
        "metadata": {"name": "widgets.example.com"},
        "status": {
            "acceptedNames": {"kind": "Widget", "plural": "widgets"},
            "conditions": [{"type": "Established", "status": "True"}]
        },
        "spec": {
            "group": "example.com",
            "names": {"kind": "Widget", "plural": "widgets"},
            "versions": [{"name": "v1", "served": true, "subresources": {"scale": {
                "specReplicasPath": ".spec.size",
                "statusReplicasPath": ".status.size",
                "labelSelectorPath": ".status.selector"
            }}}]
        }
    });
    let crd_key = build_key("customresourcedefinitions", None, "widgets.example.com");
    let _: Value = storage.create(&crd_key, &crd).await.unwrap();
    let widget = json!({
        "apiVersion": "example.com/v1",
        "kind": "Widget",
        "metadata": {"name": "w", "namespace": "default"},
        "spec": {"size": 2},
        "status": {"size": 2, "selector": "app in ("}
    });
    let key = build_key("example_com_widgets", Some("default"), "w");
    let _: Value = storage.create(&key, &widget).await.unwrap();
    let hpa: HorizontalPodAutoscaler = serde_json::from_value(json!({
        "apiVersion": "autoscaling/v2",
        "kind": "HorizontalPodAutoscaler",
        "metadata": {"name": "w", "namespace": "default"},
        "spec": {
            "scaleTargetRef": {"apiVersion": "example.com/v1", "kind": "Widget", "name": "w"},
            "maxReplicas": 10
        }
    }))
    .unwrap();
    let hpa_key = build_key("horizontalpodautoscalers", Some("default"), "w");
    let _: HorizontalPodAutoscaler = storage.create(&hpa_key, &hpa).await.unwrap();

    HorizontalPodAutoscalerController::new(storage.clone())
        .reconcile_all()
        .await
        .unwrap();

    let got: HorizontalPodAutoscaler = storage.get(&hpa_key).await.unwrap();
    let conditions = got.status.unwrap().conditions.unwrap();
    let active = conditions
        .iter()
        .find(|c| c.condition_type == "ScalingActive")
        .unwrap();
    assert_eq!(active.reason.as_deref(), Some("InvalidSelector"));
}

/// A CRD serving `scale` in `versions` (name, specReplicasPath), and its
/// object `w` with `status`.
async fn widget(versions: &[(&str, &str)], status: Value) -> Arc<MemoryStorage> {
    let storage = Arc::new(MemoryStorage::new());
    let versions: Vec<Value> = versions
        .iter()
        .map(|(name, spec_path)| {
            json!({"name": name, "served": true, "subresources": {"scale": {
                "specReplicasPath": spec_path,
                "statusReplicasPath": ".status.size",
                "labelSelectorPath": ".status.selector"
            }}})
        })
        .collect();
    let crd = json!({
        "apiVersion": "apiextensions.k8s.io/v1",
        "kind": "CustomResourceDefinition",
        "metadata": {"name": "widgets.example.com"},
        "status": {
            "acceptedNames": {"kind": "Widget", "plural": "widgets"},
            "conditions": [{"type": "Established", "status": "True"}]
        },
        "spec": {
            "group": "example.com",
            "names": {"kind": "Widget", "plural": "widgets"},
            "versions": versions
        }
    });
    let crd_key = build_key("customresourcedefinitions", None, "widgets.example.com");
    let _: Value = storage.create(&crd_key, &crd).await.unwrap();
    let widget = json!({
        "apiVersion": "example.com/v1",
        "kind": "Widget",
        "metadata": {"name": "w", "namespace": "default"},
        "spec": {"size": 2, "old": 7},
        "status": status
    });
    let key = build_key("example_com_widgets", Some("default"), "w");
    let _: Value = storage.create(&key, &widget).await.unwrap();
    storage
}

fn widget_ref() -> CrossVersionObjectReference {
    CrossVersionObjectReference {
        kind: "Widget".to_string(),
        name: "w".to_string(),
        api_version: Some("example.com/v1".to_string()),
    }
}

/// The preferred version comes first, whatever order the CRD declares
/// (restmapper/discovery.go).
#[tokio::test]
async fn the_preferred_version_serves_the_scale() {
    let storage = widget(&[("v1beta1", ".spec.old"), ("v1", ".spec.size")], json!({})).await;
    let hpa = HorizontalPodAutoscalerController::new(storage);
    assert_eq!(
        hpa.get_current_replicas("default", &widget_ref())
            .await
            .unwrap(),
        2
    );
}

/// `scaleFromCustomResource` returns `NestedInt64`'s error (etcd.go:262-309).
#[tokio::test]
async fn a_scale_field_of_the_wrong_type_is_an_error() {
    let storage = widget(&[("v1", ".spec.size")], json!({"size": "two"})).await;
    let hpa = HorizontalPodAutoscalerController::new(storage);
    let error = hpa
        .get_current_replicas("default", &widget_ref())
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains(".status.size accessor error: two is of the type string, expected int64"),
        "{error}"
    );
}

/// `retry.RetryOnConflict(retry.DefaultRetry)` (horizontal.go:896-922).
#[tokio::test]
async fn a_conflicting_scale_update_is_retried_five_times() {
    let storage = widget(&[("v1", ".spec.size")], json!({})).await;
    let hpa = HorizontalPodAutoscalerController::new(storage.clone());
    storage.inject_conflicts(4);
    hpa.scale_target("default", &widget_ref(), 5).await.unwrap();
    let key = build_key("example_com_widgets", Some("default"), "w");
    let stored: Value = storage.get(&key).await.unwrap();
    assert_eq!(stored["spec"]["size"], 5);

    storage.inject_conflicts(5);
    assert!(hpa.scale_target("default", &widget_ref(), 6).await.is_err());
}

/// `labels.Parse` takes `>` and `<` (horizontal.go:403).
#[tokio::test]
async fn a_greater_than_selector_is_accepted() {
    let storage = widget(
        &[("v1", ".spec.size")],
        json!({"size": 2, "selector": "weight>5,tier<3"}),
    )
    .await;
    let hpa: HorizontalPodAutoscaler = serde_json::from_value(json!({
        "apiVersion": "autoscaling/v2",
        "kind": "HorizontalPodAutoscaler",
        "metadata": {"name": "w", "namespace": "default"},
        "spec": {
            "scaleTargetRef": {"apiVersion": "example.com/v1", "kind": "Widget", "name": "w"},
            "maxReplicas": 10
        }
    }))
    .unwrap();
    let hpa_key = build_key("horizontalpodautoscalers", Some("default"), "w");
    let _: HorizontalPodAutoscaler = storage.create(&hpa_key, &hpa).await.unwrap();

    HorizontalPodAutoscalerController::new(storage.clone())
        .reconcile_all()
        .await
        .unwrap();

    let got: HorizontalPodAutoscaler = storage.get(&hpa_key).await.unwrap();
    let conditions = got.status.unwrap().conditions.unwrap();
    // No metric to read, so the sync ends at the scale: a refused selector
    // would add `ScalingActive`.
    let set: Vec<_> = conditions
        .iter()
        .map(|c| (c.condition_type.as_str(), c.reason.as_deref()))
        .collect();
    assert_eq!(set, [("AbleToScale", Some("SucceededGetScale"))]);
}

/// `scaleFromCustomResource` converts with `int32(...)`, which wraps
/// (etcd.go:296-300).
#[tokio::test]
async fn scale_replicas_wrap_to_int32() {
    let storage = widget(
        &[("v1", ".status.size")],
        json!({"size": 4_294_967_299_i64}),
    )
    .await;
    let hpa = HorizontalPodAutoscalerController::new(storage);
    assert_eq!(
        hpa.get_current_replicas("default", &widget_ref())
            .await
            .unwrap(),
        3
    );
}

/// `NestedFieldNoCopy` finds nothing under a null (helpers.go:50-69).
#[tokio::test]
async fn a_null_status_has_no_replicas() {
    let storage = widget(&[("v1", ".spec.size")], Value::Null).await;
    let hpa = HorizontalPodAutoscalerController::new(storage);
    assert_eq!(
        hpa.get_current_replicas("default", &widget_ref())
            .await
            .unwrap(),
        2
    );
}

/// customresource_discovery_controller.go `sync` skips a CRD that is not
/// Established, so it has no REST mapping.
#[tokio::test]
async fn an_unestablished_crd_has_no_mapping() {
    let storage = widget(&[("v1", ".spec.size")], json!({})).await;
    let key = build_key("customresourcedefinitions", None, "widgets.example.com");
    let mut crd: Value = storage.get(&key).await.unwrap();
    crd["status"]["conditions"][0]["status"] = "False".into();
    let _: Value = storage.update(&key, &crd).await.unwrap();

    let hpa = HorizontalPodAutoscalerController::new(storage);
    let error = hpa
        .get_current_replicas("default", &widget_ref())
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("no matches for kind \"Widget\""),
        "{error}"
    );
}

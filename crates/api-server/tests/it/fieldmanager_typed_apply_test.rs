//! Typed validation of an applied configuration (`structuredmerge.go:133-136`,
//! `ObjectToTyped(patchObj)`) against the schemas the api-server builds:
//! every vendored built-in kind resolves to a definition, valid bodies are
//! accepted, and the complete error strings are pinned (the oracle test cuts
//! them at Go's `, got `).

use std::path::PathBuf;
use std::sync::Arc;

use kubernetes_rs_common::fieldmanager::schema::Type;
use kubernetes_rs_common::fieldmanager::versionconverter::UpdateFailure;
use kubernetes_rs_common::fieldmanager::{FieldManager, ResetFields};
use kubernetes_rs_common::resources::CustomResourceDefinition;
use serde_json::{json, Value};

fn builtin(api_version: &str, kind: &str) -> Arc<Type> {
    kubernetes_rs_api_server::fieldmanager::schemas::builtin(api_version, kind)
        .unwrap_or_else(|| panic!("no schema for {api_version} {kind}"))
}

fn apply_with(schema: Option<Arc<Type>>, body: &Value) -> Result<Value, UpdateFailure> {
    let api_version = body["apiVersion"].as_str().unwrap_or_default();
    let kind = body["kind"].as_str().unwrap_or_default();
    FieldManager::new(api_version, None, ResetFields::new())
        .with_schema(schema)
        .with_gvk(api_version, kind)
        .apply_value(None, body, "m", false)
}

fn apply_builtin(body: Value) -> Result<Value, UpdateFailure> {
    let schema = builtin(
        body["apiVersion"].as_str().unwrap(),
        body["kind"].as_str().unwrap(),
    );
    apply_with(Some(schema), &body)
}

fn message(r: Result<Value, UpdateFailure>) -> String {
    match r {
        Err(UpdateFailure::Convert(m) | UpdateFailure::BadRequest(m)) => m,
        other => panic!("expected an error, got {other:?}"),
    }
}

/// Every `x-kubernetes-group-version-kind` of every vendored document has a
/// type, as `NewTypeConverter` has one per served model.
#[test]
fn every_vendored_builtin_kind_resolves_to_a_definition() {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("openapi/upstream/v1.35");
    let mut checked = 0;
    for entry in std::fs::read_dir(&dir).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy().to_string();
        let Some(stem) = name.strip_suffix(".schemas.json") else {
            continue;
        };
        let (group, version) = stem.split_once("__").unwrap();
        let group = if group == "api" { "" } else { group };
        let doc: Value = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        let schemas = doc
            .get("components")
            .and_then(|c| c.get("schemas"))
            .unwrap_or(&doc);
        for (def, node) in schemas.as_object().unwrap() {
            for gvk in node
                .get("x-kubernetes-group-version-kind")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                if gvk["group"].as_str().unwrap_or_default() != group
                    || gvk["version"].as_str() != Some(version)
                {
                    continue;
                }
                let kind = gvk["kind"].as_str().unwrap();
                let api_version = if group.is_empty() {
                    version.to_string()
                } else {
                    format!("{group}/{version}")
                };
                assert!(
                    kubernetes_rs_api_server::fieldmanager::schemas::builtin(&api_version, kind)
                        .is_some(),
                    "{api_version} {kind} ({def}) has no schema"
                );
                checked += 1;
            }
        }
    }
    assert!(checked > 150, "only {checked} kinds enumerated");
}

#[test]
fn pod_spec_and_status_are_accepted() {
    apply_builtin(json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p", "namespace": "n", "labels": {"a": "b"}, "creationTimestamp": null,
                     "ownerReferences": [{"apiVersion": "v1", "kind": "ReplicaSet", "name": "r", "uid": "u", "controller": true}]},
        "spec": {
            "containers": [{
                "name": "c", "image": "i", "args": ["a"],
                "ports": [{"containerPort": 80, "protocol": "TCP"}],
                "env": [{"name": "E", "value": "v"}],
                "resources": {"limits": {"cpu": "100m", "memory": "64Mi"}, "requests": {"cpu": 1}},
                "livenessProbe": {"httpGet": {"port": "http", "path": "/"}, "periodSeconds": 3},
                "readinessProbe": {"httpGet": {"port": 8080}}
            }],
            "nodeSelector": {"k": "v"},
            "tolerations": [{"operator": "Exists"}],
            "volumes": [{"name": "v", "emptyDir": {"sizeLimit": "1Gi"}}]
        },
        "status": {
            "phase": "Running",
            "conditions": [{"type": "Ready", "status": "True", "lastTransitionTime": "2024-01-01T00:00:00Z"}],
            "containerStatuses": [{"name": "c", "ready": true, "restartCount": 0, "image": "i", "imageID": "x",
                                   "state": {"running": {"startedAt": "2024-01-01T00:00:00Z"}}}]
        }
    }))
    .unwrap();
}

#[test]
fn service_ports_associative_list_is_accepted() {
    apply_builtin(json!({
        "apiVersion": "v1", "kind": "Service", "metadata": {"name": "s"},
        "spec": {"selector": {"a": "b"}, "clusterIP": "10.0.0.1",
                 "ports": [{"port": 80, "protocol": "TCP", "targetPort": 8080},
                           {"port": 80, "protocol": "UDP", "targetPort": "dns"}]}
    }))
    .unwrap();
}

#[test]
fn configmap_data_is_accepted_and_typed() {
    apply_builtin(json!({
        "apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "c"},
        "data": {"a": "1"}, "binaryData": {"b": "aGk="}, "immutable": true
    }))
    .unwrap();
}

#[test]
fn raw_extension_is_untyped() {
    apply_builtin(json!({
        "apiVersion": "apps/v1", "kind": "ControllerRevision", "metadata": {"name": "r"}, "revision": 1,
        "data": {"any": {"nested": [1, {"x": "y"}]}, "n": 1.5}
    }))
    .unwrap();
}

fn crd(spec_extra: Value, schema: Value) -> CustomResourceDefinition {
    let mut spec = json!({
        "group": "example.com",
        "names": {"kind": "Widget", "listKind": "WidgetList", "plural": "widgets", "singular": "widget"},
        "scope": "Namespaced",
        "versions": [{"name": "v1", "served": true, "storage": true,
                      "schema": {"openAPIV3Schema": schema}}]
    });
    for (k, v) in spec_extra.as_object().unwrap() {
        spec[k] = v.clone();
    }
    serde_json::from_value(json!({
        "apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition",
        "metadata": {"name": "widgets.example.com"}, "spec": spec
    }))
    .unwrap()
}

fn crd_schema(crd: &CustomResourceDefinition) -> Arc<Type> {
    let s =
        kubernetes_rs_api_server::handlers::custom_resource::serving_structural_schema(crd, "v1")
            .expect("structural schema");
    Arc::new(Type::from_structural_preserving(
        &s,
        crd.spec.preserve_unknown_fields == Some(true),
    ))
}

fn widget(spec: Value) -> Value {
    json!({"apiVersion": "example.com/v1", "kind": "Widget", "metadata": {"name": "w"}, "spec": spec})
}

#[test]
fn crd_preserve_unknown_fields_subtree_is_accepted() {
    let c = crd(
        json!({}),
        json!({"type": "object", "properties": {"spec": {"type": "object", "properties": {
            "name": {"type": "string"},
            "free": {"type": "object", "x-kubernetes-preserve-unknown-fields": true},
            "typed": {"type": "object", "x-kubernetes-preserve-unknown-fields": true,
                      "properties": {"a": {"type": "string"}}}
        }}}}),
    );
    let t = Some(crd_schema(&c));
    apply_with(
        t.clone(),
        &widget(json!({"name": "a", "free": {"x": [1, {"y": 2}]},
                                          "typed": {"a": "s", "extra": 1}})),
    )
    .unwrap();
    // Undeclared outside the preserving subtree is still an error.
    assert_eq!(
        message(apply_with(t, &widget(json!({"nope": 1})))),
        "failed to create typed patch object (/w; example.com/v1, Kind=Widget): .spec.nope: field not declared in schema"
    );
}

#[test]
fn crd_spec_preserve_unknown_fields_accepts_unknown_everywhere() {
    let c = crd(
        json!({"preserveUnknownFields": true}),
        json!({"type": "object", "properties": {"spec": {"type": "object", "properties": {
            "name": {"type": "string"}}}}}),
    );
    apply_with(
        Some(crd_schema(&c)),
        &widget(json!({"name": "a", "other": {"k": 1}})),
    )
    .unwrap();
}

#[test]
fn crd_additional_properties_and_int_or_string() {
    let c = crd(
        json!({}),
        json!({"type": "object", "properties": {"spec": {"type": "object", "properties": {
            "counts": {"type": "object", "additionalProperties": {"type": "integer"}},
            "mixed": {"type": "object", "properties": {"a": {"type": "string"}},
                      "additionalProperties": {"type": "integer"}},
            "port": {"x-kubernetes-int-or-string": true, "anyOf": [{"type": "integer"}, {"type": "string"}]},
            "when": {"type": "string", "format": "date-time"}
        }}}}),
    );
    let t = Some(crd_schema(&c));
    apply_with(
        t.clone(),
        &widget(
            json!({"counts": {"a": 1, "b": 2}, "mixed": {"a": "x", "z": 3},
                                          "port": "http", "when": "2024-01-01T00:00:00Z"}),
        ),
    )
    .unwrap();
    apply_with(t.clone(), &widget(json!({"port": 80}))).unwrap();
    assert_eq!(
        message(apply_with(t.clone(), &widget(json!({"counts": {"a": "x"}})))),
        "failed to create typed patch object (/w; example.com/v1, Kind=Widget): .spec.counts.a: expected numeric (int or float), got string"
    );
    // Named fields plus an element type: undeclared fields use the element type.
    assert_eq!(
        message(apply_with(t, &widget(json!({"mixed": {"z": "no"}})))),
        "failed to create typed patch object (/w; example.com/v1, Kind=Widget): .spec.mixed.z: expected numeric (int or float), got string"
    );
}

#[test]
fn complete_error_strings() {
    let cm = |extra: Value| {
        let mut b = json!({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "c"}});
        for (k, v) in extra.as_object().unwrap() {
            b[k] = v.clone();
        }
        b
    };
    assert_eq!(
        message(apply_builtin(cm(json!({"data": "not-a-map"})))),
        "failed to create typed patch object (/c; /v1, Kind=ConfigMap): .data: expected map, got &{not-a-map}"
    );
    assert_eq!(
        message(apply_builtin(cm(json!({"data": {"a": 5}})))),
        "failed to create typed patch object (/c; /v1, Kind=ConfigMap): .data.a: expected string, got &value.valueUnstructured{Value:5}"
    );
    assert_eq!(
        message(apply_builtin(cm(json!({"nope": "x"})))),
        "failed to create typed patch object (/c; /v1, Kind=ConfigMap): .nope: field not declared in schema"
    );
    let mut with_mf = cm(json!({}));
    with_mf["metadata"]["managedFields"] = json!([]);
    assert!(matches!(
        apply_builtin(with_mf),
        Err(UpdateFailure::BadRequest(m)) if m == "metadata.managedFields must be nil"
    ));
    // The served kind is ConfigMap whatever the body says.
    let mut wrong = cm(json!({}));
    wrong["kind"] = json!("Secret");
    assert!(matches!(
        FieldManager::new("v1", None, ResetFields::new())
            .with_schema(Some(builtin("v1", "ConfigMap")))
            .with_gvk("v1", "ConfigMap")
            .apply_value(None, &wrong, "m", false),
        Err(UpdateFailure::BadRequest(m)) if m == "invalid object type: /v1, Kind=Secret"
    ));
    let dep = |containers: Value| {
        json!({"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": "d", "namespace": "ns"},
               "spec": {"selector": {"matchLabels": {"a": "b"}},
                        "template": {"metadata": {"labels": {"a": "b"}}, "spec": {"containers": containers}}}})
    };
    assert_eq!(
        message(apply_builtin(dep(json!("c1")))),
        "failed to create typed patch object (ns/d; apps/v1, Kind=Deployment): .spec.template.spec.containers: expected list, got &{c1}"
    );
    assert_eq!(
        message(apply_builtin(dep(json!([{"name": "c1", "image": "a"}, {"name": "c1", "image": "b"}])))),
        "failed to create typed patch object (ns/d; apps/v1, Kind=Deployment): .spec.template.spec.containers: duplicate entries for key [name=\"c1\"]"
    );
    // `name` has a schema default, so an item without it is keyed by "" (not an
    // error); the omitted-all-keys error is covered in fieldmanager__validate.
    apply_builtin(dep(json!([{"image": "a"}]))).unwrap();
}

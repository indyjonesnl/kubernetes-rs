//! `ObjectFieldSelector.apiVersion` is defaulted to "v1" before validation
//! (`SetDefaults_ObjectFieldSelector`, pkg/apis/core/v1/defaults.go:355-359), so
//! a `fieldRef` that omits it is valid on every path that runs the registry
//! pipeline (decode-time defaulting, then `before_create` / `before_update`),
//! pod templates included. The validator itself sees the defaulted value and,
//! like upstream's `validateObjectFieldSelector` (validation.go:2858), answers
//! an empty one with Required and a bad one with
//! "error converting fieldPath: unsupported pod version".

use kubernetes_rs_apiserver_registry::rest::before_create;
use kubernetes_rs_apiserver_registry::rest::before_update;
use kubernetes_rs_apiserver_registry::rest::fill_object_meta_system_fields;
use kubernetes_rs_apiserver_registry::rest::Object;
use kubernetes_rs_apiserver_registry::rest::RequestContext;
use kubernetes_rs_apiserver_registry::rest::RestCreateStrategy;
use kubernetes_rs_apiserver_registry::rest::RestUpdateStrategy;
use kubernetes_rs_common::resources as res;
use serde_json::{json, Value};

/// Decode, default (`conv`), then create (and update against itself when
/// `update`). Returns the error text of the first failing step, or "".
async fn run<T, S>(obj: Value, conv: fn(&mut T), strat: &S, update: bool) -> String
where
    T: Object,
    S: RestCreateStrategy<T> + RestUpdateStrategy<T>,
{
    let ctx = RequestContext::new(Some("default"));
    let mut new: T = serde_json::from_value(obj.clone()).expect("decodes");
    conv(&mut new);
    fill_object_meta_system_fields(new.metadata_mut());
    if let Err(e) = before_create(strat, &ctx, &mut new).await {
        return format!("create: {e:?}");
    }
    if update {
        let mut old: T = serde_json::from_value(obj.clone()).expect("decodes");
        conv(&mut old);
        fill_object_meta_system_fields(old.metadata_mut());
        old.metadata_mut().resource_version = Some("1".into());
        let mut next: T = serde_json::from_value(obj).expect("decodes");
        conv(&mut next);
        next.metadata_mut().uid = old.metadata().uid.clone();
        next.metadata_mut().resource_version = Some("1".into());
        next.metadata_mut()
            .labels
            .get_or_insert_with(Default::default)
            .insert("touched".into(), "yes".into());
        if let Err(e) = before_update(strat, &ctx, &mut next, &old).await {
            return format!("update: {e:?}");
        }
    }
    String::new()
}

fn spec(field_ref: Value) -> Value {
    json!({
        "containers": [{
            "name": "c", "image": "busybox",
            "env": [{"name": "A", "valueFrom": {"fieldRef": field_ref}}],
            "volumeMounts": [{"name": "d", "mountPath": "/d"}]
        }],
        "volumes": [{"name": "d", "downwardAPI": {"items": [
            {"path": "n", "fieldRef": field_ref}]}}]
    })
}

fn pod(field_ref: Value) -> Value {
    json!({"apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "x", "namespace": "default"},
        "spec": spec(field_ref)})
}

fn deployment(field_ref: Value) -> Value {
    json!({"apiVersion": "apps/v1", "kind": "Deployment",
        "metadata": {"name": "x", "namespace": "default"},
        "spec": {"selector": {"matchLabels": {"a": "b"}},
            "template": {"metadata": {"labels": {"a": "b"}}, "spec": spec(field_ref)}}})
}

#[tokio::test]
async fn omitted_api_version_is_defaulted_for_pod_create_and_update() {
    let out = run::<res::Pod, _>(
        pod(json!({"fieldPath": "metadata.name"})),
        kubernetes_rs_apiserver_registry_core::pod::convert_to_internal,
        &kubernetes_rs_apiserver_registry_core::pod::Strategy,
        true,
    )
    .await;
    assert_eq!(out, "");
}

#[tokio::test]
async fn omitted_api_version_is_defaulted_inside_a_pod_template() {
    let out = run::<res::Deployment, _>(
        deployment(json!({"fieldPath": "metadata.name"})),
        kubernetes_rs_apiserver_handlers_workloads::registry::apps::deployment::convert_to_internal,
        &kubernetes_rs_apiserver_handlers_workloads::registry::apps::deployment::Strategy,
        true,
    )
    .await;
    assert_eq!(out, "");
}

#[tokio::test]
async fn explicit_bad_api_version_gets_the_upstream_conversion_error() {
    let out = run::<res::Pod, _>(
        pod(json!({"apiVersion": "v2", "fieldPath": "metadata.name"})),
        kubernetes_rs_apiserver_registry_core::pod::convert_to_internal,
        &kubernetes_rs_apiserver_registry_core::pod::Strategy,
        false,
    )
    .await;
    assert!(
        out.contains("error converting fieldPath: unsupported pod version: v2"),
        "{out}"
    );
}

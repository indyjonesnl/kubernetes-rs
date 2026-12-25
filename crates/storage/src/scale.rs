//! The `scale` subresource, as a scale client reaches it
//! (`staging/src/k8s.io/client-go/scale/client.go`) over the mappings of a
//! `meta.RESTMapper` (`pkg/controller/podautoscaler/horizontal.go:793-815`).
//!
//! The `Api` backend asks the api-server. The direct backends have no
//! subresources, so here they read and write the stored object the way the
//! api-server's `ScaleREST`s do
//! (`apiextensions-apiserver/pkg/registry/customresource/etcd.go:171-300`,
//! `pkg/registry/apps/deployment/storage/storage.go` `scaleFromDeployment`).

use crate::{build_key, build_prefix, Error, Result, Storage};
use kubernetes_rs_common::crd_established::crd_established;
use kubernetes_rs_common::kube_version::sort_by_kube_aware_version_desc;
use kubernetes_rs_common::nested_field::{
    nested_i64, nested_string, set_nested_field, split_replicas_path,
};
use serde_json::{json, Value};

/// One `meta.RESTMapping` of a scale target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScaleResource {
    pub group: String,
    pub version: String,
    pub resource: String,
}

impl ScaleResource {
    fn new(group: &str, version: &str, resource: &str) -> Self {
        Self {
            group: group.to_string(),
            version: version.to_string(),
            resource: resource.to_string(),
        }
    }
}

/// The built-in kinds that serve `scale`.
const BUILTIN: [(&str, &str, &str); 4] = [
    ("", "ReplicationController", "replicationcontrollers"),
    ("apps", "Deployment", "deployments"),
    ("apps", "ReplicaSet", "replicasets"),
    ("apps", "StatefulSet", "statefulsets"),
];

fn builtin(r: &ScaleResource) -> bool {
    BUILTIN
        .iter()
        .any(|(g, _, plural)| *g == r.group && *plural == r.resource)
}

/// `meta.NoKindMatchError` (meta/errors.go:98-125).
pub(crate) fn no_kind_match(group: &str, kind: &str) -> Error {
    Error::NotFound(format!(
        "no matches for kind \"{kind}\" in group \"{group}\""
    ))
}

/// The key a resource is stored under: built-ins by plural name, custom
/// resources under `<group with . as _>_<plural>`.
fn key(r: &ScaleResource, namespace: &str, name: &str) -> String {
    let resource = if builtin(r) {
        r.resource.clone()
    } else {
        format!("{}_{}", r.group.replace('.', "_"), r.resource)
    };
    build_key(&resource, Some(namespace), name)
}

pub(crate) async fn mappings<S: Storage + ?Sized>(
    storage: &S,
    group: &str,
    kind: &str,
) -> Result<Vec<ScaleResource>> {
    if let Some((g, _, plural)) = BUILTIN.iter().find(|(g, k, _)| *g == group && *k == kind) {
        return Ok(vec![ScaleResource::new(g, "v1", plural)]);
    }
    let crds: Vec<Value> = storage
        .list(&build_prefix("customresourcedefinitions", None))
        .await?;
    let mut found: Vec<ScaleResource> = crds
        .iter()
        // Discovery lists only Established CRDs, under the names they were
        // accepted with (customresource_discovery_controller.go `sync`).
        .filter(|crd| {
            crd_established(crd)
                && crd["spec"]["group"] == group
                && crd["status"]["acceptedNames"]["kind"] == kind
        })
        .flat_map(|crd| {
            let plural = crd["status"]["acceptedNames"]["plural"]
                .as_str()
                .unwrap_or_default();
            crd["spec"]["versions"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|v| v["served"] == true)
                .filter_map(move |v| Some(ScaleResource::new(group, v["name"].as_str()?, plural)))
        })
        .collect();
    // Discovery lists a group's versions by kube-aware priority, the preferred
    // one first, and the RESTMapper follows it (restmapper/discovery.go).
    sort_by_kube_aware_version_desc(&mut found, |r| r.version.as_str());
    if found.is_empty() {
        return Err(no_kind_match(group, kind));
    }
    Ok(found)
}

/// The `subresources.scale` of the CRD version that serves `r`.
async fn custom_paths<S: Storage + ?Sized>(storage: &S, r: &ScaleResource) -> Result<Value> {
    // The CRD's name is `spec.names.plural + "." + group`, and the accepted
    // plural in `r.resource` is that same plural: it is immutable
    // (`validation.go` `validateCustomResourceDefinitionSpecUpdate`) and the
    // naming controller accepts it or keeps none (`naming_controller.go`
    // `calculateNamesAndConditions`). Upstream's `crdHandler.ServeHTTP` finds
    // the CRD by the requested resource the same way.
    let name = format!("{}.{}", r.resource, r.group);
    let crd: Value = storage
        .get(&build_key("customresourcedefinitions", None, &name))
        .await?;
    crd["spec"]["versions"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|v| v["name"] == r.version.as_str())
        .map(|v| v["subresources"]["scale"].clone())
        .filter(Value::is_object)
        .ok_or_else(|| Error::NotFound(format!("{name} has no scale subresource")))
}

/// `metav1.LabelSelectorAsSelector(spec.selector).String()`, or the string a
/// ReplicationController's map selector renders to.
fn builtin_selector(obj: &Value, r: &ScaleResource) -> Result<String> {
    let selector = &obj["spec"]["selector"];
    if selector.is_null() {
        return Ok(String::new());
    }
    let selector = if r.group.is_empty() {
        json!({ "matchLabels": selector })
    } else {
        selector.clone()
    };
    let selector: kubernetes_rs_common::types::LabelSelector =
        serde_json::from_value(selector).map_err(Error::Serialization)?;
    selector.as_selector_string().map_err(Error::Internal)
}

/// The `*Path` of a `subresources.scale`.
fn path_of<'a>(paths: &'a Value, name: &str) -> &'a str {
    paths[name].as_str().unwrap_or_default()
}

/// `scaleFromCustomResource` (etcd.go:262-309): spec replicas, status
/// replicas and selector. A field of the wrong type is an error, a missing
/// status field or selector its zero value, and a missing spec replicas
/// field `ScaleREST.Get`'s internal error.
fn custom_scale(obj: &Value, paths: &Value) -> Result<(i32, i32, String)> {
    let spec_path = path_of(paths, "specReplicasPath");
    let spec = nested_i64(obj, &split_replicas_path(spec_path)).map_err(Error::Internal)?;
    let status_path = path_of(paths, "statusReplicasPath");
    let status = nested_i64(obj, &split_replicas_path(status_path)).map_err(Error::Internal)?;
    let selector = match path_of(paths, "labelSelectorPath") {
        "" => None,
        path => nested_string(obj, &split_replicas_path(path)).map_err(Error::Internal)?,
    };
    let spec = spec.ok_or_else(|| {
        Error::Internal(format!(
            "the spec replicas field \"{spec_path}\" does not exist"
        ))
    })?;
    // `int32(specReplicas)` wraps (etcd.go:296-300).
    Ok((
        spec as i32,
        status.unwrap_or(0) as i32,
        selector.unwrap_or_default(),
    ))
}

/// `Scales(namespace).Get`: the `autoscaling/v1` Scale of the object.
pub(crate) async fn get<S: Storage + ?Sized>(
    storage: &S,
    r: &ScaleResource,
    namespace: &str,
    name: &str,
) -> Result<Value> {
    let obj: Value = storage.get(&key(r, namespace, name)).await?;
    let (spec, status, selector) = if builtin(r) {
        (
            obj["spec"]["replicas"].as_i64().unwrap_or(1) as i32,
            obj["status"]["replicas"].as_i64().unwrap_or(0) as i32,
            builtin_selector(&obj, r)?,
        )
    } else {
        custom_scale(&obj, &custom_paths(storage, r).await?)?
    };
    let mut metadata = json!({"name": name, "namespace": namespace});
    for field in ["uid", "resourceVersion", "creationTimestamp"] {
        if let Some(value) = obj["metadata"].get(field) {
            metadata[field] = value.clone();
        }
    }
    Ok(json!({
        "apiVersion": "autoscaling/v1",
        "kind": "Scale",
        "metadata": metadata,
        "spec": {"replicas": spec},
        "status": {"replicas": status, "selector": selector},
    }))
}

/// `Scales(namespace).Update`: the Scale's `spec.replicas`, under its
/// resourceVersion.
pub(crate) async fn update<S: Storage + ?Sized>(
    storage: &S,
    r: &ScaleResource,
    namespace: &str,
    name: &str,
    scale: &Value,
) -> Result<()> {
    let key = key(r, namespace, name);
    let mut obj: Value = storage.get(&key).await?;
    if let Some(version) = scale["metadata"]["resourceVersion"].as_str() {
        obj["metadata"]["resourceVersion"] = version.into();
    }
    let paths;
    let path = if builtin(r) {
        ".spec.replicas"
    } else {
        paths = custom_paths(storage, r).await?;
        path_of(&paths, "specReplicasPath")
    };
    let replicas = scale["spec"]["replicas"].as_i64().unwrap_or(0);
    set_nested_field(&mut obj, replicas.into(), &split_replicas_path(path))
        .map_err(Error::Internal)?;
    storage.update(&key, &obj).await.map(drop)
}

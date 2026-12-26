//! What the status controller's type checker needs for custom resources: the
//! discovery `RESTMapper` and `resolver.ClientDiscoveryResolver`
//! (apiserver/pkg/cel/openapi/resolver/discovery.go, release-1.35), as
//! `newValidatingAdmissionPolicyStatusController` wires them
//! (cmd/kube-controller-manager/app/validatingadmissionpolicystatus.go).
//!
//! Over an API-backed storage both read the api-server's discovery, which every
//! authenticated user may (the controller's ClusterRole has no access to
//! CustomResourceDefinitions). A direct storage backend has no api-server, so
//! both are derived from the stored CRDs, as the api-server itself does.

use crate::restmapper::{served_group_resources, ApiGroupResources, ApiResource};
use kubernetes_rs_cel::cel_openapi_resolver::{populate_refs, Gvk, ResolveError};
use kubernetes_rs_common::crd_openapi_spec::build_openapi_v3;
use kubernetes_rs_common::resources::crd::JSONSchemaProps;
use kubernetes_rs_storage::{build_prefix, DiscoveryDocument, Storage};
use serde_json::Value;
use std::collections::BTreeSet;

/// `refPrefix` (discovery.go).
const REF_PREFIX: &str = "#/components/schemas/";
/// `extGVK` (discovery.go).
const EXT_GVK: &str = "x-kubernetes-group-version-kind";

fn internal(e: impl std::fmt::Display) -> ResolveError {
    ResolveError::Internal(e.to_string())
}

/// `resourcePathFromGV`.
fn resource_path(group: &str, version: &str) -> String {
    if group.is_empty() {
        format!("api/{version}")
    } else {
        format!("apis/{group}/{version}")
    }
}

async fn stored_crds<S: Storage>(storage: &S) -> Result<Vec<Value>, ResolveError> {
    storage
        .list(&build_prefix("customresourcedefinitions", None))
        .await
        .map_err(internal)
}

/// The resources served in `group_versions`, for the RESTMapper. A group
/// version that cannot be read is logged and left out, as
/// `GetAPIGroupResources` does (client-go/restmapper/discovery.go).
pub async fn group_resources<S: Storage>(
    storage: &S,
    group_versions: &BTreeSet<(String, String)>,
) -> Vec<ApiGroupResources> {
    let mut out = served_group_resources(&[]);
    // The built-in resources are known without asking.
    let wanted: Vec<&(String, String)> = group_versions
        .iter()
        .filter(|(group, _)| !crate::restmapper::is_builtin_group(group))
        .collect();
    if wanted.is_empty() {
        return out;
    }
    for (group, version) in wanted {
        let path = format!("/{}", resource_path(group, version));
        match storage.discovery_document(&path).await {
            Ok(DiscoveryDocument::Found(list)) => {
                add_resource_list(&mut out, group, version, &list)
            }
            Ok(DiscoveryDocument::NotFound) => {}
            Ok(DiscoveryDocument::Unsupported) => {
                return match stored_crds(storage).await {
                    Ok(crds) => served_group_resources(&crds),
                    Err(e) => {
                        tracing::warn!("failed to list CustomResourceDefinitions: {e:?}");
                        out
                    }
                };
            }
            Err(e) => tracing::warn!("failed to discover {path}: {e}"),
        }
    }
    out
}

/// One `metav1.APIResourceList` as the mapper's input; subresources are not
/// mapped.
fn add_resource_list(out: &mut Vec<ApiGroupResources>, group: &str, version: &str, list: &Value) {
    let resources: Vec<ApiResource> = list["resources"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|r| {
            let name = r["name"].as_str().filter(|n| !n.contains('/'))?;
            Some(ApiResource {
                name: name.to_string(),
                singular_name: r["singularName"].as_str().unwrap_or_default().to_string(),
                namespaced: r["namespaced"] == true,
                kind: r["kind"].as_str()?.to_string(),
            })
        })
        .collect();
    let index = match out.iter().position(|g| g.name == group) {
        Some(i) => i,
        None => {
            out.push(ApiGroupResources {
                name: group.to_string(),
                preferred_version: version.to_string(),
                ..Default::default()
            });
            out.len() - 1
        }
    };
    let g = &mut out[index];
    g.versions.push(version.to_string());
    g.versioned_resources.insert(version.to_string(), resources);
}

/// `ClientDiscoveryResolver.ResolveSchema`.
pub async fn resolve_schema<S: Storage>(
    storage: &S,
    gvk: &Gvk,
) -> Result<JSONSchemaProps, ResolveError> {
    let path = resource_path(&gvk.group, &gvk.version);
    let not_found = || {
        ResolveError::NotFound(format!(
            "cannot resolve group version \"{}/{}\"",
            gvk.group, gvk.version
        ))
    };
    let documents = match storage
        .discovery_document(&format!("/openapi/v3/{path}"))
        .await
        .map_err(internal)?
    {
        DiscoveryDocument::Found(document) => vec![document],
        DiscoveryDocument::NotFound => return Err(not_found()),
        // Each CRD's own document holds every definition its kind refers to.
        DiscoveryDocument::Unsupported => stored_crds(storage)
            .await?
            .iter()
            .filter(|c| {
                crate::crd_established(c)
                    && c.pointer("/spec/group").and_then(Value::as_str) == Some(&gvk.group)
            })
            .filter_map(|c| build_openapi_v3(c, &gvk.version, &Default::default()).ok())
            .collect(),
    };
    documents
        .iter()
        .find_map(|d| resolve_in_document(d, gvk))
        .unwrap_or_else(|| {
            Err(ResolveError::NotFound(format!(
                "cannot resolve group version kind \"{}/{}, Kind={}\"",
                gvk.group, gvk.version, gvk.kind
            )))
        })
}

/// `resolveRef` + `PopulateRefs` over one document; `None` when it does not
/// define `gvk`.
fn resolve_in_document(
    document: &Value,
    gvk: &Gvk,
) -> Option<Result<JSONSchemaProps, ResolveError>> {
    let schemas = document.pointer("/components/schemas")?.as_object()?;
    let is_gvk = |g: &Value| {
        g["group"].as_str().unwrap_or_default() == gvk.group
            && g["version"] == gvk.version.as_str()
            && g["kind"] == gvk.kind.as_str()
    };
    let root = schemas.iter().find_map(|(name, schema)| {
        schema[EXT_GVK]
            .as_array()?
            .iter()
            .any(is_gvk)
            .then_some(name)
    })?;
    Some(populate_refs(
        &|r| {
            let name = r.strip_prefix(REF_PREFIX).unwrap_or(r);
            serde_json::from_value(schemas.get(name)?.clone()).ok()
        },
        &format!("{REF_PREFIX}{root}"),
    ))
}

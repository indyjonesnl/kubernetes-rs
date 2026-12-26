//! [`GcApi`] over [`Storage`]: the garbage collector's metadata client and REST
//! mapper for the graph path (`gc_graph`, `gc_workers`).
//!
//! Upstream's collector reaches the server through two clients: a metadata-only
//! client (`metadata.NewForConfig`, `cmd/kube-controller-manager/app/core.go:778`)
//! and a `restmapper.NewDeferredDiscoveryRESTMapper` over the discovery client
//! (`controllermanager.go:516`). The workers call them through `getObject`,
//! `deleteObject` and `patch` (`pkg/controller/garbagecollector/operations.go:53-96`,
//! `patch.go:34-107`), with `gc.apiResource` (`operations.go:44`) resolving a
//! kind to its resource and scope.
//!
//! Both calls go through [`Storage`]. API-backed storage sends the real DELETE
//! and PATCH, so the api-server applies its own semantics; a direct backend,
//! with no api-server in the path, runs them in `kubernetes_rs_storage`
//! (`delete_with_propagation`, `patch_object`).
//! The REST mapper is `kubernetes_rs_discovery::restmapper`, a port of
//! `restmapper.NewDiscoveryRESTMapper`, over this server's discovery tables
//! plus the established CRDs, so a custom resource is mapped once its CRD is.
//! A kind they do not hold, an aggregated API's, is looked up in the
//! api-server's discovery where storage has one.

use crate::gc_graph::ObjectReference;
use crate::gc_workers::{ApiError, GcApi, GcError, PatchType, Preconditions, Propagation};
use kubernetes_rs_common::patch::PatchType as ServerPatchType;
use kubernetes_rs_common::types::{DeletionPropagation, ObjectMeta};
use kubernetes_rs_common::Error as StorageError;
use kubernetes_rs_discovery::restmapper::{
    is_builtin_group, new_discovery_rest_mapper, served_group_resources, Gk, PriorityRestMapper,
    RestMapping, Scope,
};
use kubernetes_rs_storage::preconditions::Preconditions as StoragePreconditions;
use kubernetes_rs_storage::{build_key, build_prefix, Storage};
use serde_json::Value;
use std::sync::{Arc, RwLock};

/// The garbage collector's client over `storage`.
pub struct StorageGcApi<S: Storage> {
    storage: Arc<S>,
    mapper: RwLock<PriorityRestMapper>,
}

impl<S: Storage + 'static> StorageGcApi<S> {
    /// A client whose mapper knows the built-in kinds. Call [`reset`](Self::reset)
    /// to add the custom resources.
    pub fn new(storage: Arc<S>) -> Self {
        Self {
            storage,
            mapper: RwLock::new(new_discovery_rest_mapper(&served_group_resources(&[]))),
        }
    }

    /// `restMapper.Reset()`: rebuild the mapper from what is served now. `Sync`
    /// does this before resyncing the monitors (`garbagecollector.go:226`), and
    /// the controller manager also resets it every 30 s
    /// (`controllermanager.go:517-519`), so a new CRD's kind maps and a deleted
    /// one stops mapping. A failure to read
    /// the CRDs keeps the previous mapper, as a failed discovery does upstream.
    pub async fn reset(&self) -> Result<(), String> {
        let prefix = build_prefix("customresourcedefinitions", None);
        let crds: Vec<Value> = self
            .storage
            .list(&prefix)
            .await
            .map_err(|e| format!("customresourcedefinitions: {e}"))?;
        let mapper = new_discovery_rest_mapper(&served_group_resources(&crds));
        *self.mapper.write().unwrap() = mapper;
        Ok(())
    }

    /// `apiResource` (`operations.go:44`): the kind's mapping, or the
    /// error the workers branch on.
    fn mapping(&self, api_version: &str, kind: &str) -> Result<RestMapping, GcError> {
        let (group, version) = split_api_version(api_version);
        self.mapper
            .read()
            .unwrap()
            .rest_mapping(&Gk::new(group, kind), &[version])
            .map_err(|_| GcError::RestMapping {
                kind: kind.to_string(),
                version: api_version.to_string(),
            })
    }

    /// The storage segment of the kind's resource, and its scope: from the
    /// mapper, else from the api-server's discovery, which has the aggregated
    /// APIs' kinds.
    async fn resource(&self, api_version: &str, kind: &str) -> Result<(String, Scope), GcError> {
        let unmapped = match self.mapping(api_version, kind) {
            Ok(m) => {
                let segment = storage_resource(&m.resource.group, &m.resource.resource);
                return Ok((segment, m.scope));
            }
            Err(e) => e,
        };
        let (group, version) = split_api_version(api_version);
        match self.storage.kind_mapping(group, version, kind).await {
            Ok(Some((plural, namespaced))) => {
                let scope = if namespaced {
                    Scope::Namespace
                } else {
                    Scope::Root
                };
                Ok((storage_resource(group, &plural), scope))
            }
            Ok(None) | Err(_) => Err(unmapped),
        }
    }

    /// The storage key of one object.
    async fn key(
        &self,
        api_version: &str,
        kind: &str,
        namespace: &str,
        name: &str,
    ) -> Result<String, ApiError> {
        let (resource, scope) = self
            .resource(api_version, kind)
            .await
            .map_err(|e| ApiError::Other(e.to_string()))?;
        let namespace = match scope {
            Scope::Namespace => Some(namespace),
            Scope::Root => None,
        };
        Ok(build_key(&resource, namespace, name))
    }
}

/// `schema.ParseGroupVersion`: `v1` is the core group, `apps/v1` is `apps`.
fn split_api_version(api_version: &str) -> (&str, &str) {
    api_version.split_once('/').unwrap_or(("", api_version))
}

/// The key segment a resource is stored under: built-ins by plural name, custom
/// resources under `<group with . as _>_<plural>`.
fn storage_resource(group: &str, resource: &str) -> String {
    if is_builtin_group(group) {
        resource.to_string()
    } else {
        format!("{}_{}", group.replace('.', "_"), resource)
    }
}

/// A storage failure as the status reason the workers branch on.
fn api_error(e: StorageError) -> ApiError {
    match e {
        StorageError::NotFound(m) => ApiError::NotFound(m),
        StorageError::Conflict(m) => ApiError::Conflict(m),
        StorageError::UnsupportedMediaType(m) => ApiError::UnsupportedMediaType(m),
        other => ApiError::Other(other.to_string()),
    }
}

fn object_meta(obj: &Value) -> Result<ObjectMeta, ApiError> {
    serde_json::from_value(obj.get("metadata").cloned().unwrap_or(Value::Null))
        .map_err(|e| ApiError::Other(format!("decoding metadata: {e}")))
}

#[async_trait::async_trait]
impl<S: Storage + 'static> GcApi for StorageGcApi<S> {
    async fn is_namespaced(&self, api_version: &str, kind: &str) -> Result<bool, GcError> {
        Ok(self.resource(api_version, kind).await?.1 == Scope::Namespace)
    }

    /// The metadata client's GET. The namespaced-owner check of upstream's
    /// `getObject` (`operations.go:82-92`) and `isDangling`
    /// (`garbagecollector.go:420-429`) sits in [`GcWorkers`], which calls this.
    ///
    /// [`GcWorkers`]: crate::gc_workers::GcWorkers
    async fn get(
        &self,
        api_version: &str,
        kind: &str,
        namespace: &str,
        name: &str,
    ) -> Result<ObjectMeta, ApiError> {
        let key = self.key(api_version, kind, namespace, name).await?;
        let obj: Value = self.storage.get(&key).await.map_err(api_error)?;
        object_meta(&obj)
    }

    async fn delete(
        &self,
        id: &ObjectReference,
        namespace: &str,
        preconditions: Preconditions,
        policy: Option<Propagation>,
    ) -> Result<(), ApiError> {
        let key = self
            .key(&id.api_version, &id.kind, namespace, &id.name)
            .await?;
        let preconditions = StoragePreconditions {
            uid: (!preconditions.uid.is_empty()).then_some(preconditions.uid),
            resource_version: preconditions.resource_version,
        };
        let policy = policy.map(|p| match p {
            Propagation::Background => DeletionPropagation::Background,
            Propagation::Foreground => DeletionPropagation::Foreground,
            Propagation::Orphan => DeletionPropagation::Orphan,
        });
        self.storage
            .delete_with_propagation(&key, &preconditions, policy)
            .await
            .map_err(api_error)
    }

    async fn patch(
        &self,
        id: &ObjectReference,
        namespace: &str,
        patch: Value,
        patch_type: PatchType,
    ) -> Result<ObjectMeta, ApiError> {
        let key = self
            .key(&id.api_version, &id.kind, namespace, &id.name)
            .await?;
        let patch_type = match patch_type {
            PatchType::StrategicMerge => ServerPatchType::StrategicMergePatch,
            PatchType::Merge => ServerPatchType::JsonMergePatch,
        };
        let patched = self
            .storage
            .patch_object(&key, &patch, patch_type)
            .await
            .map_err(api_error)?;
        object_meta(&patched)
    }
}

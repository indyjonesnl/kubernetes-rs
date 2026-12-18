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
//! Every other controller here reads and writes [`Storage`] directly, and
//! `Storage` already carries what the API server does for a client:
//! `delete_with_preconditions` and `delete_foreground_with_preconditions`
//! (`metav1.DeleteOptions` preconditions and `PropagationPolicy: Foreground`).
//! The REST mapper is `kubernetes_rs_discovery::restmapper`, a port of
//! `restmapper.NewDiscoveryRESTMapper`, over this server's discovery tables
//! plus the established CRDs, so a custom resource is mapped once its CRD is.
//!
//! Deliberate differences, all because there is no HTTP hop:
//! - A patch is applied here with the server's shared patch applier
//!   (`kubernetes_rs_common::patch`) onto the live object and written back with
//!   its `resourceVersion`, so a concurrent writer is a `Conflict` rather than a
//!   lost update. The server-side `metadata.uid` precondition a GC patch carries
//!   is checked here too.
//! - `Propagation::Orphan` does what the registry's
//!   `deletionFinalizersForGarbageCollection` does
//!   (`apiserver/pkg/registry/generic/registry/store.go:976-1004`, applied at
//!   `:1074`): drop both GC finalizers, add back the one the policy needs
//!   (`orphan`), and stamp `deletionTimestamp`, which `attemptToOrphanWorker`
//!   then completes by removing the finalizer.

use crate::gc_graph::ObjectReference;
use crate::gc_workers::{ApiError, GcApi, GcError, PatchType, Preconditions, Propagation};
use kubernetes_rs_common::patch::{apply_patch, PatchType as ServerPatchType};
use kubernetes_rs_common::types::ObjectMeta;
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

    /// The storage key of one object.
    fn key(
        &self,
        api_version: &str,
        kind: &str,
        namespace: &str,
        name: &str,
    ) -> Result<String, ApiError> {
        let m = self
            .mapping(api_version, kind)
            .map_err(|e| ApiError::Other(e.to_string()))?;
        let namespace = match m.scope {
            Scope::Namespace => Some(namespace),
            Scope::Root => None,
        };
        Ok(build_key(
            &storage_resource(&m.resource.group, &m.resource.resource),
            namespace,
            name,
        ))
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
        Ok(self.mapping(api_version, kind)?.scope == Scope::Namespace)
    }

    async fn get(
        &self,
        api_version: &str,
        kind: &str,
        namespace: &str,
        name: &str,
    ) -> Result<ObjectMeta, ApiError> {
        let key = self.key(api_version, kind, namespace, name)?;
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
        let key = self.key(&id.api_version, &id.kind, namespace, &id.name)?;
        let preconditions = StoragePreconditions {
            uid: (!preconditions.uid.is_empty()).then_some(preconditions.uid),
            resource_version: preconditions.resource_version,
        };
        match policy {
            Some(Propagation::Foreground) => self
                .storage
                .delete_foreground_with_preconditions(&key, &preconditions)
                .await
                .map_err(api_error),
            Some(Propagation::Orphan) => {
                orphan_with_preconditions(&*self.storage, &key, &preconditions)
                    .await
                    .map_err(api_error)
            }
            Some(Propagation::Background) | None => self
                .storage
                .delete_with_preconditions(&key, &preconditions)
                .await
                .map_err(api_error),
        }
    }

    async fn patch(
        &self,
        id: &ObjectReference,
        namespace: &str,
        patch: Value,
        patch_type: PatchType,
    ) -> Result<ObjectMeta, ApiError> {
        let key = self.key(&id.api_version, &id.kind, namespace, &id.name)?;
        let live: Value = self.storage.get(&key).await.map_err(api_error)?;
        // The `metadata.uid` a GC patch carries is a precondition: the server
        // refuses to patch an object that was recreated under the same name.
        let want = patch.pointer("/metadata/uid").and_then(|v| v.as_str());
        let have = live.pointer("/metadata/uid").and_then(|v| v.as_str());
        if let (Some(want), Some(have)) = (want, have) {
            if want != have {
                return Err(ApiError::Conflict(format!(
                    "Precondition failed: UID in precondition: {want}, UID in object meta: {have}"
                )));
            }
        }
        let kind = match patch_type {
            PatchType::StrategicMerge => ServerPatchType::StrategicMergePatch,
            PatchType::Merge => ServerPatchType::JsonMergePatch,
        };
        let patched =
            apply_patch(&live, &patch, kind).map_err(|e| ApiError::Other(e.to_string()))?;
        let updated: Value = self
            .storage
            .update(&key, &patched)
            .await
            .map_err(api_error)?;
        object_meta(&updated)
    }
}

/// `Delete` with `PropagationPolicy: Orphan`, as the registry does it for a
/// direct backend: hold the object for `attemptToOrphanWorker` behind the
/// `orphan` finalizer, with `deletionTimestamp` set. Compare-and-swapped on the
/// `resourceVersion` read, like the foreground default in `Storage`.
async fn orphan_with_preconditions<S: Storage + ?Sized>(
    storage: &S,
    key: &str,
    preconditions: &StoragePreconditions,
) -> Result<(), StorageError> {
    let mut obj: Value = storage.get(key).await?;
    preconditions.check(key, &obj)?;
    let Some(meta) = obj.get_mut("metadata").and_then(|m| m.as_object_mut()) else {
        return storage.delete(key).await;
    };
    let mut finalizers: Vec<Value> = meta
        .get("finalizers")
        .and_then(|f| f.as_array())
        .cloned()
        .unwrap_or_default();
    finalizers.retain(|f| f.as_str() != Some("foregroundDeletion"));
    let has_orphan = finalizers.iter().any(|f| f.as_str() == Some("orphan"));
    if has_orphan && meta.contains_key("deletionTimestamp") {
        // Deletion is already in progress with the same finalizers.
        return Ok(());
    }
    if !has_orphan {
        finalizers.push(Value::String("orphan".into()));
    }
    meta.insert("finalizers".into(), Value::Array(finalizers));
    meta.entry("deletionTimestamp").or_insert_with(|| {
        Value::String(chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
    });
    meta.insert("deletionGracePeriodSeconds".into(), 0.into());
    storage.update::<Value>(key, &obj).await?;
    Ok(())
}

use async_trait::async_trait;
use kubernetes_rs_common::authz::AuthzStorage;
use kubernetes_rs_common::patch::PatchType;
use kubernetes_rs_common::types::DeletionPropagation;
use kubernetes_rs_common::{Error, Result};
use serde::{de::DeserializeOwned, Serialize};
use std::sync::Arc;

#[cfg(feature = "api-client")]
pub mod api_storage;
pub mod busy;
pub mod codec;
pub mod concurrency;
pub mod corrupt_obj;
pub mod db_size_monitor;
pub mod etcd;
pub mod etcd_compactor;
pub mod etcd_endpoint;
pub mod etcd_overrides;
pub mod event_bus;
pub mod event_recorder;
pub mod latency;
pub mod lease_candidate;
pub mod lease_lock;
pub mod memory;
pub mod metadata;
pub mod metrics;
pub mod preconditions;
pub mod ratelimiter;
pub mod readiness;
mod registry_delete;
pub mod resource_info;
#[cfg(any(feature = "sqlite", feature = "redis"))]
pub mod rhino;
mod scale;
pub mod size_estimator;
pub mod transform;
pub mod workqueue;
pub mod workqueue_metrics;

pub use preconditions::Preconditions;
pub use scale::ScaleResource;
pub mod server_resources;
pub use server_resources::{DiscoveryDocument, ServerResource, ServerResources};

// Re-export MemoryStorage for convenient testing
pub use memory::MemoryStorage;

// Re-export the in-process watch event bus (#1039)
pub use event_bus::EventBus;

// Re-export the unified event recorder
pub use event_recorder::{EventDetails, EventRecorder};

// Re-export work queue types
pub use workqueue::{extract_key, WorkQueue, WorkQueueConfig, RECONCILE_ALL_SENTINEL};

// Re-export the etcd TLS client configuration type.
pub use etcd::EtcdTlsConfig;

// Re-export RhinoStorage when sqlite or redis features are enabled
#[cfg(feature = "sqlite")]
pub type RhinoStorage = rhino::RhinoStorage<transform::TransformingBackend<::rhino::SqliteBackend>>;
#[cfg(feature = "redis")]
pub type RhinoRedisStorage =
    rhino::RhinoStorage<transform::TransformingBackend<::rhino::RedisBackend>>;

/// Storage trait for persisting Kubernetes resources
#[async_trait]
pub trait Storage: Send + Sync {
    /// Create a new resource
    async fn create<T>(&self, key: &str, value: &T) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync;

    /// Get a resource by key
    async fn get<T>(&self, key: &str) -> Result<T>
    where
        T: DeserializeOwned + Send + Sync;

    /// Update an existing resource
    async fn update<T>(&self, key: &str, value: &T) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync;

    /// [`Storage::create`] with a time to live, in seconds. `0` means no TTL
    /// ("not expire immediately"), as upstream's `calculateTTL` documents.
    ///
    /// Port of the `ttl uint64` parameter of `storage.Interface.Create`
    /// (`staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go`, `Create`
    /// -> `ttlOpts` -> `clientv3.WithLease(lease)`): the object is evicted
    /// once the TTL expires. etcd takes a lease, the rhino backends (SQLite,
    /// Redis) the kine lease column their TTL loop reaps.
    ///
    /// The default refuses a non-zero TTL: a backend that cannot expire keys
    /// must not silently store them forever.
    async fn create_with_ttl<T>(&self, key: &str, value: &T, ttl: u64) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        if ttl != 0 {
            return Err(Error::Storage(
                "this storage backend cannot expire keys (TTL unsupported)".to_string(),
            ));
        }
        self.create(key, value).await
    }

    /// [`Storage::update`] with a time to live, in seconds, replacing the
    /// key's TTL: `0` makes the object permanent, as a write without a lease
    /// does in etcd. See [`Storage::create_with_ttl`].
    async fn update_with_ttl<T>(&self, key: &str, value: &T, ttl: u64) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        if ttl != 0 {
            return Err(Error::Storage(
                "this storage backend cannot expire keys (TTL unsupported)".to_string(),
            ));
        }
        self.update(key, value).await
    }

    /// `getState`'s `stale` (etcd3/store.go): the value stored at `key` was
    /// written by a non-primary transformer, so an update must rewrite it even
    /// when nothing changed. Backends without transformers are never stale.
    async fn is_stale(&self, key: &str) -> Result<bool> {
        let _ = key;
        Ok(false)
    }

    /// Update a resource through a named API subresource.
    ///
    /// Direct storage backends have no HTTP subresources, so their default
    /// behavior is the same as [`Storage::update`]. API-backed implementations
    /// override this to target paths such as `/status` or `/finalize`.
    async fn update_subresource<T>(&self, key: &str, _subresource: &str, value: &T) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        self.update(key, value).await
    }

    /// `ServerPreferredResources` of the api-server this storage reaches,
    /// aggregated APIs included. `None` for the backends that have no
    /// discovery.
    async fn server_preferred_resources(&self) -> Result<Option<ServerResources>> {
        Ok(None)
    }

    /// `GET` of a discovery or OpenAPI document of the api-server this storage
    /// reaches (`/apis/<group>/<version>`, `/openapi/v3/...`): the document
    /// half of a `discovery.DiscoveryInterface`.
    async fn discovery_document(&self, path: &str) -> Result<DiscoveryDocument> {
        let _ = path;
        Ok(DiscoveryDocument::Unsupported)
    }

    /// `mapper.RESTMapping(gk, version)` against the api-server's discovery:
    /// the plural serving `kind` in `group`/`version`, and whether it is
    /// namespaced. `None` when it serves no such kind, and for the backends
    /// that have no discovery.
    async fn kind_mapping(
        &self,
        group: &str,
        version: &str,
        kind: &str,
    ) -> Result<Option<(String, bool)>> {
        let _ = (group, version, kind);
        Ok(None)
    }

    /// `mapper.RESTMappings(targetGK)`: the resources serving `group`/`kind`.
    async fn scale_mappings(&self, group: &str, kind: &str) -> Result<Vec<ScaleResource>> {
        scale::mappings(self, group, kind).await
    }

    /// A scale client's `Scales(ns).Get`
    /// (pkg/controller/podautoscaler/horizontal.go:1397): the
    /// `autoscaling/v1` Scale of the object.
    async fn get_scale(
        &self,
        resource: &ScaleResource,
        namespace: &str,
        name: &str,
    ) -> Result<serde_json::Value> {
        scale::get(self, resource, namespace, name).await
    }

    /// `Scales(ns).Update` (horizontal.go:903): only the `scale` subresource
    /// changes, which is all the HPA's role may write (`*/scale`,
    /// rbac/bootstrappolicy/controller_policy.go).
    async fn update_scale(
        &self,
        resource: &ScaleResource,
        namespace: &str,
        name: &str,
        scale: &serde_json::Value,
    ) -> Result<()> {
        scale::update(self, resource, namespace, name, scale).await
    }

    /// Atomically update ONLY the `.status` subobject of the stored resource,
    /// preserving the currently-stored spec and metadata.
    ///
    /// Mirrors the Kubernetes `/status` subresource (registry status strategy
    /// forces `new.Spec = old.Spec`): a status write must never clobber a
    /// concurrently-updated spec. A background controller computing status from
    /// a stale snapshot would otherwise write its whole stale object back via
    /// [`Storage::update`], reverting a spec the client just changed (this is
    /// the ResourceQuota update+delete conformance flake, GitHub #268).
    ///
    /// Implemented as a compare-and-swap read-modify-write (upstream's
    /// `guaranteedUpdate`): re-read the current object, graft only the incoming
    /// `status` onto it, and write with the fresh resourceVersion so a racing
    /// spec update either wins the CAS (and we retry onto its value) or is
    /// preserved. Only `value`'s `status` field is ever applied.
    async fn update_status<T>(&self, key: &str, value: &T) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        // Extract only the `status` subobject from the caller's value. The spec
        // (and everything else) comes from the freshly-read stored object, so a
        // stale caller can never overwrite spec.
        let incoming = serde_json::to_value(value).map_err(Error::Serialization)?;
        let new_status = incoming.get("status").cloned();

        // CAS-retry read-modify-write: graft status onto the current object and
        // write with its fresh resourceVersion. If a concurrent writer bumped
        // the version between our read and write, `update`'s optimistic
        // concurrency check fails with Conflict and we re-read onto its value,
        // for as long as writers move the key (`GuaranteedUpdate`; only the
        // request context ends it).
        loop {
            let mut current: serde_json::Value = self.get(key).await?;
            if let Some(obj) = current.as_object_mut() {
                match &new_status {
                    Some(status) => {
                        obj.insert("status".to_string(), status.clone());
                    }
                    None => {
                        obj.remove("status");
                    }
                }
            }
            match self.update::<serde_json::Value>(key, &current).await {
                Ok(updated) => {
                    return serde_json::from_value(updated).map_err(Error::Serialization)
                }
                Err(Error::Conflict(_)) => continue,
                Err(e) => return Err(e),
            }
        }
    }

    /// Compare-and-set status write: graft `value`'s `.status` onto the stored
    /// object **only if** the stored `metadata.resourceVersion` equals the
    /// caller's, otherwise fail with [`Error::Conflict`] and write nothing.
    ///
    /// This is `UpdateStatus` on the object the caller read: the generic
    /// registry `Store.Update` hands the caller's resourceVersion to
    /// `GuaranteedUpdate` as a precondition, and the etcd3 store commits with
    /// `OptimisticPut` (a txn comparing the key's mod revision), retrying only
    /// if the *store's* cached copy was stale, never past a caller-visible
    /// mismatch (`registry/generic/registry/store.go` `Update`;
    /// `etcd3/store.go` `GuaranteedUpdate`). A controller computing status from
    /// a read that a concurrent writer has overtaken — the PDB controller vs
    /// Pod `/eviction`, `disruption.go` `writePdbStatus` /
    /// `TestUpdatePDBStatusRetries` — must see that conflict rather than
    /// overwrite the newer status (#2151).
    ///
    /// Unlike [`Storage::update_status`] there is no re-read-and-retry: the
    /// conflict is the caller's to handle (requeue and recompute).
    ///
    /// A value with no `resourceVersion` carries no precondition and is
    /// written like [`Storage::update_status`] (upstream: an empty
    /// resourceVersion means "unconditional").
    ///
    /// The default is correct for every direct backend: it validates the
    /// caller's version and then writes through [`Storage::update`] carrying
    /// that same version, so the backend's own atomic guard (memory's write
    /// lock, etcd's mod-revision txn, rhino's revision-guarded update) is what
    /// closes the window between the compare and the write. API-backed storage
    /// overrides it to PUT `/status`, where the api-server does the compare.
    async fn update_status_cas<T>(&self, key: &str, value: &T) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        update_status_cas_via_update(self, key, value).await
    }

    /// Apply a strategic-merge PATCH `patch` to the stored object and return
    /// the result: the client-go `Nodes().Patch(ctx, name,
    /// types.StrategicMergePatchType, ...)` verb that
    /// `nodeutil.PatchNodeCIDRs` uses
    /// (`staging/src/k8s.io/component-helpers/node/util/cidr.go:54`).
    ///
    /// A patch is a delta against the LIVE object, never a copy of the
    /// caller's stale read. API-backed storage overrides this to send a real
    /// `PATCH` with `Content-Type: application/strategic-merge-patch+json` so
    /// the api-server applies it. Direct backends have no schema at this layer,
    /// so the default re-reads, applies the shared strategic-merge applier
    /// (`kubernetes_rs_common::patch`, merge keys and `$deleteFromPrimitiveList`
    /// directives included) and writes with the fresh resourceVersion,
    /// retrying on [`Error::Conflict`] (upstream `GuaranteedUpdate`).
    async fn patch_strategic_merge<T>(&self, key: &str, patch: &serde_json::Value) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        patch_via_update(self, key, patch).await
    }

    /// [`Storage::patch_strategic_merge`] of a key with a TTL: the event sink's
    /// `Patch` (client-go `tools/record/event.go` `recordEvent`), whose write
    /// the event store gives `--event-ttl` again
    /// (`pkg/registry/core/event/storage/storage.go` `TTLFunc`). `ApiStorage`
    /// sends a real PATCH and the server applies its own TTL.
    async fn patch_strategic_merge_with_ttl<T>(
        &self,
        key: &str,
        patch: &serde_json::Value,
        ttl: u64,
    ) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        patch_via_update_with_preconditions(self, key, patch, None, Some(ttl)).await
    }

    /// [`Storage::patch_strategic_merge`] guarded by [`Preconditions`]: the
    /// patch only lands if the object CURRENTLY stored has the given UID
    /// and/or resourceVersion. This is `GuaranteedUpdate(..., preconditions,
    /// tryUpdate)` (`staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go:463`),
    /// which runs `preconditions.Check` against the object it is about to
    /// replace on EVERY attempt of its CAS loop (`:500-517`), so a delete +
    /// recreate between the caller's read and the write is rejected rather than
    /// patched. A failed precondition is `Error::Conflict` (409), as for
    /// [`Storage::delete_with_preconditions`].
    ///
    /// Upstream clients express the UID precondition by putting
    /// `metadata.uid` in the patch body (`applyv1.Secret(..).WithUID(uid)`,
    /// `pkg/controller/serviceaccount/legacy_serviceaccount_token_cleaner.go:190-198`);
    /// the registry turns it into a storage precondition
    /// (`registry/generic/registry/store.go:626-632`). `ApiStorage` does the
    /// same. Direct backends run the check inside the CAS retry loop.
    async fn patch_strategic_merge_with_preconditions<T>(
        &self,
        key: &str,
        patch: &serde_json::Value,
        preconditions: &Preconditions,
    ) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        patch_via_update_with_preconditions(self, key, patch, Some(preconditions), None).await
    }

    /// Server-side apply `apply_config` as `field_manager`: the client-go
    /// `Apply(ctx, applyConfig, metav1.ApplyOptions{FieldManager, Force})`
    /// verb (e.g. `ClusterRoles().Apply` at
    /// `pkg/controller/clusterroleaggregation/clusterroleaggregation_controller.go:123-132`,
    /// `FieldManager: "clusterrole-aggregation-controller", Force: true`).
    ///
    /// API-backed storage sends a real `PATCH` with `Content-Type:
    /// application/apply-patch+json`, `fieldManager` and `force` query
    /// parameters, so the api-server's field manager records the `Apply`
    /// managedFields entry. Direct backends have no api-server in the path, so
    /// the default re-reads and runs the shared apply engine
    /// (`kubernetes_rs_common::fieldmanager`, the engine the api-server applies with), creating the object when it
    /// does not exist (as SSA does), CAS-retrying on [`Error::Conflict`].
    async fn apply<T>(
        &self,
        key: &str,
        apply_config: &serde_json::Value,
        field_manager: &str,
        force: bool,
        subresource: Option<&str>,
    ) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        apply_via_update(self, key, apply_config, field_manager, force, subresource).await
    }

    /// PATCH the `/status` subresource with a strategic-merge `patch`
    /// (`Nodes().Patch(ctx, name, types.StrategicMergePatchType, patchBytes,
    /// metav1.PatchOptions{}, "status")`, `nodeutil.PatchNodeStatus`,
    /// staging/src/k8s.io/component-helpers/node/util/status.go:33-44).
    ///
    /// `full` is the complete desired object the patch was computed to
    /// produce. API-backed storage ignores it and sends the delta. Direct
    /// backends re-read, apply `patch` with the shared strategic-merge applier
    /// (`kubernetes_rs_common::patch`) onto the CURRENT object and write only
    /// `.status` back, CAS-retrying on conflict; `full` is unused.
    async fn patch_status_strategic_merge<T>(
        &self,
        key: &str,
        patch: &serde_json::Value,
        full: &T,
    ) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        patch_status_via_update(self, key, patch, full).await
    }

    /// Update a resource with raw JSON value (for GC operations)
    async fn update_raw(&self, key: &str, value: &serde_json::Value) -> Result<()>;

    /// Delete a resource
    async fn delete(&self, key: &str) -> Result<()>;

    /// Delete a resource only if it still satisfies `preconditions`
    /// (`metav1.DeleteOptions{Preconditions: {UID, ResourceVersion}}`), failing
    /// with `Error::Conflict` otherwise.
    ///
    /// Upstream: `storage.Interface.Delete(ctx, key, out, preconditions, ...)`
    /// implemented by `etcd3 store.conditionalDelete`
    /// (`staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go:361-453`): read
    /// the object, `preconditions.Check`, then delete under a
    /// `ModRevision == read-revision` guard (`OptimisticDelete`); when the guard
    /// loses to a writer, re-read and re-check -- so a UID/RV that changed in
    /// between is caught instead of deleted. Memory/etcd/rhino override this
    /// with that atomic loop; `ApiStorage` sends the preconditions in the
    /// DELETE body. The default here (get + check + delete) is NOT atomic and
    /// exists only so wrapper/test-double stores keep compiling.
    async fn delete_with_preconditions(
        &self,
        key: &str,
        preconditions: &Preconditions,
    ) -> Result<()> {
        let obj: serde_json::Value = self.get(key).await?;
        preconditions.check(key, &obj)?;
        self.delete(key).await
    }

    /// [`Storage::delete_with_preconditions`] that also reports the revision of
    /// the delete, which upstream's `Storage.Delete` stamps on the object it
    /// returns (`etcd3/store.go:451-452`). `None` when the backend has no
    /// revision to report (a test double, or an api-server answering with a
    /// `Status`).
    async fn delete_returning_revision(
        &self,
        key: &str,
        preconditions: &Preconditions,
    ) -> Result<Option<i64>> {
        self.delete_with_preconditions(key, preconditions).await?;
        Ok(None)
    }

    /// `Delete` with `metav1.DeleteOptions{PropagationPolicy: Foreground,
    /// Preconditions}`, as a client sends it (e.g.
    /// `pkg/controller/ttlafterfinished/ttlafterfinished_controller.go:processJob`,
    /// `policy := metav1.DeletePropagationForeground` + `Preconditions{UID}`).
    ///
    /// The api-server's registry `Store.Delete` does not remove a foreground
    /// delete's object: `updateForGCFinalizers`
    /// (`staging/src/k8s.io/apiserver/pkg/registry/generic/registry/store.go:1030-1090`)
    /// swaps the `orphan` finalizer for `foregroundDeletion`
    /// (`deletionFinalizersForGarbageCollection`, `:976-1004`) and stamps
    /// `deletionTimestamp`; the garbage collector then deletes the dependents and
    /// removes the finalizer. Direct backends have no api-server in the path, so
    /// the default emulates that write, compare-and-swapped on the
    /// `resourceVersion` it read; `ApiStorage` overrides it with a real DELETE.
    async fn delete_foreground_with_preconditions(
        &self,
        key: &str,
        preconditions: &Preconditions,
    ) -> Result<()> {
        let mut obj: serde_json::Value = self.get(key).await?;
        preconditions.check(key, &obj)?;
        let Some(metadata) = obj.get_mut("metadata").and_then(|m| m.as_object_mut()) else {
            return self.delete(key).await;
        };
        let mut finalizers: Vec<serde_json::Value> = metadata
            .get("finalizers")
            .and_then(|f| f.as_array())
            .cloned()
            .unwrap_or_default();
        finalizers.retain(|f| f.as_str() != Some("orphan"));
        let already = finalizers
            .iter()
            .any(|f| f.as_str() == Some("foregroundDeletion"));
        if already && metadata.contains_key("deletionTimestamp") {
            // Deletion is already in progress with the same finalizers.
            return Ok(());
        }
        if !already {
            finalizers.push(serde_json::Value::String("foregroundDeletion".into()));
        }
        metadata.insert("finalizers".into(), serde_json::Value::Array(finalizers));
        metadata.entry("deletionTimestamp").or_insert_with(|| {
            serde_json::Value::String(
                chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            )
        });
        metadata.insert("deletionGracePeriodSeconds".into(), 0.into());
        self.update::<serde_json::Value>(key, &obj).await?;
        Ok(())
    }

    /// Delete a resource the way a CLIENT would: hand the deletion to the
    /// server and let it apply its own semantics — for pods, graceful
    /// termination (stamp `deletionTimestamp`, let the kubelet drain, remove
    /// the object afterwards).
    ///
    /// This is what upstream's controllers do. The StatefulSet controller
    /// scales down through `podControl.DeleteStatefulPod` →
    /// `client.CoreV1().Pods(ns).Delete(...)`
    /// (pkg/controller/statefulset/stateful_pod_control.go:97); the DaemonSet
    /// controller and the taint-eviction manager delete the same way. None of
    /// them writes `deletionTimestamp` themselves — it is immutable on update,
    /// and an api-server that enforces that (any upstream one) rejects the
    /// write with
    /// `metadata.deletionTimestamp: Invalid value: ...: field is immutable`,
    /// leaving the pod running forever.
    ///
    /// The default here is for the direct-store backends (etcd/rhino/memory),
    /// where there is no api-server in the path: emulate what the api-server
    /// would have done, which is what those controllers used to do inline.
    /// `ApiStorage` overrides it with a real DELETE.
    async fn delete_gracefully(&self, key: &str) -> Result<()> {
        let mut obj: serde_json::Value = match self.get(key).await {
            Ok(v) => v,
            // Already gone: deleting is idempotent, same as the api-server's
            // 404 being benign to a controller that wanted it deleted.
            Err(Error::NotFound(_)) => return Ok(()),
            Err(e) => return Err(e),
        };
        let Some(metadata) = obj.get_mut("metadata").and_then(|m| m.as_object_mut()) else {
            // No ObjectMeta to stamp — nothing graceful to emulate.
            return self.delete(key).await;
        };
        // Only pods have a graceful-delete strategy upstream
        // (`podStrategy.CheckGracefulDelete`, pkg/registry/core/pod/strategy.go);
        // every other kind is removed at once unless a finalizer holds it.
        let has_finalizers = metadata
            .get("finalizers")
            .and_then(|f| f.as_array())
            .is_some_and(|f| !f.is_empty());
        if !has_finalizers && !key.starts_with("/registry/pods/") {
            return self.delete(key).await;
        }
        if metadata.contains_key("deletionTimestamp") {
            return Ok(()); // deletion already in progress
        }
        metadata.insert(
            "deletionTimestamp".to_string(),
            serde_json::Value::String(
                chrono::Utc::now()
                    .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
                    .to_string(),
            ),
        );
        let grace = obj
            .pointer("/spec/terminationGracePeriodSeconds")
            .and_then(|v| v.as_i64())
            .unwrap_or(30);
        if let Some(metadata) = obj.get_mut("metadata").and_then(|m| m.as_object_mut()) {
            metadata.insert(
                "deletionGracePeriodSeconds".to_string(),
                serde_json::Value::from(grace),
            );
        }
        self.update_raw(key, &obj).await
    }

    /// `Delete` with `metav1.DeleteOptions{PropagationPolicy, Preconditions}` and
    /// no grace period, as a metadata client sends it (the garbage collector,
    /// `pkg/controller/garbagecollector/operations.go:51-66`): the server's
    /// whole deletion lifecycle applies, so finalizers hold the object and a pod
    /// is terminated gracefully.
    ///
    /// The default is for the direct-store backends, which have no api-server in
    /// the path: it runs that lifecycle here ([`registry_delete`]).
    /// `ApiStorage` overrides it with a real DELETE.
    async fn delete_with_propagation(
        &self,
        key: &str,
        preconditions: &Preconditions,
        policy: Option<DeletionPropagation>,
    ) -> Result<()> {
        registry_delete::delete(self, key, preconditions, policy).await
    }

    /// `PATCH` with a strategic merge or JSON merge patch, as a metadata client
    /// sends it (`pkg/controller/garbagecollector/operations.go:96-105`).
    ///
    /// The default is for the direct-store backends: it applies the patch here,
    /// with what the server does around it ([`registry_delete::patch`]).
    /// `ApiStorage` overrides it with a real PATCH.
    async fn patch_object(
        &self,
        key: &str,
        patch: &serde_json::Value,
        patch_type: PatchType,
    ) -> Result<serde_json::Value> {
        registry_delete::patch(self, key, patch, patch_type).await
    }

    /// Delete every object under `prefix` with ONE server-side
    /// `DeleteCollection`, the way upstream's namespace deleter does
    /// (`pkg/controller/namespace/deletion/namespaced_resources_deleter.go:326`,
    /// `d.metadataClient.Resource(gvr).Namespace(namespace).DeleteCollection`)
    /// instead of one DELETE round trip per object.
    ///
    /// Returns `Ok(true)` when the collection verb ran, `Ok(false)` when the
    /// backend does not support it (upstream's `deleteCollection` maps
    /// MethodNotSupported and NotFound to `false`, `:340-348`) so the caller
    /// falls back to list + per-item delete (`deleteEachItem`, `:393-415`).
    /// Any other failure is an `Err`.
    ///
    /// The default is `Ok(false)`: the direct-store backends have no server
    /// in the path, so there is no round trip to save and the caller's
    /// per-item path is already the whole job. `ApiStorage` overrides it with
    /// a real collection DELETE.
    async fn delete_collection(&self, _prefix: &str) -> Result<bool> {
        Ok(false)
    }

    /// List resources with a given prefix
    async fn list<T>(&self, prefix: &str) -> Result<Vec<T>>
    where
        T: Serialize + DeserializeOwned + Send + Sync;

    /// List a prefix as of `revision`.
    ///
    /// Paged lists must behave as a snapshot: upstream's `GetList` pins the
    /// revision of the first page and every continuation reads at that same
    /// revision (`etcd3/store.go`, `withRev`), so an object written midway
    /// through a walk cannot appear in a later page.
    ///
    /// The default implementation ignores `revision` and delegates to
    /// [`Storage::list`] — correct for backends with no historical reads, at
    /// the cost of snapshot semantics.
    async fn list_at_revision<T>(&self, prefix: &str, revision: i64) -> Result<Vec<T>>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        let _ = revision;
        self.list(prefix).await
    }

    /// Paginated list — return up to `limit` items in deterministic (sorted by
    /// storage key) order and a continue token for the next page, if any.
    ///
    /// `continue_token` is the opaque token returned from a previous call;
    /// `None` requests the first page. When the storage backend has compacted
    /// past the token's referenced revision, returns [`Error::Gone`] so the
    /// handler can surface `410 Gone` with reason `Expired`.
    ///
    /// The default implementation performs in-memory chunking on top of
    /// [`Storage::list`]: list the full prefix, sort by key, slice, and
    /// embed the next sort key in the token. Backends that can stream a
    /// partial range from native pagination (e.g. etcd `RangeRequest.limit`)
    /// may override for efficiency.
    ///
    /// This is a *storage-level* primitive that resumes by sort key. The
    /// handler-level offset-based helper in `kubernetes_rs_common::pagination`
    /// (see `paginate`) operates on already-fetched `Vec<T>` and is used by
    /// resource handlers that need to filter/decorate items before paging.
    async fn list_paginated<T>(
        &self,
        prefix: &str,
        limit: usize,
        continue_token: Option<&str>,
    ) -> Result<(Vec<T>, Option<String>)>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        if limit == 0 {
            // limit=0 means "no chunking, return everything".
            return Ok((self.list(prefix).await?, None));
        }

        // Decode the continue token and settle compaction BEFORE reading any
        // data. Reading at a compacted revision fails at the backend, which
        // would bury the `GoneWithContinue` path below and turn a 410 Expired
        // (with a resumable rv = -1 token) into a 500.
        let decoded = match continue_token {
            Some(token) => Some(decode_default_token(token)?),
            None => None,
        };

        if let Some(d) = &decoded {
            // A token with rv == -1 is an "inconsistent" continue token issued
            // after a compaction: resume from the recorded key at the CURRENT
            // revision, skipping the compaction check. Mirrors upstream
            // `ValidateListOptions` (interfaces.go): continueRV < 0 means "read
            // at the latest resource version".
            if d.compacted_at != Some(INCONSISTENT_CONTINUE_RV) {
                if let Some(rv) = d.compacted_at {
                    if rv > 0
                        && self
                            .is_revision_compacted_of(prefix, rv)
                            .await
                            .unwrap_or(false)
                    {
                        // A strict (rv-pinned) token whose revision has been
                        // compacted. Rather than a dead-end 410, return a fresh
                        // inconsistent continue token (same start key, rv = -1)
                        // so the client can resume from the last key at the
                        // current revision — the list is then inconsistent but
                        // completes. Mirrors upstream
                        // `handleCompactedErrorForPaging` (etcd3/errors.go),
                        // which returns a 410 whose `ListMeta.Continue` is a
                        // fresh rv=-1 token.
                        return Err(compacted_continue_error(&d.start_key, rv));
                    }
                }
            }
        }

        // Default path: list everything, sort by a stable per-item key, slice.
        // Backends with native pagination (e.g. etcd `RangeRequest.limit`) may
        // override this for efficiency.
        //
        // The page sequence is pinned to one revision so later pages cannot
        // observe writes made after the walk began (upstream pins `withRev` for
        // exactly this reason); the continue token carries that revision and
        // only the first page establishes it.
        //
        // On the first page the revision is read BEFORE the data, never after.
        // Upstream gets both atomically — it takes the pin from the read's own
        // response header (`getResp.Header.Revision`, `etcd3/store.go`) — and
        // our `list` surfaces no header, so the cheap equivalent is to order
        // the same two round trips the safe way round. Stamping the token from
        // a `current_revision()` read *after* the data would pin the sequence
        // to a revision NEWER than page 1 was read at, and an object created in
        // that window would then appear in page 2: the exact leak the pin
        // exists to prevent, just through a narrower window.
        let pinned_rv = decoded
            .as_ref()
            .and_then(|d| d.compacted_at)
            .filter(|rv| *rv > 0);
        let (all, page_rv): (Vec<serde_json::Value>, i64) = match pinned_rv {
            Some(rv) => match self.list_at_revision(prefix, rv).await {
                Ok(items) => (items, rv),
                // The explicit probe above swallows its own failures
                // (`unwrap_or(false)`) so a transient blip cannot turn every
                // list into a 410. That means a genuinely compacted revision
                // can still reach this read; when it does, the caller is owed
                // the same resumable 410 the probe would have produced, not the
                // backend's raw error as a 500.
                Err(e) if is_compaction_error(&e) => {
                    let start_key = decoded.as_ref().map(|d| d.start_key.as_str()).unwrap_or("");
                    return Err(compacted_continue_error(start_key, rv));
                }
                Err(e) => return Err(e),
            },
            None => match self.current_revision_of(prefix).await {
                Ok(rv) if rv > 0 => (self.list_at_revision(prefix, rv).await?, rv),
                // Backend has no usable revision (or the probe failed): read
                // live and leave the sequence unpinned. That is all such a
                // backend can offer anyway — its `list_at_revision` ignores the
                // revision.
                _ => (self.list(prefix).await?, 0),
            },
        };

        let mut indexed: Vec<(String, serde_json::Value)> =
            all.into_iter().map(|v| (default_sort_key(&v), v)).collect();
        indexed.sort_by(|a, b| a.0.cmp(&b.0));

        let start = match &decoded {
            Some(d) => indexed
                .iter()
                .position(|(k, _)| k.as_str() >= d.start_key.as_str())
                .unwrap_or(indexed.len()),
            None => 0,
        };

        let end = (start + limit).min(indexed.len());
        let next_token = if end < indexed.len() {
            let next_key = &indexed[end].0;
            // Carry `page_rv` forward unchanged — it is the revision this page
            // was actually read at. Re-reading `current_revision()` per page
            // would re-pin the sequence to "now" one page at a time, which is
            // the same live view the pin exists to prevent. Upstream threads
            // the first page's `withRev` through every continuation
            // (`etcd3/store.go`); only the first page establishes it.
            Some(encode_default_token(next_key, page_rv))
        } else {
            None
        };

        let mut out = Vec::with_capacity(end - start);
        for (_, v) in indexed.drain(start..end) {
            out.push(serde_json::from_value(v).map_err(Error::Serialization)?);
        }
        Ok((out, next_token))
    }

    /// Watch for changes to resources with a given prefix
    async fn watch(&self, prefix: &str) -> Result<WatchStream>;

    /// Watch for changes starting from a specific revision
    async fn watch_from_revision(&self, prefix: &str, revision: i64) -> Result<WatchStream>;

    /// Watch the one object at `key` from `revision`: upstream's non-recursive
    /// `storage.Interface.Watch` (`ListOptions.Recursive` false). The watches
    /// above take a collection, so by default this watches the object's
    /// collection and drops the events of the others.
    async fn watch_object_from_revision(&self, key: &str, revision: i64) -> Result<WatchStream> {
        let (collection, name) = key
            .rsplit_once('/')
            .ok_or_else(|| Error::Storage(format!("invalid key: {key:?}")))?;
        let stream = self
            .watch_from_revision(&format!("{collection}/"), revision)
            .await?;
        Ok(only_object(stream, name.to_string()))
    }

    /// Get the current storage revision (etcd mod_revision)
    async fn current_revision(&self) -> Result<i64>;

    /// Check if a revision has been compacted (no longer available)
    async fn is_revision_compacted(&self, revision: i64) -> Result<bool>;

    /// The current revision of the store holding `prefix`. They differ only
    /// under `--etcd-servers-overrides`, where each server has its own
    /// revision space (upstream: one storage per resource).
    async fn current_revision_of(&self, _prefix: &str) -> Result<i64> {
        self.current_revision().await
    }

    /// [`Storage::is_revision_compacted`] on the store holding `prefix`.
    async fn is_revision_compacted_of(&self, _prefix: &str, revision: i64) -> Result<bool> {
        self.is_revision_compacted(revision).await
    }

    /// `etcd3ProberMonitor.Probe` (storagebackend/factory/etcd3.go:257-270):
    /// one `Get` of `/<prefix>/health`, `/registry/health` here, wrapping a
    /// failure as "error getting data from etcd". The key does not exist, and
    /// a missing key is a successful etcd `Get`, so `NotFound` is a pass. The
    /// timeout and rate limit of the `etcd` / `etcd-readiness` checks are
    /// applied by [`readiness::ReadinessCheck`].
    async fn readiness_check(&self) -> Result<()> {
        probe_health_key(self).await
    }

    /// `storage.Interface.Stats` (storage/interfaces.go): the object count and
    /// estimated average object size under `prefix`.
    async fn stats(&self, prefix: &str) -> Result<ResourceStats> {
        // etcd3 answers this from a keys-only read plus a per-key size cache
        // (storage/etcd3/stats.go `resourceSizeEstimator.Stats`); the generic
        // fallback lists the prefix and measures the encoded objects.
        let objects: Vec<serde_json::Value> = self.list(prefix).await?;
        let count = objects.len() as i64;
        if count == 0 {
            return Ok(ResourceStats::default());
        }
        let total: usize = objects
            .iter()
            .map(|o| serde_json::to_vec(o).map(|b| b.len()).unwrap_or(0))
            .sum();
        Ok(ResourceStats {
            object_count: count,
            estimated_average_object_size_bytes: total as i64 / count,
        })
    }
}

/// `storage.Stats` (storage/interfaces.go).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ResourceStats {
    pub object_count: i64,
    pub estimated_average_object_size_bytes: i64,
}

/// Default sort key for an opaque JSON resource — uses
/// `metadata.namespace/metadata.name` so iteration order matches
/// `/registry/<type>/<ns>/<name>` storage layout.
fn default_sort_key(v: &serde_json::Value) -> String {
    let ns = v
        .pointer("/metadata/namespace")
        .and_then(|n| n.as_str())
        .unwrap_or("");
    let name = v
        .pointer("/metadata/name")
        .and_then(|n| n.as_str())
        .unwrap_or("");
    if ns.is_empty() {
        name.to_string()
    } else {
        format!("{}/{}", ns, name)
    }
}

/// Decoded continue token (opaque to callers).
#[derive(Debug, Clone)]
pub struct ContinueToken {
    /// Sort key of the next item to return.
    pub start_key: String,
    /// Revision this page sequence is pinned to — the revision the *first*
    /// page was read at, threaded through every continuation so the walk is a
    /// snapshot rather than a live view (upstream's `withRev`, `etcd3/store.go`).
    /// It doubles as the compaction check: a backend that has compacted past it
    /// can no longer serve the sequence, so the walk is cut short with a
    /// resumable 410. [`INCONSISTENT_CONTINUE_RV`] (`-1`) means "no pin, read
    /// at the latest revision".
    ///
    /// The name predates the pinning role; it is kept to avoid churning call
    /// sites for no functional gain.
    pub compacted_at: Option<i64>,
}

/// The resumable 410 owed to a client whose continue token outlived its pinned
/// revision: a `Gone` carrying a fresh *inconsistent* token (same start key,
/// `rv = -1`) so the walk can finish at the current revision. Mirrors upstream
/// `handleCompactedErrorForPaging` (etcd3/errors.go).
///
/// Shared by both detection paths — the explicit `is_revision_compacted` probe
/// and the compaction error surfacing from the pinned read — so a client sees
/// an identical response whichever one fires.
pub fn compacted_continue_error(start_key: &str, rv: i64) -> Error {
    Error::GoneWithContinue {
        message: format!(
            "continue token expired (resource version {} has been compacted)",
            rv
        ),
        continue_token: encode_default_token(start_key, INCONSISTENT_CONTINUE_RV),
    }
}

/// True when a backend error means "that revision is gone" rather than
/// "something went wrong".
///
/// etcd answers a read below its compaction point with gRPC `OutOfRange` and
/// the message `etcdserver: mvcc: required revision has been compacted`
/// (`etcd3/errors.go` matches the same way, via `rpctypes.ErrCompacted`); our
/// backends wrap that text into [`Error::Storage`]. Matching on the text is
/// deliberate: the `Storage` trait deliberately does not leak the backend's
/// error type.
fn is_compaction_error(err: &Error) -> bool {
    let msg = match err {
        Error::Storage(m) | Error::Gone(m) => m.as_str(),
        Error::GoneWithContinue { message, .. } => message.as_str(),
        _ => return false,
    };
    msg.contains("has been compacted") || msg.contains("OutOfRange")
}

/// Resource-version sentinel for an "inconsistent" continue token — one issued
/// after a compaction to let a client resume from the last key at the *current*
/// revision. Encoded with `rv = -1`. Mirrors upstream's use of `rv = -1` in
/// `handleCompactedErrorForPaging` / `ValidateListOptions` (a negative rv means
/// "read at the latest revision"; `0` is reserved for an invalid/empty rv).
pub const INCONSISTENT_CONTINUE_RV: i64 = -1;

/// `storage.ErrInvalidStartRV` etc. (continue.go:30-34).
const ERR_INVALID_START_RV: &str =
    "continue key is not valid: incorrect encoded start resourceVersion (version meta.k8s.io/v1)";
const ERR_EMPTY_START_KEY: &str =
    "continue key is not valid: encoded start key empty (version meta.k8s.io/v1)";
const ERR_GENERIC_INVALID_KEY: &str = "continue key is not valid";
const ERR_UNRECOGNIZED_ENCODED_VERSION: &str =
    "continue key is not valid: server does not recognize this encoded version";

/// `continueToken` (continue.go:40-44): the wire shape of a continue token.
#[derive(Default, serde::Serialize)]
struct WireContinueToken {
    #[serde(rename = "v")]
    api_version: String,
    #[serde(rename = "rv")]
    resource_version: i64,
    #[serde(rename = "start")]
    start_key: String,
}

/// Decodes as Go's `json.Unmarshal` does in `DecodeContinue` (continue.go:56):
/// field names match case-insensitively, the last of duplicate keys wins,
/// `null` leaves a field as it is and unknown fields are ignored.
impl<'de> serde::Deserialize<'de> for WireContinueToken {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = WireContinueToken;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a continue token object or null")
            }

            fn visit_unit<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(WireContinueToken::default())
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                let mut token = WireContinueToken::default();
                while let Some(key) = map.next_key::<String>()? {
                    // `encoding/json` `foldName`: ASCII case, plus U+017F,
                    // which Unicode folds with `s`.
                    match key.replace('\u{17f}', "s").to_ascii_lowercase().as_str() {
                        "v" => {
                            if let Some(v) = map.next_value()? {
                                token.api_version = v;
                            }
                        }
                        "rv" => {
                            if let Some(rv) = map.next_value()? {
                                token.resource_version = rv;
                            }
                        }
                        "start" => {
                            if let Some(start) = map.next_value()? {
                                token.start_key = start;
                            }
                        }
                        _ => {
                            map.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(token)
            }
        }
        d.deserialize_any(Visitor)
    }
}

/// What Go's `encoding/json` reads from `data`: each byte of an invalid UTF-8
/// sequence and each unpaired `\uXXXX` surrogate becomes U+FFFD
/// (`unquoteBytes`, decode.go), where serde_json refuses them.
fn go_json_text(data: &[u8]) -> String {
    let mut text = String::with_capacity(data.len());
    for chunk in data.utf8_chunks() {
        text.push_str(chunk.valid());
        text.extend(chunk.invalid().iter().map(|_| char::REPLACEMENT_CHARACTER));
    }
    // The code unit of a `\uXXXX` escape starting at `rest`.
    let unit = |rest: &str| {
        let hex = rest.strip_prefix("\\u")?.get(..4)?;
        u16::from_str_radix(hex, 16).ok()
    };
    let mut out = String::with_capacity(text.len());
    let mut rest = text.as_str();
    while let Some(at) = rest.find('\\') {
        out.push_str(&rest[..at]);
        rest = &rest[at..];
        let len = match unit(rest) {
            Some(0xD800..=0xDBFF) if matches!(unit(&rest[6..]), Some(0xDC00..=0xDFFF)) => 12,
            Some(0xD800..=0xDFFF) => {
                out.push_str("\\ufffd");
                rest = &rest[6..];
                continue;
            }
            // Any other escape: keep the backslash with what it escapes.
            _ => 1 + rest[1..].chars().next().map_or(0, char::len_utf8),
        };
        out.push_str(&rest[..len]);
        rest = &rest[len..];
    }
    out.push_str(rest);
    out
}

/// `storage.EncodeContinue` (continue.go:84): base64url (no padding) of
/// `{"v":"meta.k8s.io/v1","rv":N,"start":"<key>"}`. `start_key` is relative to
/// the resource's key prefix, as in upstream.
pub fn encode_default_token(start_key: &str, rv: i64) -> String {
    use base64::Engine;
    let out = serde_json::to_vec(&WireContinueToken {
        api_version: "meta.k8s.io/v1".to_string(),
        resource_version: rv,
        start_key: start_key.to_string(),
    })
    .unwrap_or_default();
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(out)
}

/// Go `path.Clean` for a rooted path: collapses `//`, `.` and `..`, drops a
/// trailing slash.
fn go_path_clean(p: &str) -> String {
    let mut parts: Vec<&str> = Vec::new();
    for seg in p.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                parts.pop();
            }
            other => parts.push(other),
        }
    }
    format!("/{}", parts.join("/"))
}

/// `storage.DecodeContinue` (continue.go:51): decodes a token produced by
/// [`encode_default_token`], with upstream's validation and errors. A start key
/// that is not already clean (`path.Clean`) is rejected, which defeats path
/// traversal out of the resource prefix.
pub fn decode_default_token(token: &str) -> Result<ContinueToken> {
    use base64::Engine;
    let invalid =
        |detail: String| Error::InvalidResource(format!("{ERR_GENERIC_INVALID_KEY}: {detail}"));
    let data = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(token)
        .map_err(|e| invalid(e.to_string()))?;
    let c: WireContinueToken =
        serde_json::from_str(&go_json_text(&data)).map_err(|e| invalid(e.to_string()))?;
    match c.api_version.as_str() {
        "meta.k8s.io/v1" => {
            if c.resource_version == 0 {
                return Err(Error::InvalidResource(ERR_INVALID_START_RV.to_string()));
            }
            if c.start_key.is_empty() {
                return Err(Error::InvalidResource(ERR_EMPTY_START_KEY.to_string()));
            }
            let key = if c.start_key.starts_with('/') {
                c.start_key.clone()
            } else {
                format!("/{}", c.start_key)
            };
            if go_path_clean(&key) != key {
                return Err(invalid(c.start_key));
            }
            Ok(ContinueToken {
                start_key: key[1..].to_string(),
                compacted_at: Some(c.resource_version),
            })
        }
        other => Err(Error::InvalidResource(format!(
            "{ERR_UNRECOGNIZED_ENCODED_VERSION} {other}"
        ))),
    }
}

/// Event types for watch operations
#[derive(Debug, Clone)]
pub enum WatchEvent {
    Added(String, String),    // key, value
    Modified(String, String), // key, value
    Deleted(String, String),  // key, previous value (for Kubernetes compliance)
}

/// Stream of watch events
pub type WatchStream = futures::stream::BoxStream<'static, Result<WatchEvent>>;

/// Body of the default [`Storage::patch_strategic_merge`].
async fn patch_via_update<S, T>(storage: &S, key: &str, patch: &serde_json::Value) -> Result<T>
where
    S: Storage + ?Sized,
    T: Serialize + DeserializeOwned + Send + Sync,
{
    patch_via_update_with_preconditions(storage, key, patch, None, None).await
}

/// Body of the default [`Storage::patch_strategic_merge_with_preconditions`]:
/// `GuaranteedUpdate`'s loop (`etcd3/store.go:463-540`). Each attempt reads the
/// current object, checks `preconditions` against it (a failure is returned
/// as-is: the data is already current, `:500-505`), applies the patch and writes
/// with the read resourceVersion; a CAS [`Error::Conflict`] from the write
/// re-reads and re-checks.
async fn patch_via_update_with_preconditions<S, T>(
    storage: &S,
    key: &str,
    patch: &serde_json::Value,
    preconditions: Option<&Preconditions>,
    ttl: Option<u64>,
) -> Result<T>
where
    S: Storage + ?Sized,
    T: Serialize + DeserializeOwned + Send + Sync,
{
    use kubernetes_rs_common::patch::{apply_patch_with_schema, PatchSchema, PatchType};
    loop {
        let current: serde_json::Value = storage.get(key).await?;
        if let Some(p) = preconditions {
            p.check(key, &current)?;
        }
        // `strategicPatchObject` (apiserver endpoints/handlers/patch.go): the
        // shared strategic-merge applier, so merge-keyed lists union and
        // `$deleteFromPrimitiveList/<key>` removes values, as on a real PATCH.
        let schema = PatchSchema::for_object(&current);
        let patched = apply_patch_with_schema(
            &current,
            patch,
            PatchType::StrategicMergePatch,
            schema.as_ref(),
        )
        .map_err(|e| Error::InvalidResource(format!("invalid patch for {key}: {e}")))?;
        let stale = names_other_revision(&current, &patched);
        let written = match ttl {
            Some(ttl) => {
                storage
                    .update_with_ttl::<serde_json::Value>(key, &patched, ttl)
                    .await
            }
            None => storage.update::<serde_json::Value>(key, &patched).await,
        };
        match written {
            Ok(updated) => return serde_json::from_value(updated).map_err(Error::Serialization),
            Err(Error::Conflict(_)) if !stale => continue,
            Err(e) => return Err(e),
        }
    }
}

/// Whether `next` names a resourceVersion other than the one `current` was read
/// at. A conflict on such a write is the writer's own, which `Store.Update`
/// returns from `tryUpdate` (`registry/generic/registry/store.go`), and not a
/// lost race `GuaranteedUpdate` retries.
pub(crate) fn names_other_revision(current: &serde_json::Value, next: &serde_json::Value) -> bool {
    const RV: &str = "/metadata/resourceVersion";
    next.pointer(RV)
        .and_then(serde_json::Value::as_str)
        .filter(|rv| !rv.is_empty())
        .is_some_and(|rv| current.pointer(RV).and_then(serde_json::Value::as_str) != Some(rv))
}

/// Body of the default [`Storage::apply`]: the api-server's server-side apply
/// run in-process, so a direct backend writes the same object a real server
/// would. `FieldManager.Apply`
/// (staging/src/k8s.io/apimachinery/pkg/util/managedfields/internal/fieldmanager.go:183-209)
/// over `Updater.Apply` (sigs.k8s.io/structured-merge-diff/v6/merge/update.go:209-254),
/// via the same `kubernetes_rs_common::fieldmanager` the api-server's apply
/// handlers use (`ssa::apply_legacy`): structured `fieldsV1`, list-map merge by
/// key (e.g. `status.conditions` by `type`). Creates the object when absent
/// (apply creates, `handlers/patch.go` `applyPatcher`), CAS-retrying on
/// [`Error::Conflict`].
///
/// No registry strategy sits in front of a direct backend, so no
/// reset-fields are applied; `subresource` is recorded in the manager's entry
/// as the api-server does.
async fn apply_via_update<S, T>(
    storage: &S,
    key: &str,
    apply_config: &serde_json::Value,
    field_manager: &str,
    force: bool,
    subresource: Option<&str>,
) -> Result<T>
where
    S: Storage + ?Sized,
    T: Serialize + DeserializeOwned + Send + Sync,
{
    use kubernetes_rs_common::fieldmanager::apply::retain_live_system_metadata;
    use kubernetes_rs_common::fieldmanager::versionconverter::UpdateFailure;
    use kubernetes_rs_common::fieldmanager::{FieldManager, ResetFields};
    loop {
        let current: Option<serde_json::Value> = match storage.get(key).await {
            Ok(v) => Some(v),
            Err(Error::NotFound(_)) => None,
            Err(e) => return Err(e),
        };
        // The version being applied (`f.groupVersion`; the apply body carries it).
        let version = apply_config
            .get("apiVersion")
            .or_else(|| current.as_ref().and_then(|c| c.get("apiVersion")))
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default();
        let manager = FieldManager::new(version, subresource, ResetFields::new());
        let mut applied =
            match manager.apply_value(current.as_ref(), apply_config, field_manager, force) {
                Ok(v) => v,
                Err(UpdateFailure::Conflicts(conflicts)) => {
                    return Err(Error::Conflict(format!(
                        "Apply failed with {} conflict(s) for {key}",
                        conflicts.len()
                    )))
                }
                // A plain `fmt.Errorf` upstream: `ErrorToAPIStatus` default branch
                // (responsewriters/status.go:60-83), 500 with reason Unknown.
                Err(UpdateFailure::Convert(e)) => return Err(Error::unknown_error(e)),
                Err(UpdateFailure::BadRequest(e)) => return Err(Error::BadRequest(e)),
            };
        retain_live_system_metadata(&mut applied, current.as_ref());
        let written = if current.is_some() {
            storage.update::<serde_json::Value>(key, &applied).await
        } else {
            storage.create::<serde_json::Value>(key, &applied).await
        };
        match written {
            Ok(v) => return serde_json::from_value(v).map_err(Error::Serialization),
            Err(Error::Conflict(_) | Error::AlreadyExists(_)) => continue,
            Err(e) => return Err(e),
        }
    }
}

/// Body of the default [`Storage::patch_status_strategic_merge`]: re-read the
/// object, apply `patch` with the shared strategic-merge applier
/// (`strategicpatch.StrategicMergePatch`,
/// apimachinery/pkg/util/strategicpatch/patch.go:812; handlers/patch.go:446
/// applies it onto the current object), keep ONLY the resulting `.status`
/// (the `/status` subresource resets everything else,
/// registry/core/node/strategy.go `nodeStatusStrategy.PrepareForUpdate`), and
/// write with the fresh resourceVersion, retrying on conflict
/// (`GuaranteedUpdate`).
///
/// The list merge keys come from the served kind's patch metadata
/// (`NewPatchMetaFromStruct(versionedObj)`, apiserver
/// endpoints/handlers/patch.go `strategicPatchObject`). The kind is the one of
/// `full`, the typed object the caller is patching (its `TypeMeta`), not
/// whatever the stored JSON happens to carry; only a `full` without a kind
/// falls back to the stored object's own `apiVersion`/`kind`.
async fn patch_status_via_update<S, T>(
    storage: &S,
    key: &str,
    patch: &serde_json::Value,
    full: &T,
) -> Result<T>
where
    S: Storage + ?Sized,
    T: Serialize + DeserializeOwned + Send + Sync,
{
    use kubernetes_rs_common::patch::{apply_patch_with_schema, PatchSchema, PatchType};
    let typed_schema = serde_json::to_value(full)
        .ok()
        .and_then(|v| PatchSchema::for_object(&v));
    loop {
        let current: serde_json::Value = storage.get(key).await?;
        let schema = typed_schema
            .clone()
            .or_else(|| PatchSchema::for_object(&current));
        let merged = apply_patch_with_schema(
            &current,
            patch,
            PatchType::StrategicMergePatch,
            schema.as_ref(),
        )
        .map_err(|e| Error::InvalidResource(format!("invalid status patch for {key}: {e}")))?;
        // `nodeStatusStrategy.PrepareForUpdate` (pkg/registry/core/node/
        // strategy.go:179-187) restores only `Spec` from the stored object;
        // metadata changes carried by the patch apply (PatchNodeStatus does
        // not reset ObjectMeta, component-helpers/node/util/status.go:55-61).
        let mut next = merged;
        if let Some(obj) = next.as_object_mut() {
            match current.get("spec") {
                Some(spec) => {
                    obj.insert("spec".to_string(), spec.clone());
                }
                None => {
                    obj.remove("spec");
                }
            }
        }
        let stale = names_other_revision(&current, &next);
        match storage.update::<serde_json::Value>(key, &next).await {
            Ok(updated) => return serde_json::from_value(updated).map_err(Error::Serialization),
            Err(Error::Conflict(_)) if !stale => continue,
            Err(e) => return Err(e),
        }
    }
}

/// Body of the default [`Storage::update_status_cas`]: validate the caller's
/// resourceVersion against the stored object, graft the incoming `.status`
/// onto the stored object, and write it through `update` carrying the stored
/// (== caller's) resourceVersion so the backend's atomic guard decides any race
/// that slips between the read and the write.
async fn update_status_cas_via_update<S, T>(storage: &S, key: &str, value: &T) -> Result<T>
where
    S: Storage + ?Sized,
    T: Serialize + DeserializeOwned + Send + Sync,
{
    let incoming = serde_json::to_value(value).map_err(Error::Serialization)?;
    let Some(expected_rv) = incoming
        .pointer("/metadata/resourceVersion")
        .and_then(|v| v.as_str())
        .filter(|rv| !rv.is_empty())
    else {
        return storage.update_status(key, value).await;
    };

    let mut current: serde_json::Value = storage.get(key).await?;
    let current_rv = current
        .pointer("/metadata/resourceVersion")
        .and_then(|v| v.as_str());
    if current_rv != Some(expected_rv) {
        return Err(Error::Conflict(format!(
            "Operation cannot be fulfilled on {key}: the object has been modified; \
             please apply your changes to the latest version and try again \
             (expected resourceVersion {expected_rv}, current {})",
            current_rv.unwrap_or("unknown")
        )));
    }
    if let Some(obj) = current.as_object_mut() {
        match incoming.get("status") {
            Some(status) => {
                obj.insert("status".to_string(), status.clone());
            }
            None => {
                obj.remove("status");
            }
        }
    }
    let updated = storage.update::<serde_json::Value>(key, &current).await?;
    serde_json::from_value(updated).map_err(Error::Serialization)
}

/// Blanket implementation so `Arc<S>` can be used wherever `S: Storage` is required.
#[async_trait]
impl<S: Storage> Storage for std::sync::Arc<S> {
    async fn create<T>(&self, key: &str, value: &T) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        (**self).create(key, value).await
    }

    async fn get<T>(&self, key: &str) -> Result<T>
    where
        T: DeserializeOwned + Send + Sync,
    {
        (**self).get(key).await
    }

    async fn update<T>(&self, key: &str, value: &T) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        (**self).update(key, value).await
    }

    async fn create_with_ttl<T>(&self, key: &str, value: &T, ttl: u64) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        (**self).create_with_ttl(key, value, ttl).await
    }

    async fn update_with_ttl<T>(&self, key: &str, value: &T, ttl: u64) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        (**self).update_with_ttl(key, value, ttl).await
    }

    async fn is_stale(&self, key: &str) -> Result<bool> {
        (**self).is_stale(key).await
    }

    async fn update_subresource<T>(&self, key: &str, subresource: &str, value: &T) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        (**self).update_subresource(key, subresource, value).await
    }

    async fn server_preferred_resources(&self) -> Result<Option<ServerResources>> {
        (**self).server_preferred_resources().await
    }

    async fn discovery_document(&self, path: &str) -> Result<DiscoveryDocument> {
        (**self).discovery_document(path).await
    }

    async fn kind_mapping(
        &self,
        group: &str,
        version: &str,
        kind: &str,
    ) -> Result<Option<(String, bool)>> {
        (**self).kind_mapping(group, version, kind).await
    }

    async fn scale_mappings(&self, group: &str, kind: &str) -> Result<Vec<ScaleResource>> {
        (**self).scale_mappings(group, kind).await
    }

    async fn get_scale(
        &self,
        resource: &ScaleResource,
        namespace: &str,
        name: &str,
    ) -> Result<serde_json::Value> {
        (**self).get_scale(resource, namespace, name).await
    }

    async fn update_scale(
        &self,
        resource: &ScaleResource,
        namespace: &str,
        name: &str,
        scale: &serde_json::Value,
    ) -> Result<()> {
        (**self)
            .update_scale(resource, namespace, name, scale)
            .await
    }

    // Must forward (not inherit the trait default), or the inner type's
    // `update_status` override is bypassed. Notably `ApiStorage` routes status
    // to the api-server's `/status` subresource — without this, an
    // `Arc<ApiStorage>` would fall back to get+update (a full PUT), which the
    // api-server strips of `.status`, silently dropping every status write.
    async fn update_status<T>(&self, key: &str, value: &T) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        (**self).update_status(key, value).await
    }

    // Same reason as `update_status`: forward so `ApiStorage`'s `/status` PUT
    // (and any double's override) is not bypassed by the trait default.
    async fn update_status_cas<T>(&self, key: &str, value: &T) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        (**self).update_status_cas(key, value).await
    }

    // Forward so `ApiStorage`'s real PATCH is not bypassed by the default.
    async fn patch_strategic_merge<T>(&self, key: &str, patch: &serde_json::Value) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        (**self).patch_strategic_merge(key, patch).await
    }

    async fn patch_strategic_merge_with_ttl<T>(
        &self,
        key: &str,
        patch: &serde_json::Value,
        ttl: u64,
    ) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        (**self)
            .patch_strategic_merge_with_ttl(key, patch, ttl)
            .await
    }

    async fn patch_strategic_merge_with_preconditions<T>(
        &self,
        key: &str,
        patch: &serde_json::Value,
        preconditions: &Preconditions,
    ) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        (**self)
            .patch_strategic_merge_with_preconditions(key, patch, preconditions)
            .await
    }

    async fn apply<T>(
        &self,
        key: &str,
        apply_config: &serde_json::Value,
        field_manager: &str,
        force: bool,
        subresource: Option<&str>,
    ) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        (**self)
            .apply(key, apply_config, field_manager, force, subresource)
            .await
    }

    async fn patch_status_strategic_merge<T>(
        &self,
        key: &str,
        patch: &serde_json::Value,
        full: &T,
    ) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        (**self)
            .patch_status_strategic_merge(key, patch, full)
            .await
    }

    async fn update_raw(&self, key: &str, value: &serde_json::Value) -> Result<()> {
        (**self).update_raw(key, value).await
    }

    async fn delete(&self, key: &str) -> Result<()> {
        (**self).delete(key).await
    }

    async fn delete_with_preconditions(
        &self,
        key: &str,
        preconditions: &Preconditions,
    ) -> Result<()> {
        (**self).delete_with_preconditions(key, preconditions).await
    }

    async fn delete_returning_revision(
        &self,
        key: &str,
        preconditions: &Preconditions,
    ) -> Result<Option<i64>> {
        (**self).delete_returning_revision(key, preconditions).await
    }

    async fn delete_foreground_with_preconditions(
        &self,
        key: &str,
        preconditions: &Preconditions,
    ) -> Result<()> {
        (**self)
            .delete_foreground_with_preconditions(key, preconditions)
            .await
    }

    async fn delete_gracefully(&self, key: &str) -> Result<()> {
        (**self).delete_gracefully(key).await
    }

    async fn delete_with_propagation(
        &self,
        key: &str,
        preconditions: &Preconditions,
        policy: Option<DeletionPropagation>,
    ) -> Result<()> {
        (**self)
            .delete_with_propagation(key, preconditions, policy)
            .await
    }

    async fn patch_object(
        &self,
        key: &str,
        patch: &serde_json::Value,
        patch_type: PatchType,
    ) -> Result<serde_json::Value> {
        (**self).patch_object(key, patch, patch_type).await
    }

    async fn delete_collection(&self, prefix: &str) -> Result<bool> {
        (**self).delete_collection(prefix).await
    }

    async fn list<T>(&self, prefix: &str) -> Result<Vec<T>>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        (**self).list(prefix).await
    }

    // Must forward, or the inner type's `list_at_revision` override is bypassed
    // and the trait default (a live `list`, ignoring the revision) answers
    // instead. That failure mode is silently wrong data — an unpinned paged
    // list — not a compile error, which is why it is spelled out here rather
    // than left to the default.
    async fn list_at_revision<T>(&self, prefix: &str, revision: i64) -> Result<Vec<T>>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        (**self).list_at_revision(prefix, revision).await
    }

    async fn list_paginated<T>(
        &self,
        prefix: &str,
        limit: usize,
        continue_token: Option<&str>,
    ) -> Result<(Vec<T>, Option<String>)>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        (**self).list_paginated(prefix, limit, continue_token).await
    }

    async fn watch(&self, prefix: &str) -> Result<WatchStream> {
        (**self).watch(prefix).await
    }

    async fn watch_from_revision(&self, prefix: &str, revision: i64) -> Result<WatchStream> {
        (**self).watch_from_revision(prefix, revision).await
    }

    async fn watch_object_from_revision(&self, key: &str, revision: i64) -> Result<WatchStream> {
        (**self).watch_object_from_revision(key, revision).await
    }

    async fn current_revision(&self) -> Result<i64> {
        (**self).current_revision().await
    }

    async fn is_revision_compacted(&self, revision: i64) -> Result<bool> {
        (**self).is_revision_compacted(revision).await
    }

    async fn current_revision_of(&self, prefix: &str) -> Result<i64> {
        (**self).current_revision_of(prefix).await
    }

    async fn is_revision_compacted_of(&self, prefix: &str, revision: i64) -> Result<bool> {
        (**self).is_revision_compacted_of(prefix, revision).await
    }

    async fn readiness_check(&self) -> Result<()> {
        (**self).readiness_check().await
    }

    async fn stats(&self, prefix: &str) -> Result<ResourceStats> {
        (**self).stats(prefix).await
    }
}

/// The events of the object called `name` in a collection watch; errors pass.
fn only_object(stream: WatchStream, name: String) -> WatchStream {
    use futures::StreamExt;
    stream
        .filter(move |event| {
            let keep = match event {
                Ok(
                    WatchEvent::Added(key, _)
                    | WatchEvent::Modified(key, _)
                    | WatchEvent::Deleted(key, _),
                ) => key.rsplit('/').next() == Some(name.as_str()),
                Err(_) => true,
            };
            futures::future::ready(keep)
        })
        .boxed()
}

/// The default [`Storage::readiness_check`]: one `get` of `/registry/health`,
/// where a missing key is a pass (`etcd3ProberMonitor.Probe`). Shared by the
/// trait default and by [`StorageBackend`], which uses it for every backend that
/// reads a store directly.
async fn probe_health_key<S: Storage + ?Sized>(storage: &S) -> Result<()> {
    match storage.get::<serde_json::Value>("/registry/health").await {
        Ok(_) | Err(Error::NotFound(_)) => Ok(()),
        Err(e) => Err(Error::Storage(format!("error getting data from etcd: {e}"))),
    }
}

/// Configuration for selecting a storage backend.
pub enum StorageConfig {
    /// Use an external etcd cluster.
    Etcd {
        /// Etcd endpoint URLs (e.g. `["http://localhost:2379"]`).
        endpoints: Vec<String>,
        /// Client TLS configuration from `--etcd-certfile` / `--etcd-keyfile` /
        /// `--etcd-cafile`; `None` connects without TLS.
        tls: Option<etcd::EtcdTlsConfig>,
    },
    /// Use an embedded SQLite database via rhino (requires `sqlite` feature).
    #[cfg(feature = "sqlite")]
    Sqlite {
        /// Path to the SQLite database file.
        path: String,
    },
    /// Use Redis via rhino (requires `redis` feature).
    #[cfg(feature = "redis")]
    Redis {
        /// Redis connection URL (e.g. `"redis://localhost:6379"`).
        url: String,
    },
}

/// Unified storage backend that dispatches to etcd, SQLite, Redis, or in-memory at runtime.
///
/// This allows all components to remain generic over `S: Storage` while the
/// concrete backend is chosen once at startup via `StorageConfig`.
#[allow(clippy::large_enum_variant)]
pub enum StorageBackend {
    Etcd(etcd::EtcdStorage),
    #[cfg(feature = "sqlite")]
    Sqlite(RhinoStorage),
    #[cfg(feature = "redis")]
    Redis(RhinoRedisStorage),
    /// In-memory backend backed by `MemoryStorage`. Intended for unit/integration
    /// tests that need a full `ApiServerState` without an external store.
    Memory(Arc<MemoryStorage>),
    /// API-client backend: every `Storage` call is proxied to the api-server
    /// over REST via [`api_storage::ApiStorage`]. Lets a component run as an
    /// api-server client (in-cluster kubelet/controller-manager/kube-proxy)
    /// while keeping its `Arc<StorageBackend>` handle unchanged.
    #[cfg(feature = "api-client")]
    Api(api_storage::ApiStorage),
}

/// True when two stored objects are equal ignoring `metadata.resourceVersion`.
///
/// Used to detect no-op updates so the storage layer can short-circuit them
/// (upstream etcd3 `GuaranteedUpdate` parity — see [`StorageBackend::update`]).
/// `serde_json::Value` equality is structural (key order independent), so this
/// is a faithful "byte-identical modulo resourceVersion" check for our
/// deterministic struct serialization.
/// The decoded object read for the no-op comparison, with the `resourceVersion`
/// of the revision it was read at (what `Storage::get` would return), so the
/// stale flag and the compared object come from one read.
fn noop_candidate(data: &[u8], mod_revision: i64) -> Result<serde_json::Value> {
    // Upstream `getState` (etcd3/store.go) fails the operation when the stored
    // object cannot be decoded; it never treats that as permission to overwrite.
    //
    // `data` is the stored bytes, which are `k8s\0` protobuf when the object
    // was written with `--storage-media-type=application/vnd.kubernetes.protobuf`
    // (the default): decode through the codec like `getState`'s
    // `decode(s.codec, ...)`, not as JSON.
    let json = codec::decode_from_storage(data).ok_or_else(|| {
        Error::Storage(format!(
            "{}: failed to decode stored value",
            codec::DECODE_ERROR_PREFIX
        ))
    })?;
    let mut v: serde_json::Value = serde_json::from_slice(&json).map_err(Error::Serialization)?;
    // A decoded Kubernetes object is always a map. The codec's universal
    // (YAML) fallback accepts bare scalars and empty input (`not json` is a
    // YAML string, an empty value is null), which upstream's typed decode
    // rejects, so they must abort the update rather than look like an object.
    if !v.is_object() {
        return Err(Error::Storage(format!(
            "{}: stored value is not an object",
            codec::DECODE_ERROR_PREFIX
        )));
    }
    if let Some(metadata) = v.get_mut("metadata") {
        metadata["resourceVersion"] =
            serde_json::Value::String(concurrency::mod_revision_to_resource_version(mod_revision));
    }
    Ok(v)
}

fn objects_equal_ignoring_resource_version(a: &serde_json::Value, b: &serde_json::Value) -> bool {
    fn without_rv(v: &serde_json::Value) -> serde_json::Value {
        let mut v = v.clone();
        if let Some(meta) = v.get_mut("metadata").and_then(|m| m.as_object_mut()) {
            meta.remove("resourceVersion");
        }
        v
    }
    without_rv(a) == without_rv(b)
}

impl StorageBackend {
    /// `getState` (etcd3/store.go): read the existing object of an update, run
    /// it through the transformer and decode it, and report `stale` only after
    /// the decode succeeded. A stored value that cannot be decoded fails the
    /// operation, stale or not; it is never permission to overwrite.
    /// `None` for no such key, and for backends that do not expose the stored
    /// bytes (memory, API), whose own `update` does the check.
    async fn decoded_state(&self, key: &str) -> Result<Option<(serde_json::Value, bool)>> {
        let read = match self {
            StorageBackend::Etcd(s) => s.get_with_stale(key).await?,
            #[cfg(feature = "sqlite")]
            StorageBackend::Sqlite(s) => s
                .backend
                .get_with_stale(key)
                .await
                .map_err(|e| Error::Storage(format!("failed to read {key} for update: {e}")))?,
            #[cfg(feature = "redis")]
            StorageBackend::Redis(s) => s
                .backend
                .get_with_stale(key)
                .await
                .map_err(|e| Error::Storage(format!("failed to read {key} for update: {e}")))?,
            _ => return Ok(None),
        };
        match read {
            Some((data, stale, rev)) => Ok(Some((noop_candidate(&data, rev)?, stale))),
            None => Ok(None),
        }
    }
}

impl StorageBackend {
    /// Apply `--etcd-prefix` (`storagebackend.Config.Prefix`) to the etcd
    /// backend; other backends keep addressing keys under `/registry`.
    pub fn with_etcd_key_prefix(self, prefix: &str) -> Self {
        match self {
            StorageBackend::Etcd(s) => StorageBackend::Etcd(s.with_key_prefix(prefix)),
            other => other,
        }
    }

    /// Apply `--lease-reuse-duration-seconds` to the etcd backend; the other
    /// backends grant no etcd leases.
    pub fn with_etcd_lease_reuse_duration_seconds(self, seconds: i64) -> Self {
        match self {
            StorageBackend::Etcd(s) => {
                StorageBackend::Etcd(s.with_lease_reuse_duration_seconds(seconds))
            }
            other => other,
        }
    }

    /// Apply `--etcd-servers-overrides` to the etcd backend, after
    /// [`StorageBackend::with_etcd_key_prefix`]; other backends ignore it.
    pub async fn with_etcd_server_overrides(
        self,
        overrides: Vec<etcd_overrides::ServerOverride>,
        compaction_interval: std::time::Duration,
        tls: Option<etcd::EtcdTlsConfig>,
    ) -> Result<Self> {
        Ok(match self {
            StorageBackend::Etcd(s) if !overrides.is_empty() => StorageBackend::Etcd(
                s.with_server_overrides(overrides, compaction_interval, tls)
                    .await?,
            ),
            other => other,
        })
    }

    /// [`etcd::EtcdStorage::wait_for_ready`], for the api-server to call once
    /// its storage is configured; other backends have nothing to dial.
    pub async fn wait_for_etcd(self) -> Result<Self> {
        if let StorageBackend::Etcd(s) = &self {
            s.wait_for_ready().await?;
        }
        Ok(self)
    }

    /// [`etcd::EtcdStorage::override_health_targets`]; empty for other backends.
    pub fn etcd_override_health_targets(&self) -> Vec<&etcd::EtcdStorage> {
        match self {
            StorageBackend::Etcd(s) => s.override_health_targets(),
            _ => Vec::new(),
        }
    }

    /// [`etcd::EtcdStorage::override_config_targets`]; empty for other backends.
    pub fn etcd_override_config_targets(&self) -> Vec<&etcd::EtcdStorage> {
        match self {
            StorageBackend::Etcd(s) => s.override_config_targets(),
            _ => Vec::new(),
        }
    }

    /// Create a new storage backend from the given configuration.
    pub async fn new(config: StorageConfig) -> Result<Self> {
        Self::new_with_etcd_compaction_interval(config, etcd_compactor::DEFAULT_COMPACT_INTERVAL)
            .await
    }

    /// [`StorageBackend::new`] with the `--etcd-compaction-interval` value
    /// (`storagebackend.Config.CompactionInterval`, default
    /// `DefaultCompactInterval` = 5m, zero disables). Only the etcd backend
    /// compacts; the others ignore it.
    pub async fn new_with_etcd_compaction_interval(
        config: StorageConfig,
        etcd_compaction_interval: std::time::Duration,
    ) -> Result<Self> {
        Self::new_with_options(config, etcd_compaction_interval, None).await
    }

    /// [`StorageBackend::new_with_etcd_compaction_interval`] plus the value
    /// transformers for encryption at rest (`--encryption-provider-config`).
    /// The SQLite, Redis and etcd backends apply them at their read/write
    /// boundary (`etcd3/store.go` `transformer.TransformToStorage` /
    /// `TransformFromStorage`).
    pub async fn new_with_options(
        config: StorageConfig,
        etcd_compaction_interval: std::time::Duration,
        transformers: Option<transform::TransformerHandle>,
    ) -> Result<Self> {
        match config {
            StorageConfig::Etcd { endpoints, tls } => {
                let storage = etcd::EtcdStorage::new_with_compaction_interval(
                    endpoints,
                    etcd_compaction_interval,
                    tls,
                )
                .await?;
                let storage = match transformers {
                    Some(handle) => storage.with_transformers(handle),
                    None => storage,
                };
                Ok(StorageBackend::Etcd(storage))
            }
            #[cfg(feature = "sqlite")]
            StorageConfig::Sqlite { path } => {
                let storage = match transformers {
                    Some(handle) => RhinoStorage::with_transformers(&path, handle).await?,
                    None => RhinoStorage::new(&path).await?,
                };
                Ok(StorageBackend::Sqlite(storage))
            }
            #[cfg(feature = "redis")]
            StorageConfig::Redis { url } => {
                let storage = match transformers {
                    Some(handle) => {
                        RhinoRedisStorage::new_redis_with_transformers(&url, handle).await?
                    }
                    None => RhinoRedisStorage::new_redis(&url).await?,
                };
                Ok(StorageBackend::Redis(storage))
            }
        }
    }

    /// Construct an in-memory backend suitable for unit/integration tests.
    /// Wraps `MemoryStorage` in an `Arc` so the same handle can be cloned by
    /// the caller (e.g. for `inject_conflicts(...)`) while the enum owns one
    /// copy.
    pub fn new_memory() -> Self {
        StorageBackend::Memory(Arc::new(MemoryStorage::new()))
    }

    /// Construct an API-client backend that proxies all `Storage` calls to the
    /// api-server over REST. The component keeps an ordinary
    /// `Arc<StorageBackend>` and never touches a real store directly.
    #[cfg(feature = "api-client")]
    pub fn new_api(client: Arc<kubernetes_rs_client::http::ApiClient>) -> Self {
        StorageBackend::Api(api_storage::ApiStorage::new(client))
    }

    /// Request a bound ServiceAccount token from the api-server (TokenRequest
    /// subresource) when running as an api-server client. Returns `Ok(Some(tok))`
    /// for the `Api` backend and `Ok(None)` for the storage-direct backends
    /// (all-in-one/native), where the caller self-mints with the in-process
    /// signing key the co-located api-server trusts.
    ///
    /// Mirrors the upstream kubelet, which always obtains projected SA tokens
    /// via `serviceaccounts/{name}/token` rather than signing them, so the
    /// tokens are accepted by the (possibly foreign/vanilla) api-server that
    /// issued them.
    ///
    /// `bound_pod` is the `(name, uid)` of the pod mounting the token; it binds
    /// the token to that pod via `spec.boundObjectRef` so the api-server stamps
    /// the pod/node claims a TokenReview reports as
    /// `authentication.kubernetes.io/pod-name` & friends (#1684).
    #[cfg_attr(not(feature = "api-client"), allow(unused_variables))]
    pub async fn create_sa_token(
        &self,
        namespace: &str,
        name: &str,
        audiences: &[String],
        expiration_seconds: i64,
        bound_pod: Option<(&str, &str)>,
    ) -> Result<Option<String>> {
        Ok(self
            .create_sa_token_status(namespace, name, audiences, expiration_seconds, bound_pod)
            .await?
            .map(|(token, _)| token))
    }

    /// [`Self::create_sa_token`] plus the status's `expirationTimestamp`:
    /// `Some((token, expirationTimestamp))` on the `Api` backend, `None` on the
    /// storage-direct backends.
    #[cfg_attr(not(feature = "api-client"), allow(unused_variables))]
    pub async fn create_sa_token_status(
        &self,
        namespace: &str,
        name: &str,
        audiences: &[String],
        expiration_seconds: i64,
        bound_pod: Option<(&str, &str)>,
    ) -> Result<Option<(String, String)>> {
        #[cfg(feature = "api-client")]
        if let StorageBackend::Api(s) = self {
            return s
                .create_sa_token_status(namespace, name, audiences, expiration_seconds, bound_pod)
                .await
                .map(Some);
        }
        Ok(None)
    }

    /// Gracefully evict a pod, in a mode-aware way (#1284). `mutated_pod` is the
    /// victim with `deletionTimestamp` + eviction status already applied.
    ///
    /// Storage-direct backends persist it whole (a single PUT) — the kubelet's
    /// own loop then observes `deletionTimestamp` and terminates it, exactly as
    /// before. The `Api` backend can't (the api-server owns `deletionTimestamp`
    /// on a PUT), so it stamps the status via `/status` then issues a real
    /// graceful `DELETE` with `grace_seconds`. Mirrors the scheduler's
    /// `DataPlane::evict_pod_for_preemption`.
    ///
    /// `grace_seconds` is only consumed by the `Api` backend's graceful
    /// `DELETE`; the storage-direct backends carry the grace period inside
    /// `mutated_pod`'s `deletionGracePeriodSeconds` and just persist it. When the
    /// `api-client` feature is off the `Api` arm is compiled out, so the
    /// parameter is legitimately unused — silence the lint only in that config.
    #[cfg_attr(not(feature = "api-client"), allow(unused_variables))]
    pub async fn evict_pod<T>(&self, key: &str, mutated_pod: &T, grace_seconds: i64) -> Result<()>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        match self {
            #[cfg(feature = "api-client")]
            StorageBackend::Api(s) => s.evict_pod_graceful(key, mutated_pod, grace_seconds).await,
            _ => {
                Storage::update(self, key, mutated_pod).await?;
                Ok(())
            }
        }
    }

    /// Attach an in-process event bus to the backend so internal `watch()`
    /// consumers get the in-process fast path. Only valid in a single-writer
    /// (all-in-one) process. No-op for etcd/memory: memory already has an
    /// in-process bus, and etcd keeps its native watch.
    pub fn enable_event_bus(&mut self) {
        match self {
            #[cfg(feature = "sqlite")]
            StorageBackend::Sqlite(s) => {
                s.set_event_bus(EventBus::new(event_bus::DEFAULT_CAPACITY))
            }
            #[cfg(feature = "redis")]
            StorageBackend::Redis(s) => s.set_event_bus(EventBus::new(event_bus::DEFAULT_CAPACITY)),
            _ => {}
        }
    }

    /// Native backend watch, bypassing any attached event bus. The api-server
    /// watch cache uses this so external HTTP watch clients keep the
    /// globally-RV-ordered feed even when the bus is enabled for internal
    /// consumers.
    pub async fn watch_backend(&self, prefix: &str) -> Result<WatchStream> {
        let prefix = prepare_key(RESOURCE_PREFIX, prefix, true)?;
        let prefix = prefix.as_str();
        match self {
            StorageBackend::Etcd(s) => Storage::watch(s, prefix).await,
            #[cfg(feature = "sqlite")]
            StorageBackend::Sqlite(s) => s.watch_native(prefix).await,
            #[cfg(feature = "redis")]
            StorageBackend::Redis(s) => s.watch_native(prefix).await,
            StorageBackend::Memory(s) => Storage::watch(s.as_ref(), prefix).await,
            #[cfg(feature = "api-client")]
            StorageBackend::Api(s) => Storage::watch(s, prefix).await,
        }
    }
}

/// Run one backend operation unless the request context is done first.
///
/// Every `StorageBackend` call goes through here, the single dispatch point
/// where Go's etcd3 store observes `ctx.Done()` (staging/.../storage/etcd3/
/// store.go: each `client.KV` call takes the request `ctx`, and
/// `clientv3` returns `ctx.Err()` once it is done). The context is the
/// task-local [`kubernetes_rs_common::cancellation`] one the api-server's
/// timeout filter installs (request_deadline.go:91-96); outside a request
/// (controllers, tests) there is none and this is just `op`.
///
/// Cancelling a multi-step handler between two storage calls leaves it
/// half-done, exactly as Go does when `ctx` is cancelled between two etcd
/// calls; a write already submitted to the backend may still be applied.
pub async fn cancellable<T>(op: impl std::future::Future<Output = Result<T>>) -> Result<T> {
    match kubernetes_rs_common::cancellation::run_until_done(op).await {
        Ok(r) => r,
        Err(done) => Err(done.into()),
    }
}

#[async_trait]
impl Storage for StorageBackend {
    async fn create<T>(&self, key: &str, value: &T) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        prepare_key(RESOURCE_PREFIX, key, false)?;
        cancellable(async {
            match self {
                StorageBackend::Etcd(s) => Storage::create(s, key, value).await,
                #[cfg(feature = "sqlite")]
                StorageBackend::Sqlite(s) => Storage::create(s, key, value).await,
                #[cfg(feature = "redis")]
                StorageBackend::Redis(s) => Storage::create(s, key, value).await,
                StorageBackend::Memory(s) => Storage::create(s.as_ref(), key, value).await,
                #[cfg(feature = "api-client")]
                StorageBackend::Api(s) => Storage::create(s, key, value).await,
            }
        })
        .await
    }

    async fn get<T>(&self, key: &str) -> Result<T>
    where
        T: DeserializeOwned + Send + Sync,
    {
        prepare_key(RESOURCE_PREFIX, key, false)?;
        cancellable(async {
            match self {
                StorageBackend::Etcd(s) => Storage::get(s, key).await,
                #[cfg(feature = "sqlite")]
                StorageBackend::Sqlite(s) => Storage::get(s, key).await,
                #[cfg(feature = "redis")]
                StorageBackend::Redis(s) => Storage::get(s, key).await,
                StorageBackend::Memory(s) => Storage::get(s.as_ref(), key).await,
                #[cfg(feature = "api-client")]
                StorageBackend::Api(s) => Storage::get(s, key).await,
            }
        })
        .await
    }

    async fn update<T>(&self, key: &str, value: &T) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        prepare_key(RESOURCE_PREFIX, key, false)?;
        cancellable(async {
            // No-op update short-circuit (upstream parity). Kubernetes' etcd3 store
            // skips the write when the new object is byte-identical to what is
            // stored, modulo resourceVersion — no write, no resourceVersion bump,
            // and crucially no watch event:
            //   staging/.../apiserver/pkg/storage/etcd3/store.go:
            //     if !origState.stale && bytes.Equal(data, origState.data) { return }
            // Without this, an idempotent controller update — e.g. cert-manager's
            // cainjector re-setting the SAME caBundle on a webhook config every
            // reconcile — publishes a MODIFIED event each time, which re-triggers
            // the controller into a ~20/sec hot-loop (#1566). The Api backend
            // proxies to a real api-server that already applies this semantic, so
            // skip the extra network round-trip there.
            let is_api_backend = {
                #[cfg(feature = "api-client")]
                {
                    matches!(self, StorageBackend::Api(_))
                }
                #[cfg(not(feature = "api-client"))]
                {
                    false
                }
            };
            // `getState` (etcd3/store.go) returns the decoded data and the `stale`
            // flag of ONE read: `!origState.stale &&` of the check above means a
            // stale object is always rewritten, so the write re-encrypts it under
            // the primary. A failed read or transform is an error, not "fresh".
            #[allow(unused_mut)]
            let mut skip_noop = is_api_backend;
            #[allow(unused_mut)]
            let mut current: Option<serde_json::Value> = None;
            if let Some((candidate, stale)) = self.decoded_state(key).await? {
                if stale {
                    skip_noop = true;
                } else {
                    current = Some(candidate);
                }
            } else if !matches!(self, StorageBackend::Memory(_)) && !is_api_backend {
                // no such key (the backend update reports it)
                skip_noop = true;
            }
            if !skip_noop {
                if let Ok(incoming) = serde_json::to_value(value) {
                    let current = match current {
                        Some(c) => Some(c),
                        None => match Storage::get::<serde_json::Value>(self, key).await {
                            Ok(c) => Some(c),
                            // Missing key: the backend update reports it.
                            Err(Error::NotFound(_)) => None,
                            Err(e) => return Err(e),
                        },
                    };
                    if let Some(current) = current {
                        // Only short-circuit when the caller's resourceVersion is
                        // absent or matches the stored one. A stale RV with
                        // otherwise-identical content must still surface a Conflict
                        // (upstream checks the precondition before the no-op
                        // short-circuit), so let those fall through to the backend.
                        let cur_rv = current.pointer("/metadata/resourceVersion");
                        let incoming_rv = incoming.pointer("/metadata/resourceVersion");
                        let rv_compatible = incoming_rv.is_none() || incoming_rv == cur_rv;
                        if rv_compatible
                            && objects_equal_ignoring_resource_version(&current, &incoming)
                        {
                            return serde_json::from_value(current).map_err(Error::Serialization);
                        }
                    }
                }
            }
            match self {
                StorageBackend::Etcd(s) => Storage::update(s, key, value).await,
                #[cfg(feature = "sqlite")]
                StorageBackend::Sqlite(s) => Storage::update(s, key, value).await,
                #[cfg(feature = "redis")]
                StorageBackend::Redis(s) => Storage::update(s, key, value).await,
                StorageBackend::Memory(s) => Storage::update(s.as_ref(), key, value).await,
                #[cfg(feature = "api-client")]
                StorageBackend::Api(s) => Storage::update(s, key, value).await,
            }
        })
        .await
    }

    async fn create_with_ttl<T>(&self, key: &str, value: &T, ttl: u64) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        prepare_key(RESOURCE_PREFIX, key, false)?;
        cancellable(async {
            match self {
                StorageBackend::Etcd(s) => Storage::create_with_ttl(s, key, value, ttl).await,
                #[cfg(feature = "sqlite")]
                StorageBackend::Sqlite(s) => Storage::create_with_ttl(s, key, value, ttl).await,
                #[cfg(feature = "redis")]
                StorageBackend::Redis(s) => Storage::create_with_ttl(s, key, value, ttl).await,
                StorageBackend::Memory(s) => {
                    Storage::create_with_ttl(s.as_ref(), key, value, ttl).await
                }
                #[cfg(feature = "api-client")]
                StorageBackend::Api(s) => Storage::create_with_ttl(s, key, value, ttl).await,
            }
        })
        .await
    }

    /// Unlike [`Storage::update`] this has no no-op short-circuit: the write
    /// is what replaces the key's TTL.
    async fn is_stale(&self, key: &str) -> Result<bool> {
        prepare_key(RESOURCE_PREFIX, key, false)?;
        cancellable(async {
            Ok(self
                .decoded_state(key)
                .await?
                .is_some_and(|(_, stale)| stale))
        })
        .await
    }

    async fn update_with_ttl<T>(&self, key: &str, value: &T, ttl: u64) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        prepare_key(RESOURCE_PREFIX, key, false)?;
        cancellable(async {
            // Same `getState` decode-and-validate as `update`: an undecodable
            // existing object must abort the write.
            self.decoded_state(key).await?;
            match self {
                StorageBackend::Etcd(s) => Storage::update_with_ttl(s, key, value, ttl).await,
                #[cfg(feature = "sqlite")]
                StorageBackend::Sqlite(s) => Storage::update_with_ttl(s, key, value, ttl).await,
                #[cfg(feature = "redis")]
                StorageBackend::Redis(s) => Storage::update_with_ttl(s, key, value, ttl).await,
                StorageBackend::Memory(s) => {
                    Storage::update_with_ttl(s.as_ref(), key, value, ttl).await
                }
                #[cfg(feature = "api-client")]
                StorageBackend::Api(s) => Storage::update_with_ttl(s, key, value, ttl).await,
            }
        })
        .await
    }

    async fn update_subresource<T>(&self, key: &str, subresource: &str, value: &T) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        prepare_key(RESOURCE_PREFIX, key, false)?;
        cancellable(async {
            match self {
                StorageBackend::Etcd(s) => {
                    Storage::update_subresource(s, key, subresource, value).await
                }
                #[cfg(feature = "sqlite")]
                StorageBackend::Sqlite(s) => {
                    Storage::update_subresource(s, key, subresource, value).await
                }
                #[cfg(feature = "redis")]
                StorageBackend::Redis(s) => {
                    Storage::update_subresource(s, key, subresource, value).await
                }
                StorageBackend::Memory(s) => {
                    Storage::update_subresource(s.as_ref(), key, subresource, value).await
                }
                #[cfg(feature = "api-client")]
                StorageBackend::Api(s) => {
                    Storage::update_subresource(s, key, subresource, value).await
                }
            }
        })
        .await
    }

    /// Only the `Api` variant has a discovery to ask.
    async fn server_preferred_resources(&self) -> Result<Option<ServerResources>> {
        #[cfg(feature = "api-client")]
        if let StorageBackend::Api(s) = self {
            return Storage::server_preferred_resources(s).await;
        }
        Ok(None)
    }

    /// Only the `Api` variant has a discovery to ask.
    async fn discovery_document(&self, path: &str) -> Result<DiscoveryDocument> {
        #[cfg(feature = "api-client")]
        if let StorageBackend::Api(s) = self {
            return Storage::discovery_document(s, path).await;
        }
        let _ = path;
        Ok(DiscoveryDocument::Unsupported)
    }

    async fn kind_mapping(
        &self,
        group: &str,
        version: &str,
        kind: &str,
    ) -> Result<Option<(String, bool)>> {
        #[cfg(feature = "api-client")]
        if let StorageBackend::Api(s) = self {
            return Storage::kind_mapping(s, group, version, kind).await;
        }
        let _ = (group, version, kind);
        Ok(None)
    }

    /// The `Api` variant asks the api-server; the other backends do what the
    /// trait default does.
    async fn scale_mappings(&self, group: &str, kind: &str) -> Result<Vec<ScaleResource>> {
        #[cfg(feature = "api-client")]
        if let StorageBackend::Api(s) = self {
            return Storage::scale_mappings(s, group, kind).await;
        }
        scale::mappings(self, group, kind).await
    }

    async fn get_scale(
        &self,
        resource: &ScaleResource,
        namespace: &str,
        name: &str,
    ) -> Result<serde_json::Value> {
        #[cfg(feature = "api-client")]
        if let StorageBackend::Api(s) = self {
            return Storage::get_scale(s, resource, namespace, name).await;
        }
        scale::get(self, resource, namespace, name).await
    }

    async fn update_scale(
        &self,
        resource: &ScaleResource,
        namespace: &str,
        name: &str,
        scale: &serde_json::Value,
    ) -> Result<()> {
        #[cfg(feature = "api-client")]
        if let StorageBackend::Api(s) = self {
            return Storage::update_scale(s, resource, namespace, name, scale).await;
        }
        scale::update(self, resource, namespace, name, scale).await
    }

    /// Status writes must reach the inner backend's `update_status` — for the
    /// `Api` variant that routes to the `/status` subresource, which a plain
    /// `update` (full PUT) would otherwise strip. Other backends keep the
    /// default get+graft+update behavior.
    async fn update_status<T>(&self, key: &str, value: &T) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        prepare_key(RESOURCE_PREFIX, key, false)?;
        cancellable(async {
            match self {
                #[cfg(feature = "api-client")]
                StorageBackend::Api(s) => Storage::update_status(s, key, value).await,
                // Non-API backends: replicate the trait default (graft only the
                // incoming status onto the freshly-read object, CAS-retry on
                // conflict) — they don't separate status, so update() persists it.
                _ => {
                    let incoming = serde_json::to_value(value).map_err(Error::Serialization)?;
                    let new_status = incoming.get("status").cloned();
                    loop {
                        let mut current: serde_json::Value = Storage::get(self, key).await?;
                        if let Some(obj) = current.as_object_mut() {
                            match &new_status {
                                Some(status) => {
                                    obj.insert("status".to_string(), status.clone());
                                }
                                None => {
                                    obj.remove("status");
                                }
                            }
                        }
                        match Storage::update::<serde_json::Value>(self, key, &current).await {
                            Ok(updated) => {
                                return serde_json::from_value(updated)
                                    .map_err(Error::Serialization)
                            }
                            Err(Error::Conflict(_)) => continue,
                            Err(e) => return Err(e),
                        }
                    }
                }
            }
        })
        .await
    }

    /// `Api` PUTs `/status` (the api-server does the compare); every other
    /// variant runs the default over `StorageBackend::{get,update}`, which
    /// dispatch to the backend's own guarded `update`.
    async fn update_status_cas<T>(&self, key: &str, value: &T) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        prepare_key(RESOURCE_PREFIX, key, false)?;
        cancellable(async {
            match self {
                #[cfg(feature = "api-client")]
                StorageBackend::Api(s) => Storage::update_status_cas(s, key, value).await,
                _ => update_status_cas_via_update(self, key, value).await,
            }
        })
        .await
    }

    /// `Api` sends a real status PATCH; direct variants write `full`.
    async fn patch_status_strategic_merge<T>(
        &self,
        key: &str,
        patch: &serde_json::Value,
        _full: &T,
    ) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        prepare_key(RESOURCE_PREFIX, key, false)?;
        cancellable(async {
            match self {
                #[cfg(feature = "api-client")]
                StorageBackend::Api(s) => {
                    Storage::patch_status_strategic_merge(s, key, patch, _full).await
                }
                _ => patch_status_via_update(self, key, patch, _full).await,
            }
        })
        .await
    }

    /// `Api` sends a real PATCH; every other variant runs the default CAS
    /// loop over `StorageBackend::{get,update}`.
    async fn patch_strategic_merge<T>(&self, key: &str, patch: &serde_json::Value) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        prepare_key(RESOURCE_PREFIX, key, false)?;
        cancellable(async {
            match self {
                #[cfg(feature = "api-client")]
                StorageBackend::Api(s) => Storage::patch_strategic_merge(s, key, patch).await,
                _ => patch_via_update(self, key, patch).await,
            }
        })
        .await
    }

    /// `Api` sends a real PATCH; every other variant patches in place and
    /// writes with the TTL.
    async fn patch_strategic_merge_with_ttl<T>(
        &self,
        key: &str,
        patch: &serde_json::Value,
        ttl: u64,
    ) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        prepare_key(RESOURCE_PREFIX, key, false)?;
        cancellable(async {
            match self {
                #[cfg(feature = "api-client")]
                StorageBackend::Api(s) => {
                    Storage::patch_strategic_merge_with_ttl(s, key, patch, ttl).await
                }
                _ => patch_via_update_with_preconditions(self, key, patch, None, Some(ttl)).await,
            }
        })
        .await
    }

    /// `Api` sends the preconditions in the PATCH body; every other variant
    /// checks them inside the default CAS loop.
    async fn patch_strategic_merge_with_preconditions<T>(
        &self,
        key: &str,
        patch: &serde_json::Value,
        preconditions: &Preconditions,
    ) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        prepare_key(RESOURCE_PREFIX, key, false)?;
        cancellable(async {
            match self {
                #[cfg(feature = "api-client")]
                StorageBackend::Api(s) => {
                    Storage::patch_strategic_merge_with_preconditions(s, key, patch, preconditions)
                        .await
                }
                _ => {
                    patch_via_update_with_preconditions(self, key, patch, Some(preconditions), None)
                        .await
                }
            }
        })
        .await
    }

    /// `Api` sends a real apply PATCH; every other variant runs the default
    /// apply loop over `StorageBackend::{get,update,create}`.
    async fn apply<T>(
        &self,
        key: &str,
        apply_config: &serde_json::Value,
        field_manager: &str,
        force: bool,
        subresource: Option<&str>,
    ) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        prepare_key(RESOURCE_PREFIX, key, false)?;
        cancellable(async {
            match self {
                #[cfg(feature = "api-client")]
                StorageBackend::Api(s) => {
                    Storage::apply(s, key, apply_config, field_manager, force, subresource).await
                }
                _ => {
                    apply_via_update(self, key, apply_config, field_manager, force, subresource)
                        .await
                }
            }
        })
        .await
    }

    async fn update_raw(&self, key: &str, value: &serde_json::Value) -> Result<()> {
        prepare_key(RESOURCE_PREFIX, key, false)?;
        cancellable(async {
            match self {
                StorageBackend::Etcd(s) => Storage::update_raw(s, key, value).await,
                #[cfg(feature = "sqlite")]
                StorageBackend::Sqlite(s) => Storage::update_raw(s, key, value).await,
                #[cfg(feature = "redis")]
                StorageBackend::Redis(s) => Storage::update_raw(s, key, value).await,
                StorageBackend::Memory(s) => Storage::update_raw(s.as_ref(), key, value).await,
                #[cfg(feature = "api-client")]
                StorageBackend::Api(s) => Storage::update_raw(s, key, value).await,
            }
        })
        .await
    }

    async fn delete(&self, key: &str) -> Result<()> {
        prepare_key(RESOURCE_PREFIX, key, false)?;
        cancellable(async {
            match self {
                StorageBackend::Etcd(s) => Storage::delete(s, key).await,
                #[cfg(feature = "sqlite")]
                StorageBackend::Sqlite(s) => Storage::delete(s, key).await,
                #[cfg(feature = "redis")]
                StorageBackend::Redis(s) => Storage::delete(s, key).await,
                StorageBackend::Memory(s) => Storage::delete(s.as_ref(), key).await,
                #[cfg(feature = "api-client")]
                StorageBackend::Api(s) => Storage::delete(s, key).await,
            }
        })
        .await
    }

    async fn delete_with_preconditions(
        &self,
        key: &str,
        preconditions: &Preconditions,
    ) -> Result<()> {
        prepare_key(RESOURCE_PREFIX, key, false)?;
        cancellable(async {
            match self {
                StorageBackend::Etcd(s) => {
                    Storage::delete_with_preconditions(s, key, preconditions).await
                }
                #[cfg(feature = "sqlite")]
                StorageBackend::Sqlite(s) => {
                    Storage::delete_with_preconditions(s, key, preconditions).await
                }
                #[cfg(feature = "redis")]
                StorageBackend::Redis(s) => {
                    Storage::delete_with_preconditions(s, key, preconditions).await
                }
                StorageBackend::Memory(s) => {
                    Storage::delete_with_preconditions(s.as_ref(), key, preconditions).await
                }
                #[cfg(feature = "api-client")]
                StorageBackend::Api(s) => {
                    Storage::delete_with_preconditions(s, key, preconditions).await
                }
            }
        })
        .await
    }

    async fn delete_returning_revision(
        &self,
        key: &str,
        preconditions: &Preconditions,
    ) -> Result<Option<i64>> {
        prepare_key(RESOURCE_PREFIX, key, false)?;
        cancellable(async {
            match self {
                StorageBackend::Etcd(s) => {
                    Storage::delete_returning_revision(s, key, preconditions).await
                }
                #[cfg(feature = "sqlite")]
                StorageBackend::Sqlite(s) => {
                    Storage::delete_returning_revision(s, key, preconditions).await
                }
                #[cfg(feature = "redis")]
                StorageBackend::Redis(s) => {
                    Storage::delete_returning_revision(s, key, preconditions).await
                }
                StorageBackend::Memory(s) => {
                    Storage::delete_returning_revision(s.as_ref(), key, preconditions).await
                }
                #[cfg(feature = "api-client")]
                StorageBackend::Api(s) => {
                    Storage::delete_returning_revision(s, key, preconditions).await
                }
            }
        })
        .await
    }

    async fn delete_foreground_with_preconditions(
        &self,
        key: &str,
        preconditions: &Preconditions,
    ) -> Result<()> {
        prepare_key(RESOURCE_PREFIX, key, false)?;
        cancellable(async {
            match self {
                StorageBackend::Etcd(s) => {
                    Storage::delete_foreground_with_preconditions(s, key, preconditions).await
                }
                #[cfg(feature = "sqlite")]
                StorageBackend::Sqlite(s) => {
                    Storage::delete_foreground_with_preconditions(s, key, preconditions).await
                }
                #[cfg(feature = "redis")]
                StorageBackend::Redis(s) => {
                    Storage::delete_foreground_with_preconditions(s, key, preconditions).await
                }
                StorageBackend::Memory(s) => {
                    Storage::delete_foreground_with_preconditions(s.as_ref(), key, preconditions)
                        .await
                }
                #[cfg(feature = "api-client")]
                StorageBackend::Api(s) => {
                    Storage::delete_foreground_with_preconditions(s, key, preconditions).await
                }
            }
        })
        .await
    }

    async fn delete_gracefully(&self, key: &str) -> Result<()> {
        prepare_key(RESOURCE_PREFIX, key, false)?;
        cancellable(async {
            match self {
                StorageBackend::Etcd(s) => Storage::delete_gracefully(s, key).await,
                #[cfg(feature = "sqlite")]
                StorageBackend::Sqlite(s) => Storage::delete_gracefully(s, key).await,
                #[cfg(feature = "redis")]
                StorageBackend::Redis(s) => Storage::delete_gracefully(s, key).await,
                StorageBackend::Memory(s) => Storage::delete_gracefully(s.as_ref(), key).await,
                #[cfg(feature = "api-client")]
                StorageBackend::Api(s) => Storage::delete_gracefully(s, key).await,
            }
        })
        .await
    }

    async fn delete_with_propagation(
        &self,
        key: &str,
        preconditions: &Preconditions,
        policy: Option<DeletionPropagation>,
    ) -> Result<()> {
        prepare_key(RESOURCE_PREFIX, key, false)?;
        cancellable(async {
            match self {
                StorageBackend::Etcd(s) => {
                    Storage::delete_with_propagation(s, key, preconditions, policy).await
                }
                #[cfg(feature = "sqlite")]
                StorageBackend::Sqlite(s) => {
                    Storage::delete_with_propagation(s, key, preconditions, policy).await
                }
                #[cfg(feature = "redis")]
                StorageBackend::Redis(s) => {
                    Storage::delete_with_propagation(s, key, preconditions, policy).await
                }
                StorageBackend::Memory(s) => {
                    Storage::delete_with_propagation(s.as_ref(), key, preconditions, policy).await
                }
                #[cfg(feature = "api-client")]
                StorageBackend::Api(s) => {
                    Storage::delete_with_propagation(s, key, preconditions, policy).await
                }
            }
        })
        .await
    }

    async fn patch_object(
        &self,
        key: &str,
        patch: &serde_json::Value,
        patch_type: PatchType,
    ) -> Result<serde_json::Value> {
        prepare_key(RESOURCE_PREFIX, key, false)?;
        cancellable(async {
            match self {
                StorageBackend::Etcd(s) => Storage::patch_object(s, key, patch, patch_type).await,
                #[cfg(feature = "sqlite")]
                StorageBackend::Sqlite(s) => Storage::patch_object(s, key, patch, patch_type).await,
                #[cfg(feature = "redis")]
                StorageBackend::Redis(s) => Storage::patch_object(s, key, patch, patch_type).await,
                StorageBackend::Memory(s) => {
                    Storage::patch_object(s.as_ref(), key, patch, patch_type).await
                }
                #[cfg(feature = "api-client")]
                StorageBackend::Api(s) => Storage::patch_object(s, key, patch, patch_type).await,
            }
        })
        .await
    }

    async fn delete_collection(&self, prefix: &str) -> Result<bool> {
        let prefix = prepare_key(RESOURCE_PREFIX, prefix, true)?;
        let prefix = prefix.as_str();
        cancellable(async {
            match self {
                StorageBackend::Etcd(s) => Storage::delete_collection(s, prefix).await,
                #[cfg(feature = "sqlite")]
                StorageBackend::Sqlite(s) => Storage::delete_collection(s, prefix).await,
                #[cfg(feature = "redis")]
                StorageBackend::Redis(s) => Storage::delete_collection(s, prefix).await,
                StorageBackend::Memory(s) => Storage::delete_collection(s.as_ref(), prefix).await,
                #[cfg(feature = "api-client")]
                StorageBackend::Api(s) => Storage::delete_collection(s, prefix).await,
            }
        })
        .await
    }

    async fn list<T>(&self, prefix: &str) -> Result<Vec<T>>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        let prefix = prepare_key(RESOURCE_PREFIX, prefix, true)?;
        let prefix = prefix.as_str();
        cancellable(async {
            match self {
                StorageBackend::Etcd(s) => Storage::list(s, prefix).await,
                #[cfg(feature = "sqlite")]
                StorageBackend::Sqlite(s) => Storage::list(s, prefix).await,
                #[cfg(feature = "redis")]
                StorageBackend::Redis(s) => Storage::list(s, prefix).await,
                StorageBackend::Memory(s) => Storage::list(s.as_ref(), prefix).await,
                #[cfg(feature = "api-client")]
                StorageBackend::Api(s) => Storage::list(s, prefix).await,
            }
        })
        .await
    }

    // Dispatch explicitly rather than inheriting the trait default: the default
    // ignores the revision and reads live, so an un-dispatched
    // `list_at_revision` would silently unpin every paged list served through
    // this enum (wrong data, not a compile error).
    async fn list_at_revision<T>(&self, prefix: &str, revision: i64) -> Result<Vec<T>>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        let prefix = prepare_key(RESOURCE_PREFIX, prefix, true)?;
        let prefix = prefix.as_str();
        cancellable(async {
            match self {
                StorageBackend::Etcd(s) => Storage::list_at_revision(s, prefix, revision).await,
                #[cfg(feature = "sqlite")]
                StorageBackend::Sqlite(s) => Storage::list_at_revision(s, prefix, revision).await,
                #[cfg(feature = "redis")]
                StorageBackend::Redis(s) => Storage::list_at_revision(s, prefix, revision).await,
                StorageBackend::Memory(s) => {
                    Storage::list_at_revision(s.as_ref(), prefix, revision).await
                }
                #[cfg(feature = "api-client")]
                StorageBackend::Api(s) => Storage::list_at_revision(s, prefix, revision).await,
            }
        })
        .await
    }

    async fn list_paginated<T>(
        &self,
        prefix: &str,
        limit: usize,
        continue_token: Option<&str>,
    ) -> Result<(Vec<T>, Option<String>)>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        let prefix = prepare_key(RESOURCE_PREFIX, prefix, true)?;
        let prefix = prefix.as_str();
        cancellable(async {
            match self {
                StorageBackend::Etcd(s) => {
                    Storage::list_paginated(s, prefix, limit, continue_token).await
                }
                #[cfg(feature = "sqlite")]
                StorageBackend::Sqlite(s) => {
                    Storage::list_paginated(s, prefix, limit, continue_token).await
                }
                #[cfg(feature = "redis")]
                StorageBackend::Redis(s) => {
                    Storage::list_paginated(s, prefix, limit, continue_token).await
                }
                StorageBackend::Memory(s) => {
                    Storage::list_paginated(s.as_ref(), prefix, limit, continue_token).await
                }
                #[cfg(feature = "api-client")]
                StorageBackend::Api(s) => {
                    Storage::list_paginated(s, prefix, limit, continue_token).await
                }
            }
        })
        .await
    }

    async fn watch(&self, prefix: &str) -> Result<WatchStream> {
        let prefix = prepare_key(RESOURCE_PREFIX, prefix, true)?;
        let prefix = prefix.as_str();
        cancellable(async {
            match self {
                StorageBackend::Etcd(s) => Storage::watch(s, prefix).await,
                #[cfg(feature = "sqlite")]
                StorageBackend::Sqlite(s) => Storage::watch(s, prefix).await,
                #[cfg(feature = "redis")]
                StorageBackend::Redis(s) => Storage::watch(s, prefix).await,
                StorageBackend::Memory(s) => Storage::watch(s.as_ref(), prefix).await,
                #[cfg(feature = "api-client")]
                StorageBackend::Api(s) => Storage::watch(s, prefix).await,
            }
        })
        .await
    }

    async fn watch_from_revision(&self, prefix: &str, revision: i64) -> Result<WatchStream> {
        let prefix = prepare_key(RESOURCE_PREFIX, prefix, true)?;
        let prefix = prefix.as_str();
        cancellable(async {
            match self {
                StorageBackend::Etcd(s) => Storage::watch_from_revision(s, prefix, revision).await,
                #[cfg(feature = "sqlite")]
                StorageBackend::Sqlite(s) => {
                    Storage::watch_from_revision(s, prefix, revision).await
                }
                #[cfg(feature = "redis")]
                StorageBackend::Redis(s) => Storage::watch_from_revision(s, prefix, revision).await,
                StorageBackend::Memory(s) => {
                    Storage::watch_from_revision(s.as_ref(), prefix, revision).await
                }
                #[cfg(feature = "api-client")]
                StorageBackend::Api(s) => Storage::watch_from_revision(s, prefix, revision).await,
            }
        })
        .await
    }

    /// The api-server names one object with a `metadata.name` selector
    /// (`ApiStorage`); a store's watches are filtered as the default does.
    async fn watch_object_from_revision(&self, key: &str, revision: i64) -> Result<WatchStream> {
        #[cfg(feature = "api-client")]
        if let StorageBackend::Api(s) = self {
            return s.watch_object_from_revision(key, revision).await;
        }
        let (collection, name) = key
            .rsplit_once('/')
            .ok_or_else(|| Error::Storage(format!("invalid key: {key:?}")))?;
        let stream = self
            .watch_from_revision(&format!("{collection}/"), revision)
            .await?;
        Ok(only_object(stream, name.to_string()))
    }

    /// A backend that reaches storage through the api-server probes the
    /// api-server connection (`ApiStorage::readiness_check`), not a
    /// `/registry/health` key it could not resolve; every other backend reads the
    /// key, as the trait default does.
    async fn readiness_check(&self) -> Result<()> {
        #[cfg(feature = "api-client")]
        if let StorageBackend::Api(s) = self {
            return Storage::readiness_check(s).await;
        }
        probe_health_key(self).await
    }

    async fn current_revision(&self) -> Result<i64> {
        cancellable(async {
            match self {
                StorageBackend::Etcd(s) => match etcd_overrides::request_resource_prefix() {
                    Some(prefix) => s.current_revision_of(&prefix).await,
                    None => Storage::current_revision(s).await,
                },
                #[cfg(feature = "sqlite")]
                StorageBackend::Sqlite(s) => Storage::current_revision(s).await,
                #[cfg(feature = "redis")]
                StorageBackend::Redis(s) => Storage::current_revision(s).await,
                StorageBackend::Memory(s) => Storage::current_revision(s.as_ref()).await,
                #[cfg(feature = "api-client")]
                StorageBackend::Api(s) => Storage::current_revision(s).await,
            }
        })
        .await
    }

    async fn current_revision_of(&self, prefix: &str) -> Result<i64> {
        match self {
            StorageBackend::Etcd(s) => cancellable(s.current_revision_of(prefix)).await,
            _ => self.current_revision().await,
        }
    }

    async fn is_revision_compacted_of(&self, prefix: &str, revision: i64) -> Result<bool> {
        match self {
            StorageBackend::Etcd(s) => {
                cancellable(s.is_revision_compacted_of(prefix, revision)).await
            }
            _ => self.is_revision_compacted(revision).await,
        }
    }

    async fn is_revision_compacted(&self, revision: i64) -> Result<bool> {
        cancellable(async {
            match self {
                StorageBackend::Etcd(s) => match etcd_overrides::request_resource_prefix() {
                    Some(prefix) => s.is_revision_compacted_of(&prefix, revision).await,
                    None => Storage::is_revision_compacted(s, revision).await,
                },
                #[cfg(feature = "sqlite")]
                StorageBackend::Sqlite(s) => Storage::is_revision_compacted(s, revision).await,
                #[cfg(feature = "redis")]
                StorageBackend::Redis(s) => Storage::is_revision_compacted(s, revision).await,
                StorageBackend::Memory(s) => {
                    Storage::is_revision_compacted(s.as_ref(), revision).await
                }
                #[cfg(feature = "api-client")]
                StorageBackend::Api(s) => Storage::is_revision_compacted(s, revision).await,
            }
        })
        .await
    }
}

// AuthzStorage for StorageBackend — delegates to the inner implementation.
#[async_trait]
impl kubernetes_rs_common::authz::AuthzStorage for StorageBackend {
    async fn get<T>(&self, key: &str, namespace: Option<&str>) -> Result<T>
    where
        T: DeserializeOwned + Send + Sync,
    {
        match self {
            StorageBackend::Etcd(s) => AuthzStorage::get(s, key, namespace).await,
            #[cfg(feature = "sqlite")]
            StorageBackend::Sqlite(s) => AuthzStorage::get(s, key, namespace).await,
            #[cfg(feature = "redis")]
            StorageBackend::Redis(s) => AuthzStorage::get(s, key, namespace).await,
            StorageBackend::Memory(s) => AuthzStorage::get(s.as_ref(), key, namespace).await,
            // The API-client backend is used by node/controller components that
            // never run the authorizer (only the api-server does, with a real
            // backend), so AuthzStorage is unreachable here.
            #[cfg(feature = "api-client")]
            StorageBackend::Api(_) => Err(Error::Internal(
                "AuthzStorage is not supported on the API-client backend".into(),
            )),
        }
    }

    async fn list<T>(&self, namespace: Option<&str>) -> Result<Vec<T>>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        match self {
            StorageBackend::Etcd(s) => AuthzStorage::list(s, namespace).await,
            #[cfg(feature = "sqlite")]
            StorageBackend::Sqlite(s) => AuthzStorage::list(s, namespace).await,
            #[cfg(feature = "redis")]
            StorageBackend::Redis(s) => AuthzStorage::list(s, namespace).await,
            StorageBackend::Memory(s) => AuthzStorage::list(s.as_ref(), namespace).await,
            #[cfg(feature = "api-client")]
            StorageBackend::Api(_) => Err(Error::Internal(
                "AuthzStorage is not supported on the API-client backend".into(),
            )),
        }
    }
}

/// The registry prefix every stored key lives under (`/registry/`).
pub const RESOURCE_PREFIX: &str = "/registry/";

/// `storage.PrepareKey` (`apiserver/pkg/storage/interfaces.go:395`): rejects
/// `..`/`.` path elements, empty keys and keys outside `resource_prefix`, and
/// gives a recursive (prefix) request its trailing `/`. As in etcd3
/// `store.go` (`keyPrefix, err := s.prepareKey(key, opts.Recursive)` at :737,
/// `:963` for watch), the returned key is what reaches the backend, so
/// `/registry/pods` cannot prefix-match `/registry/podsecuritypolicies/...`.
pub fn prepare_key(resource_prefix: &str, key: &str, recursive: bool) -> Result<String> {
    let invalid = || Error::Storage(format!("invalid key: {key:?}"));
    if key == ".."
        || key.starts_with("../")
        || key.ends_with("/..")
        || key.contains("/../")
        || key == "."
        || key.starts_with("./")
        || key.ends_with("/.")
        || key.contains("/./")
    {
        return Err(invalid());
    }
    if key.is_empty() || key == "/" {
        return Err(Error::Storage(format!("empty key: {key:?}")));
    }
    let mut key = key.to_string();
    if recursive && !key.ends_with('/') {
        key.push('/');
    }
    if !key.starts_with(resource_prefix) {
        return Err(Error::Storage(format!(
            "invalid key: {key:?} lacks resource prefix: {resource_prefix:?}"
        )));
    }
    Ok(key)
}

/// Helper function to build resource keys
pub fn build_key(resource_type: &str, namespace: Option<&str>, name: &str) -> String {
    match namespace {
        Some(ns) => format!("/registry/{}/{}/{}", resource_type, ns, name),
        None => format!("/registry/{}/{}", resource_type, name),
    }
}

/// Helper function to build prefix for listing
pub fn build_prefix(resource_type: &str, namespace: Option<&str>) -> String {
    match namespace {
        Some(ns) => format!("/registry/{}/{}/", resource_type, ns),
        None => format!("/registry/{}/", resource_type),
    }
}

#[cfg(test)]
mod noop_candidate_tests {
    use super::*;

    /// A `k8s\0` protobuf value (the default `--storage-media-type`) must
    /// decode for the no-op comparison; parsing the raw bytes as JSON made
    /// every update of a protobuf-stored object fail on the SQLite/Redis
    /// backends (ServiceCIDR status never set, `/healthz` stayed 500).
    #[test]
    fn decodes_protobuf_stored_value() {
        let json = r#"{"apiVersion":"networking.k8s.io/v1","kind":"ServiceCIDR","metadata":{"name":"kubernetes"},"spec":{"cidrs":["10.96.0.0/12"]}}"#;
        let stored = codec::encode_for_storage(codec::StorageMediaType::Protobuf, json.as_bytes());
        assert!(stored.starts_with(b"k8s\0"));
        let v = noop_candidate(&stored, 7).unwrap();
        assert_eq!(v["spec"]["cidrs"][0], "10.96.0.0/12");
        assert_eq!(v["metadata"]["resourceVersion"], "7");
    }
}

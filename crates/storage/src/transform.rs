//! Storage value transformation at the backend boundary (encryption at rest).
//!
//! Ports the wiring of `staging/src/k8s.io/apiserver/pkg/storage/value`
//! (`ResourceTransformers`) into the store: upstream's etcd3 store calls
//! `transformer.TransformToStorage` before every write and
//! `TransformFromStorage` after every read, with the object's storage key as
//! the authenticated data (`etcd3/store.go` `authenticatedDataString(key)`;
//! `Create` :248, `getState` :1003, `decoder.go`, `watcher.go` `prepareObjs`).
//!
//! The transformer sits between the serialised object and the bytes handed to
//! the rhino backend (SQLite/Redis), so [`TransformingBackend`] wraps a rhino
//! `Backend`: it transforms the value of `create`/`update` and un-transforms
//! every value returned by `get`/`list`/`delete`/`delete_prefix`/`watch` and
//! the TTL-expiry feed. With no transformers configured the wrapper is a pure
//! pass-through.
//!
//! Selection of the transformer per resource follows
//! `encryptionconfig.transformerFromOverrides` (config.go:1033): the exact
//! `GroupResource`, then `*.<group>`, then `*.*`, then the identity
//! "encrypt check" transformer, which stores unchanged but refuses to read
//! data carrying the `k8s:enc:` prefix.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use kubernetes_rs_common::storage_value::{
    identity::new_encrypt_check_transformer, Context, Transformer,
};

/// `schema.GroupResource` as `(group, resource)`; either part may be `*`.
pub type GroupResource = (String, String);

/// `storagevalue.ResourceTransformers`: the transformer for a stored resource.
pub trait ResourceTransformers: Send + Sync {
    fn transformer_for_resource(&self, group: &str, resource: &str) -> Arc<dyn Transformer>;
}

/// `encryptionconfig.StaticTransformers`.
pub struct StaticTransformers {
    overrides: HashMap<GroupResource, Arc<dyn Transformer>>,
    identity: Arc<dyn Transformer>,
}

impl StaticTransformers {
    pub fn new(overrides: HashMap<GroupResource, Arc<dyn Transformer>>) -> Self {
        Self {
            overrides,
            identity: Arc::from(new_encrypt_check_transformer()),
        }
    }
}

impl ResourceTransformers for StaticTransformers {
    /// `transformerFromOverrides` (config.go:1033-1056).
    fn transformer_for_resource(&self, group: &str, resource: &str) -> Arc<dyn Transformer> {
        let get = |g: &str, r: &str| self.overrides.get(&(g.to_string(), r.to_string()));
        get(group, resource)
            .or_else(|| get(group, "*"))
            .or_else(|| get("*", "*"))
            .cloned()
            .unwrap_or_else(|| self.identity.clone())
    }
}

/// Group of each built-in resource, keyed by its storage-key segment
/// (`/registry/<resource>/...`). Upstream keys the transformer by the
/// registry's `GroupResource` (`storage_factory.go` `Configs`); our keys carry
/// only the resource, so the group is looked up here. Custom resources are
/// stored under `/registry/<group_with_underscores>_<plural>/...` and are not
/// in the table: they resolve to an unknown group, so only a `*.*` rule
/// applies to them.
const BUILTIN_GROUPS: &[(&str, &[&str])] = &[
    (
        "",
        &[
            "pods",
            "services",
            "endpoints",
            "nodes",
            "namespaces",
            "secrets",
            "configmaps",
            "serviceaccounts",
            "persistentvolumes",
            "persistentvolumeclaims",
            "events",
            "limitranges",
            "resourcequotas",
            "replicationcontrollers",
            "podtemplates",
        ],
    ),
    (
        "apps",
        &[
            "deployments",
            "replicasets",
            "statefulsets",
            "daemonsets",
            "controllerrevisions",
        ],
    ),
    ("batch", &["jobs", "cronjobs"]),
    (
        "networking.k8s.io",
        &[
            "ingresses",
            "ingressclasses",
            "networkpolicies",
            "ipaddresses",
            "servicecidrs",
        ],
    ),
    (
        "rbac.authorization.k8s.io",
        &[
            "roles",
            "rolebindings",
            "clusterroles",
            "clusterrolebindings",
        ],
    ),
    (
        "storage.k8s.io",
        &[
            "storageclasses",
            "volumeattachments",
            "csidrivers",
            "csinodes",
            "csistoragecapacities",
            "volumeattributesclasses",
        ],
    ),
    ("coordination.k8s.io", &["leases", "leasecandidates"]),
    ("policy", &["poddisruptionbudgets"]),
    ("autoscaling", &["horizontalpodautoscalers"]),
    (
        "certificates.k8s.io",
        &[
            "certificatesigningrequests",
            "clustertrustbundles",
            "podcertificaterequests",
        ],
    ),
    ("scheduling.k8s.io", &["priorityclasses"]),
    ("node.k8s.io", &["runtimeclasses"]),
    ("discovery.k8s.io", &["endpointslices"]),
    (
        "admissionregistration.k8s.io",
        &[
            "validatingwebhookconfigurations",
            "mutatingwebhookconfigurations",
            "validatingadmissionpolicies",
            "validatingadmissionpolicybindings",
            "mutatingadmissionpolicies",
            "mutatingadmissionpolicybindings",
        ],
    ),
    ("apiextensions.k8s.io", &["customresourcedefinitions"]),
    ("apiregistration.k8s.io", &["apiservices"]),
    (
        "flowcontrol.apiserver.k8s.io",
        &["flowschemas", "prioritylevelconfigurations"],
    ),
    (
        "resource.k8s.io",
        &[
            "resourceclaims",
            "resourceclaimtemplates",
            "resourceslices",
            "deviceclasses",
            "devicetaintrules",
        ],
    ),
    ("internal.apiserver.k8s.io", &["storageversions"]),
    // staging/src/k8s.io/api/storagemigration/v1beta1/register.go `GroupName`
    ("storagemigration.k8s.io", &["storageversionmigrations"]),
];

/// The group of a built-in storage-key resource segment; `None` for anything
/// not in [`BUILTIN_GROUPS`] (custom resources, internal registries).
pub fn builtin_group_of(resource: &str) -> Option<&'static str> {
    BUILTIN_GROUPS
        .iter()
        .find(|(_, resources)| resources.contains(&resource))
        .map(|(group, _)| *group)
}

/// `(group, resource)` of a storage key `/registry/<resource>/...`.
///
/// A built-in resource comes from [`BUILTIN_GROUPS`]. A custom resource is
/// stored under `<group with '.' -> '_'>_<plural>` (the api-server's
/// `custom_resource.rs` `resource_type`); the reverse is unambiguous because a
/// plural and a DNS-label group never contain `_`, so the segment splits at its
/// last `_`. That gives the actual `schema.GroupResource` that upstream's
/// `transformerFromOverrides` selects on (`widgets.example.com`,
/// `*.example.com`, `*.*`). Anything else (internal registries) gets the group
/// `"?"`, which no named rule matches.
pub(crate) fn group_resource_of_key(key: &str) -> Option<(String, String)> {
    let rest = key.strip_prefix("/registry/")?;
    let resource = rest.split('/').next().filter(|r| !r.is_empty())?;
    if let Some(group) = builtin_group_of(resource) {
        return Some((group.to_string(), resource.to_string()));
    }
    if let Some((group, plural)) = resource.rsplit_once('_') {
        if !group.is_empty() && !plural.is_empty() {
            return Some((group.replace('_', "."), plural.to_string()));
        }
    }
    Some(("?".to_string(), resource.to_string()))
}

/// The `value.Context` of one object: its authenticated data.
struct AuthenticatedData<'a>(&'a str);

impl Context for AuthenticatedData<'_> {
    fn authenticated_data(&self) -> &[u8] {
        self.0.as_bytes()
    }
}

/// Shared, swappable handle to the active [`ResourceTransformers`]; the
/// encryption-config reload controller replaces the inner value
/// (`encryptionconfig.DynamicTransformers.transformTracker`).
#[derive(Clone, Default)]
pub struct TransformerHandle(Arc<RwLock<Option<Arc<dyn ResourceTransformers>>>>);

impl TransformerHandle {
    pub fn new(transformers: Arc<dyn ResourceTransformers>) -> Self {
        Self(Arc::new(RwLock::new(Some(transformers))))
    }

    pub fn set(&self, transformers: Arc<dyn ResourceTransformers>) {
        *self.0.write().unwrap_or_else(|e| e.into_inner()) = Some(transformers);
    }

    fn get(&self) -> Option<Arc<dyn ResourceTransformers>> {
        self.0.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// `TransformToStorage` for `key`'s resource, authenticated by the key.
    pub fn to_storage(&self, key: &str, data: &[u8]) -> Result<Vec<u8>, String> {
        self.to_storage_for(key, key, data)
    }

    /// `TransformToStorage` where the resource is chosen by `resource_key`
    /// (a `/registry/<resource>/...` key) and the authenticated data is the
    /// physical `aad_key`. Upstream keeps the two apart: the `etcd3` store
    /// holds its `groupResource` and transformer independently of the key
    /// (`store.go` `New`), and `authenticatedDataString(preparedKey)` is the
    /// full key including `--etcd-prefix`. Deriving the resource from the
    /// physical key would skip encryption under a custom prefix.
    pub fn to_storage_for(
        &self,
        resource_key: &str,
        aad_key: &str,
        data: &[u8],
    ) -> Result<Vec<u8>, String> {
        let (Some(set), Some((group, resource))) =
            (self.get(), group_resource_of_key(resource_key))
        else {
            return Ok(data.to_vec());
        };
        set.transformer_for_resource(&group, &resource)
            .transform_to_storage(data, &AuthenticatedData(aad_key))
            .map_err(|e| e.to_string())
    }

    /// `TransformFromStorage` for `key`'s resource; the flag is `stale`.
    pub fn from_storage(&self, key: &str, data: &[u8]) -> Result<(Vec<u8>, bool), String> {
        self.from_storage_for(key, key, data)
    }

    /// [`Self::to_storage_for`]'s read side.
    pub fn from_storage_for(
        &self,
        resource_key: &str,
        aad_key: &str,
        data: &[u8],
    ) -> Result<(Vec<u8>, bool), String> {
        let (Some(set), Some((group, resource))) =
            (self.get(), group_resource_of_key(resource_key))
        else {
            return Ok((data.to_vec(), false));
        };
        set.transformer_for_resource(&group, &resource)
            .transform_from_storage(data, &AuthenticatedData(aad_key))
            .map_err(|e| e.to_string())
    }
}

#[cfg(any(feature = "sqlite", feature = "redis"))]
pub use backend::TransformingBackend;

#[cfg(any(feature = "sqlite", feature = "redis"))]
mod backend {
    use super::TransformerHandle;
    use async_trait::async_trait;
    use rhino::backend::{Backend, BackendError, Event, KeyValue, Result, WatchResult};
    use tracing::error;

    /// A rhino [`Backend`] that transforms stored values (see the module docs).
    pub struct TransformingBackend<B> {
        inner: B,
        handle: TransformerHandle,
    }

    impl<B: Backend> TransformingBackend<B> {
        pub fn new(inner: B, handle: TransformerHandle) -> Self {
            Self { inner, handle }
        }

        fn decode(handle: &TransformerHandle, kv: &mut KeyValue) -> Result<()> {
            if kv.value.is_empty() {
                return Ok(());
            }
            let (out, _stale) = handle
                .from_storage(&kv.key, &kv.value)
                .map_err(|e| BackendError::Internal(format!("failed to decode {}: {e}", kv.key)))?;
            kv.value = out;
            Ok(())
        }

        /// The decoded value stored at `key` together with whether it is `stale`
        /// per `TransformFromStorage` (written by a non-primary provider/key),
        /// both from ONE read of the same revision, as upstream `getState`
        /// returns `objState{data, stale}`. Upstream `GuaranteedUpdate`
        /// (`etcd3/store.go`) rewrites a stale object even when the update is
        /// otherwise a no-op, which is how `kubectl get secrets -A -o json |
        /// kubectl replace -f -` re-encrypts after a key rotation. A failed read
        /// or transform is an error, never "not stale"; `None` = no such key.
        /// The third element is the `mod_revision` the value was read at.
        pub async fn get_with_stale(&self, key: &str) -> Result<Option<(Vec<u8>, bool, i64)>> {
            // Same bounded SQLite busy-retry as every other rhino read.
            let read = crate::busy::retry_busy(crate::busy::RetryPolicy::default(), || {
                self.inner.get(key, "", 0, 0, false)
            })
            .await?;
            // `getState` (etcd3/store.go:1003-1046) transforms and decodes every
            // non-nil kv, an empty value included, and aborts on failure. Rhino's
            // `get` never returns deleted rows (`include_deleted = false`), so an
            // empty value here is a live, undecodable object, not a tombstone; only
            // an absent key (`None`) means "no such key".
            match read {
                (_, Some(kv)) => {
                    let (out, stale) =
                        self.handle.from_storage(&kv.key, &kv.value).map_err(|e| {
                            BackendError::Internal(format!("failed to decode {}: {e}", kv.key))
                        })?;
                    Ok(Some((out, stale, kv.mod_revision)))
                }
                (_, None) => Ok(None),
            }
        }

        fn decode_opt(handle: &TransformerHandle, kv: &mut Option<KeyValue>) -> Result<()> {
            kv.as_mut().map_or(Ok(()), |kv| Self::decode(handle, kv))
        }

        fn decode_event(handle: &TransformerHandle, ev: &mut Event) -> Result<()> {
            Self::decode(handle, &mut ev.kv)?;
            Self::decode_opt(handle, &mut ev.prev_kv)
        }

        fn encode(&self, key: &str, value: &[u8]) -> Result<Vec<u8>> {
            self.handle
                .to_storage(key, value)
                .map_err(|e| BackendError::Internal(format!("failed to encode {key}: {e}")))
        }
    }

    #[async_trait]
    impl<B: Backend> Backend for TransformingBackend<B> {
        async fn start(&self) -> Result<()> {
            self.inner.start().await
        }

        async fn get(
            &self,
            key: &str,
            range_end: &str,
            limit: i64,
            revision: i64,
            keys_only: bool,
        ) -> Result<(i64, Option<KeyValue>)> {
            let (rev, mut kv) = self
                .inner
                .get(key, range_end, limit, revision, keys_only)
                .await?;
            if !keys_only {
                Self::decode_opt(&self.handle, &mut kv)?;
            }
            Ok((rev, kv))
        }

        async fn create(&self, key: &str, value: &[u8], lease: i64) -> Result<i64> {
            self.inner
                .create(key, &self.encode(key, value)?, lease)
                .await
        }

        async fn delete(&self, key: &str, revision: i64) -> Result<(i64, Option<KeyValue>, bool)> {
            if crate::corrupt_obj::store_read_error_ignored() {
                let (rev, mut prev, ok) = self.inner.delete(key, revision).await?;
                // An unsafe delete removes values no transformer can read:
                // hand those on empty rather than fail a delete that happened.
                if Self::decode_opt(&self.handle, &mut prev).is_err() {
                    if let Some(kv) = prev.as_mut() {
                        kv.value.clear();
                    }
                }
                return Ok((rev, prev, ok));
            }
            // `conditionalDelete` (etcd3/store.go:361-453): `getState`
            // transforms the value before `OptimisticDelete` removes exactly
            // the revision read, so an unreadable value is never removed. It
            // retries for as long as writers move the key; the request context
            // bounds it (`cancellable`).
            loop {
                let (rev, mut current) = self.inner.get(key, "", 0, 0, false).await?;
                let Some(read) = current.as_ref().map(|kv| kv.mod_revision) else {
                    return Ok((rev, None, false));
                };
                Self::decode_opt(&self.handle, &mut current)?;
                if revision != 0 && revision != read {
                    return Ok((rev, current, false));
                }
                let (rev, mut prev, ok) = self.inner.delete(key, read).await?;
                if ok {
                    Self::decode_opt(&self.handle, &mut prev)?;
                    return Ok((rev, prev, ok));
                }
                // A writer moved the key: read the new value and go again.
            }
        }

        async fn delete_prefix(&self, prefix: &str) -> Result<(i64, i64, Vec<KeyValue>)> {
            let (rev, n, mut prevs) = self.inner.delete_prefix(prefix).await?;
            for kv in &mut prevs {
                Self::decode(&self.handle, kv)?;
            }
            Ok((rev, n, prevs))
        }

        async fn list(
            &self,
            prefix: &str,
            start_key: &str,
            limit: i64,
            revision: i64,
            keys_only: bool,
        ) -> Result<(i64, Vec<KeyValue>)> {
            let (rev, mut kvs) = self
                .inner
                .list(prefix, start_key, limit, revision, keys_only)
                .await?;
            if !keys_only {
                for kv in &mut kvs {
                    Self::decode(&self.handle, kv)?;
                }
            }
            Ok((rev, kvs))
        }

        async fn count(&self, prefix: &str, start_key: &str, revision: i64) -> Result<(i64, i64)> {
            self.inner.count(prefix, start_key, revision).await
        }

        async fn update(
            &self,
            key: &str,
            value: &[u8],
            revision: i64,
            lease: i64,
        ) -> Result<(i64, Option<KeyValue>, bool)> {
            let (rev, mut prev, ok) = self
                .inner
                .update(key, &self.encode(key, value)?, revision, lease)
                .await?;
            Self::decode_opt(&self.handle, &mut prev)?;
            Ok((rev, prev, ok))
        }

        async fn watch(&self, key: &str, revision: i64) -> Result<WatchResult> {
            let mut res = self.inner.watch(key, revision).await?;
            let (tx, rx) = tokio::sync::mpsc::channel(16);
            let handle = self.handle.clone();
            let mut upstream = std::mem::replace(&mut res.events, rx);
            tokio::spawn(async move {
                while let Some(mut batch) = upstream.recv().await {
                    // etcd3/watcher.go `transform`: an event that cannot be
                    // decoded ends the watch (`sendError` then return) so the
                    // client re-establishes it; dropping just that event would
                    // present an incomplete stream as healthy. Events decoded
                    // before the bad one are still delivered.
                    let mut failed = false;
                    let mut good = Vec::with_capacity(batch.len());
                    for mut ev in batch.drain(..) {
                        match Self::decode_event(&handle, &mut ev) {
                            Ok(()) => good.push(ev),
                            Err(e) => {
                                error!("ending watch: event failed to decode: {e}");
                                failed = true;
                                break;
                            }
                        }
                    }
                    if !good.is_empty() && tx.send(good).await.is_err() {
                        return;
                    }
                    if failed {
                        return;
                    }
                }
            });
            Ok(res)
        }

        async fn db_size(&self) -> Result<i64> {
            self.inner.db_size().await
        }

        async fn start_background(&self) {
            self.inner.start_background().await
        }

        fn subscribe_expired(&self) -> Option<tokio::sync::broadcast::Receiver<Event>> {
            let mut upstream = self.inner.subscribe_expired()?;
            let (tx, rx) = tokio::sync::broadcast::channel(256);
            let handle = self.handle.clone();
            tokio::spawn(async move {
                loop {
                    match upstream.recv().await {
                        Ok(mut ev) => match Self::decode_event(&handle, &mut ev) {
                            Ok(()) => {
                                let _ = tx.send(ev);
                            }
                            Err(e) => error!("dropping expired event that failed to decode: {e}"),
                        },
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
                    }
                }
            });
            Some(rx)
        }

        async fn current_revision(&self) -> Result<i64> {
            self.inner.current_revision().await
        }

        async fn compact_revision(&self) -> Result<i64> {
            self.inner.compact_revision().await
        }

        async fn wait_for_sync_to(&self, revision: i64) {
            self.inner.wait_for_sync_to(revision).await
        }

        async fn compact(&self, revision: i64) -> Result<i64> {
            self.inner.compact(revision).await
        }
    }
}

#[cfg(test)]
mod resource_context_tests {
    use super::*;

    /// A rule naming `storageversionmigrations.storagemigration.k8s.io` (or
    /// `*.storagemigration.k8s.io`) selects the resource's stored objects.
    #[test]
    fn storage_version_migrations_have_their_group() {
        assert_eq!(
            group_resource_of_key("/registry/storageversionmigrations/m"),
            Some((
                "storagemigration.k8s.io".to_string(),
                "storageversionmigrations".to_string()
            ))
        );
    }
}

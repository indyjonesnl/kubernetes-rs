//! Rhino-backed storage using rhino's `Backend` trait directly.
//!
//! This module implements the kubernetes-rs [`Storage`] trait on top of rhino
//! backends (SQLite, Redis, etc.), bypassing the gRPC layer entirely.
//! The result is an embedded, zero-dependency storage backend suitable for
//! single-node / all-in-one deployments — no external etcd or rhino server
//! process needed.

use crate::busy::{map_backend_error, retry_busy, RetryPolicy};
use crate::concurrency;
use crate::corrupt_obj::{get_error, Corruption};
use crate::{Storage, WatchEvent, WatchStream};
use async_trait::async_trait;
use kubernetes_rs_common::{authz::AuthzStorage, Error, Result};
use rhino::backend::{Backend, BackendError};
#[cfg(feature = "redis")]
use rhino::{RedisBackend, RedisConfig};
#[cfg(feature = "sqlite")]
use rhino::{SqliteBackend, SqliteConfig};
use serde::{de::DeserializeOwned, Serialize};
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, error, info};

/// Storage implementation backed by a rhino backend.
///
/// Embeds a rhino backend in-process and translates kubernetes-rs'
/// [`Storage`] trait calls directly into rhino backend operations.
/// No gRPC, no network — pure in-process Rust calls.
pub struct RhinoStorage<B: Backend> {
    pub backend: Arc<B>,
    /// Optional in-process event bus. `Some` only in the all-in-one binary,
    /// where this process is the sole writer (#1039). `None` everywhere else.
    pub bus: Option<crate::EventBus>,
    /// Per-key object sizes behind `Storage::stats` (stats.go
    /// `resourceSizeEstimator`), fed by the reads and creates that already
    /// hold the encoded value.
    pub sizes: Arc<crate::size_estimator::SizeEstimator>,
}

#[cfg(feature = "sqlite")]
impl RhinoStorage<SqliteBackend> {
    /// Create a new RhinoStorage with the given SQLite database path.
    ///
    /// This initialises the SQLite database (creating it if necessary),
    /// sets up the schema, and starts background compaction/poll loops.
    pub async fn new(db_path: &str) -> Result<Self> {
        let config = SqliteConfig {
            dsn: db_path.to_string(),
            compact_interval: Duration::from_secs(300),
            ..Default::default()
        };
        Self::with_config(config).await
    }

    /// Like [`Self::new`] but with an explicit rhino [`SqliteConfig`], e.g. a
    /// short `busy_timeout` to exercise lock contention (#3877).
    pub async fn with_config(config: SqliteConfig) -> Result<Self> {
        let db_path = config.dsn.clone();
        let backend = SqliteBackend::new(config)
            .await
            .map_err(|e| Error::Storage(format!("Failed to create SQLite backend: {}", e)))?;

        backend
            .start()
            .await
            .map_err(|e| Error::Storage(format!("Failed to start SQLite backend: {}", e)))?;

        info!("RhinoStorage (SQLite) initialized at {}", db_path);

        Ok(Self {
            backend: Arc::new(backend),
            bus: None,
            sizes: Default::default(),
        })
    }
}

#[cfg(feature = "sqlite")]
impl RhinoStorage<crate::transform::TransformingBackend<SqliteBackend>> {
    /// [`RhinoStorage::<SqliteBackend>::new`] with the value-transformer layer
    /// (a pass-through until [`TransformerHandle::set`] installs transformers).
    pub async fn new(db_path: &str) -> Result<Self> {
        Self::with_transformers(db_path, crate::transform::TransformerHandle::default()).await
    }

    /// SQLite storage whose values pass through `handle`'s transformers
    /// (encryption at rest).
    pub async fn with_transformers(
        db_path: &str,
        handle: crate::transform::TransformerHandle,
    ) -> Result<Self> {
        let config = SqliteConfig {
            dsn: db_path.to_string(),
            compact_interval: Duration::from_secs(300),
            ..Default::default()
        };
        let backend = SqliteBackend::new(config)
            .await
            .map_err(|e| Error::Storage(format!("Failed to create SQLite backend: {}", e)))?;
        let backend = crate::transform::TransformingBackend::new(backend, handle);
        backend
            .start()
            .await
            .map_err(|e| Error::Storage(format!("Failed to start SQLite backend: {}", e)))?;
        info!("RhinoStorage (SQLite) initialized at {}", db_path);
        Ok(Self {
            backend: Arc::new(backend),
            bus: None,
            sizes: Default::default(),
        })
    }
}

#[cfg(feature = "redis")]
impl RhinoStorage<RedisBackend> {
    /// Create a new RhinoStorage backed by Redis.
    pub async fn new_redis(redis_url: &str) -> Result<Self> {
        let config = RedisConfig {
            dsn: redis_url.to_string(),
            compact_interval: Duration::from_secs(300),
            ..Default::default()
        };

        let backend = RedisBackend::new(config)
            .await
            .map_err(|e| Error::Storage(format!("Failed to create Redis backend: {}", e)))?;

        backend
            .start()
            .await
            .map_err(|e| Error::Storage(format!("Failed to start Redis backend: {}", e)))?;

        info!("RhinoStorage (Redis) initialized at {}", redis_url);

        Ok(Self {
            backend: Arc::new(backend),
            bus: None,
            sizes: Default::default(),
        })
    }
}

#[cfg(feature = "redis")]
impl RhinoStorage<crate::transform::TransformingBackend<RedisBackend>> {
    /// Redis storage with the value-transformer layer (see the SQLite twin).
    pub async fn new_redis(redis_url: &str) -> Result<Self> {
        Self::new_redis_with_transformers(redis_url, crate::transform::TransformerHandle::default())
            .await
    }

    pub async fn new_redis_with_transformers(
        redis_url: &str,
        handle: crate::transform::TransformerHandle,
    ) -> Result<Self> {
        let config = RedisConfig {
            dsn: redis_url.to_string(),
            compact_interval: Duration::from_secs(300),
            ..Default::default()
        };
        let backend = RedisBackend::new(config)
            .await
            .map_err(|e| Error::Storage(format!("Failed to create Redis backend: {}", e)))?;
        let backend = crate::transform::TransformingBackend::new(backend, handle);
        backend
            .start()
            .await
            .map_err(|e| Error::Storage(format!("Failed to start Redis backend: {}", e)))?;
        info!("RhinoStorage (Redis) initialized at {}", redis_url);
        Ok(Self {
            backend: Arc::new(backend),
            bus: None,
            sizes: Default::default(),
        })
    }
}

/// A TTL in seconds as kine's `lease` column; `0` is no lease.
fn lease_seconds(ttl: u64) -> Result<i64> {
    i64::try_from(ttl).map_err(|_| Error::Storage(format!("TTL {ttl}s overflows a kine lease")))
}

impl<B: Backend> RhinoStorage<B> {
    /// Serialize a value to JSON.
    fn serialize<T: Serialize>(value: &T) -> Result<String> {
        serde_json::to_string(value).map_err(Error::Serialization)
    }

    /// Inject resourceVersion into JSON metadata from a rhino mod_revision.
    fn inject_resource_version(json: &str, mod_revision: i64) -> String {
        let rv_str = concurrency::mod_revision_to_resource_version(mod_revision);
        if let Ok(mut v) = serde_json::from_str::<serde_json::Value>(json) {
            if let Some(metadata) = v.get_mut("metadata") {
                metadata["resourceVersion"] = serde_json::Value::String(rv_str);
            }
            serde_json::to_string(&v).unwrap_or_else(|_| json.to_string())
        } else {
            json.to_string()
        }
    }

    /// Attach an in-process event bus. After this, writes publish and `watch()`
    /// serves from the bus. Call only in single-writer (all-in-one) processes.
    ///
    /// With a bus, `watch()` never reaches the backend, so rhino's lazy
    /// "start on first watch" TTL loop would never run and its reaped keys
    /// would never be seen (#3027). Start the background tasks now and forward
    /// each TTL-reaped key to the bus as `Deleted`, as etcd does: lease expiry
    /// is an ordinary DELETE watch event (etcd3/watcher.go `parseEvent`; kine's
    /// `ttl` writes real delete rows that its watch emits). Needs a tokio
    /// runtime; without one the bus is attached but expiry is not forwarded.
    pub fn set_event_bus(&mut self, bus: crate::EventBus) {
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            // Subscribe before starting so no reaped key can be missed.
            let expired = self.backend.subscribe_expired();
            let backend = self.backend.clone();
            let sizes = self.sizes.clone();
            let forward_bus = bus.clone();
            rt.spawn(async move {
                backend.start_background().await;
                let Some(mut rx) = expired else { return };
                loop {
                    match rx.recv().await {
                        Ok(event) => {
                            let rev = event.kv.mod_revision;
                            sizes.delete_key(&event.kv.key, rev);
                            let prev = event.prev_kv.as_ref().unwrap_or(&event.kv);
                            // An undecodable value must not become a fabricated
                            // empty DELETE. Upstream's watcher.go `prepareObjs`
                            // fails the watch on a decode error, so tell the
                            // subscribers to this key to relist.
                            match crate::codec::decode_value(&prev.value) {
                                Ok(raw) => {
                                    let prev_value = Self::inject_resource_version(&raw, rev);
                                    forward_bus
                                        .publish(WatchEvent::Deleted(event.kv.key, prev_value));
                                }
                                Err(e) => {
                                    error!(
                                        "TTL expiry of {}: cannot decode the expired value: {e}",
                                        event.kv.key
                                    );
                                    forward_bus.publish_failure(
                                        &event.kv.key,
                                        format!(
                                            "TTL expiry of {}: cannot produce the Deleted event: {e}",
                                            event.kv.key
                                        ),
                                    );
                                }
                            }
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                            error!("TTL expiry forwarder lagged, {n} Deleted events dropped");
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
                    }
                }
            });
        }
        self.bus = Some(bus);
    }

    /// Delete `key` iff its `mod_revision == expected_rev` (0 = any). The
    /// inner `Ok` is the revision of the delete; `Err(current kv)` means the
    /// guard lost to a writer.
    async fn delete_at(
        &self,
        key: &str,
        expected_rev: i64,
    ) -> Result<std::result::Result<i64, rhino::backend::KeyValue>> {
        let (del_rev, prev_kv, succeeded) = retry_busy(RetryPolicy::default(), || {
            self.backend.delete(key, expected_rev)
        })
        .await
        .map_err(|e| map_backend_error(key, "delete", "delete resource", &e))?;

        if !succeeded && expected_rev != 0 {
            if let Some(kv) = prev_kv.clone() {
                return Ok(Err(kv));
            }
        }

        // kine's `Delete` reports a key that never existed as
        // `(rev, nil, true)` and one already deleted as `(rev, nil, false)`
        // (`pkg/logstructured/logstructured.go`). Both are NotFound upstream:
        // `conditionalDelete` reads the key via `getState(..., ignoreNotFound:
        // false)`, which returns `storage.NewKeyNotFoundError(key, 0)` when the
        // kv is nil (`staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go`).
        // A successful delete always carries the prior kv, so a missing one
        // means there was nothing to delete (#2041).
        if !succeeded || prev_kv.is_none() {
            return Err(Error::NotFound(key.to_string()));
        }

        debug!("Deleted resource at key: {}", key);
        self.sizes.delete_key(key, del_rev);
        // Guarded so the prev-value reconstruction (utf8 + RV inject) is skipped
        // entirely when no bus is attached — keep the guard, don't simplify to a
        // bare `self.publish(...)` which would do that work unconditionally.
        if self.bus.is_some() {
            match prev_kv
                .as_ref()
                .map(|kv| crate::codec::decode_value(&kv.value))
            {
                Some(Ok(raw)) => {
                    // Stamp the DELETE's revision, not the object's last
                    // write (etcd3/watcher.go parseEvent stamps `e.rev`), so
                    // a watch snapshot can dedupe DELETED by rv (#2223).
                    let prev_value = Self::inject_resource_version(&raw, del_rev);
                    self.publish(WatchEvent::Deleted(key.to_string(), prev_value));
                }
                // No fabricated empty DELETE for a value the codec cannot
                // decode. The delete itself committed, so it still succeeds;
                // the watchers are told to relist (see the TTL forwarder in
                // `set_event_bus`).
                Some(Err(e)) => {
                    error!("delete of {key}: cannot decode the deleted value: {e}");
                    if let Some(bus) = &self.bus {
                        bus.publish_failure(
                            key,
                            format!("delete of {key}: cannot produce the Deleted event: {e}"),
                        );
                    }
                }
                None => self.publish(WatchEvent::Deleted(key.to_string(), String::new())),
            }
        }
        Ok(Ok(del_rev))
    }

    /// Publish a watch event to the bus when one is attached; no-op otherwise.
    fn publish(&self, event: WatchEvent) {
        if let Some(bus) = &self.bus {
            bus.publish(event);
        }
    }

    /// The native backend watch (current revision onward), bypassing the bus.
    /// Used by `StorageBackend::watch_backend` to keep external HTTP clients on
    /// the globally-RV-ordered feed.
    pub async fn watch_native(&self, prefix: &str) -> Result<WatchStream> {
        let current_rev = retry_busy(RetryPolicy::default(), || self.backend.current_revision())
            .await
            .map_err(|e| map_backend_error(prefix, "watch", "get current revision", &e))?;
        self.watch_from_revision(prefix, current_rev + 1).await
    }

    /// List `prefix` at `revision`; 0 means the current revision.
    async fn list_inner<T>(&self, prefix: &str, revision: i64) -> Result<Vec<T>>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        let (_rev, kvs) = retry_busy(RetryPolicy::default(), || {
            self.backend.list(prefix, "", 0, revision, false)
        })
        .await
        .map_err(|e| map_backend_error(prefix, "list", "list resources", &e))?;

        let mut results = Vec::with_capacity(kvs.len());
        for kv in kvs {
            self.sizes
                .update_key(&kv.key, kv.value.len(), kv.mod_revision);
            let json = crate::codec::decode_value(&kv.value)?;
            // `DecodeListItem` (etcd3/decoder.go:78-84) times the item decode.
            let decoded = crate::latency::tracked_decode(|| {
                let json_with_rv = Self::inject_resource_version(&json, kv.mod_revision);
                serde_json::from_str::<T>(&json_with_rv)
            });
            match decoded {
                Ok(value) => results.push(value),
                Err(e) => {
                    error!("Failed to deserialize value at {}: {}", kv.key, e);
                    continue;
                }
            }
        }

        debug!("Listed {} resources with prefix: {}", results.len(), prefix);
        Ok(results)
    }
}

#[async_trait]
impl<B: Backend + Send + Sync + 'static> Storage for RhinoStorage<B> {
    async fn create<T>(&self, key: &str, value: &T) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        self.create_with_ttl(key, value, 0).await
    }

    /// kine takes a TTL as the key's `lease` column, in seconds, and its TTL
    /// loop deletes the key when that many seconds have passed.
    async fn create_with_ttl<T>(&self, key: &str, value: &T, ttl: u64) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        let lease = lease_seconds(ttl)?;
        // Stamp system-managed creation metadata (uid, creationTimestamp,
        // generation) centrally, mirroring k8s registry.Store.Create.
        let json = {
            let mut raw = Self::serialize(value)?;
            if let Ok(mut v) = serde_json::from_str::<serde_json::Value>(&raw) {
                crate::metadata::ensure_create_metadata(&mut v);
                raw = serde_json::to_string(&v).unwrap_or(raw);
            }
            raw
        };
        let stored = crate::codec::encode_value(&json);

        let mod_revision = retry_busy(RetryPolicy::default(), || {
            self.backend.create(key, &stored, lease)
        })
        .await
        .map_err(|e| match e {
            rhino::backend::BackendError::KeyExists => Error::AlreadyExists(key.to_string()),
            other => map_backend_error(key, "create", "create resource", &other),
        })?;

        debug!("Created resource at key: {}", key);
        self.sizes.update_key(key, json.len(), mod_revision);

        let json_with_rv = Self::inject_resource_version(&json, mod_revision);
        self.publish(WatchEvent::Added(key.to_string(), json_with_rv.clone()));
        serde_json::from_str(&json_with_rv).map_err(Error::Serialization)
    }

    async fn get<T>(&self, key: &str) -> Result<T>
    where
        T: DeserializeOwned + Send + Sync,
    {
        let (_rev, kv) = retry_busy(RetryPolicy::default(), || {
            self.backend.get(key, "", 1, 0, false)
        })
        .await
        .map_err(|e| {
            let untransformable = matches!(&e, BackendError::Internal(m)
                if m.starts_with("failed to decode "));
            let err = map_backend_error(key, "get", "get resource", &e);
            if untransformable {
                get_error(key, Corruption::Untransformable, err)
            } else {
                err
            }
        })?;

        match kv {
            Some(kv) => {
                self.sizes.update_key(key, kv.value.len(), kv.mod_revision);
                let corrupt = |e| get_error(key, Corruption::Undecodable(kv.mod_revision), e);
                let json = crate::codec::decode_value(&kv.value).map_err(corrupt)?;
                let json_with_rv = Self::inject_resource_version(&json, kv.mod_revision);
                serde_json::from_str(&json_with_rv).map_err(|e| corrupt(Error::Serialization(e)))
            }
            None => Err(Error::NotFound(key.to_string())),
        }
    }

    async fn update<T>(&self, key: &str, value: &T) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        self.update_with_ttl(key, value, 0).await
    }

    async fn update_with_ttl<T>(&self, key: &str, value: &T, ttl: u64) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        let lease = lease_seconds(ttl)?;
        let json = Self::serialize(value)?;
        let stored = crate::codec::encode_value(&json);

        // Extract resourceVersion from the incoming resource for optimistic concurrency
        let incoming_resource: serde_json::Value =
            serde_json::from_str(&json).map_err(Error::Serialization)?;
        let incoming_rv = concurrency::extract_resource_version(
            incoming_resource
                .get("metadata")
                .unwrap_or(&serde_json::json!({})),
        );

        if let Some(incoming_rv) = incoming_rv.as_deref() {
            let expected_mod_revision = concurrency::resource_version_to_mod_revision(incoming_rv)?;

            let (rev, prev_kv, succeeded) = retry_busy(RetryPolicy::default(), || {
                self.backend
                    .update(key, &stored, expected_mod_revision, lease)
            })
            .await
            .map_err(|e| map_backend_error(key, "update", "update resource", &e))?;

            if !succeeded {
                let current_rv = prev_kv
                    .as_ref()
                    .map(|kv| concurrency::mod_revision_to_resource_version(kv.mod_revision))
                    .unwrap_or_else(|| "unknown".to_string());

                if prev_kv.is_none() {
                    return Err(Error::NotFound(key.to_string()));
                }

                return Err(Error::Conflict(format!(
                    "resourceVersion mismatch: resource was modified (expected: {}, current: {})",
                    incoming_rv, current_rv
                )));
            }

            debug!("Updated resource at key: {}", key);
            self.sizes.update_key(key, json.len(), rev);
            let json_with_rv = Self::inject_resource_version(&json, rev);
            self.publish(WatchEvent::Modified(key.to_string(), json_with_rv.clone()));
            serde_json::from_str(&json_with_rv).map_err(Error::Serialization)
        } else {
            // No resourceVersion provided — check key exists, then update
            // Use the current revision from a get to perform the update
            let (_rev, existing_kv) = retry_busy(RetryPolicy::default(), || {
                self.backend.get(key, "", 1, 0, false)
            })
            .await
            .map_err(|e| map_backend_error(key, "update", "check resource", &e))?;

            let existing_kv = existing_kv.ok_or_else(|| Error::NotFound(key.to_string()))?;
            // `getState` (etcd3/store.go) decodes the object it is about to
            // replace; an undecodable one fails the update.
            crate::noop_candidate(&existing_kv.value, existing_kv.mod_revision)?;

            let (new_rev, _prev_kv, succeeded) = retry_busy(RetryPolicy::default(), || {
                self.backend
                    .update(key, &stored, existing_kv.mod_revision, lease)
            })
            .await
            .map_err(|e| map_backend_error(key, "update", "update resource", &e))?;

            if !succeeded {
                // Concurrent modification — retry once by re-reading
                let (_rev, latest_kv) = retry_busy(RetryPolicy::default(), || {
                    self.backend.get(key, "", 1, 0, false)
                })
                .await
                .map_err(|e| map_backend_error(key, "update", "re-read resource", &e))?;

                let latest_kv = latest_kv.ok_or_else(|| Error::NotFound(key.to_string()))?;
                // GuaranteedUpdate re-runs `getState` (transform + decode) on every
                // retry: the value may have changed since the first read.
                crate::noop_candidate(&latest_kv.value, latest_kv.mod_revision)?;

                let (new_rev, _prev_kv, succeeded) = retry_busy(RetryPolicy::default(), || {
                    self.backend
                        .update(key, &stored, latest_kv.mod_revision, lease)
                })
                .await
                .map_err(|e| map_backend_error(key, "update", "update resource", &e))?;

                if !succeeded {
                    return Err(Error::Conflict(
                        "resourceVersion mismatch after retry".to_string(),
                    ));
                }

                let json_with_rv = Self::inject_resource_version(&json, new_rev);
                self.publish(WatchEvent::Modified(key.to_string(), json_with_rv.clone()));
                return serde_json::from_str(&json_with_rv).map_err(Error::Serialization);
            }

            debug!("Updated resource at key: {}", key);
            self.sizes.update_key(key, json.len(), new_rev);
            let json_with_rv = Self::inject_resource_version(&json, new_rev);
            self.publish(WatchEvent::Modified(key.to_string(), json_with_rv.clone()));
            serde_json::from_str(&json_with_rv).map_err(Error::Serialization)
        }
    }

    async fn update_raw(&self, key: &str, value: &serde_json::Value) -> Result<()> {
        let json = serde_json::to_string(value).map_err(Error::Serialization)?;
        let stored = crate::codec::encode_value(&json);

        // Get current revision to perform update
        let (_rev, existing_kv) = self
            .backend
            .get(key, "", 1, 0, false)
            .await
            .map_err(|e| Error::Storage(format!("Failed to check resource: {}", e)))?;

        let existing_kv = existing_kv.ok_or_else(|| Error::NotFound(key.to_string()))?;

        let (new_rev, _prev_kv, succeeded) = retry_busy(RetryPolicy::default(), || {
            self.backend
                .update(key, &stored, existing_kv.mod_revision, 0)
        })
        .await
        .map_err(|e| map_backend_error(key, "update", "update resource", &e))?;

        if !succeeded {
            return Err(Error::Conflict(
                "resource was modified concurrently".to_string(),
            ));
        }

        debug!("Updated resource (raw) at key: {}", key);
        let json_with_rv = Self::inject_resource_version(&json, new_rev);
        self.publish(WatchEvent::Modified(key.to_string(), json_with_rv));
        Ok(())
    }

    async fn delete(&self, key: &str) -> Result<()> {
        // `conditionalDelete` (etcd3/store.go) reads and decodes the value it
        // removes, so one nothing can read stays, unless the delete ignores
        // store read errors (`DeleteOptions.IgnoreStoreReadError`).
        if !crate::corrupt_obj::store_read_error_ignored() {
            return self
                .delete_with_preconditions(key, &crate::Preconditions::default())
                .await;
        }
        match self.delete_at(key, 0).await? {
            Ok(_) => Ok(()),
            // Revision 0 is unconditional, so the backend never reports a
            // moved key; keep the arm total rather than unreachable.
            Err(_) => Err(Error::Conflict(
                "resource was modified concurrently".to_string(),
            )),
        }
    }

    /// `etcd3 store.conditionalDelete` (`etcd3/store.go:361-453`): read the
    /// object, `preconditions.Check` it, then delete under a
    /// `mod_revision == <revision read>` guard (`OptimisticDelete`). The kine
    /// `Delete(key, revision)` reports a guard miss as `(rev, Some(current),
    /// false)`; re-check the preconditions against that current object and
    /// retry, as upstream does with `txnResp.KV`.
    async fn delete_with_preconditions(
        &self,
        key: &str,
        preconditions: &crate::Preconditions,
    ) -> Result<()> {
        self.delete_returning_revision(key, preconditions)
            .await
            .map(drop)
    }

    async fn delete_returning_revision(
        &self,
        key: &str,
        preconditions: &crate::Preconditions,
    ) -> Result<Option<i64>> {
        let (_rev, kv) = retry_busy(RetryPolicy::default(), || {
            self.backend.get(key, "", 1, 0, false)
        })
        .await
        .map_err(|e| map_backend_error(key, "get", "get resource", &e))?;
        let mut current = kv.ok_or_else(|| Error::NotFound(key.to_string()))?;
        // `conditionalDelete` retries for as long as writers move the key.
        loop {
            let json = crate::codec::decode_value(&current.value)?;
            let obj: serde_json::Value =
                serde_json::from_str(&Self::inject_resource_version(&json, current.mod_revision))
                    .map_err(Error::Serialization)?;
            preconditions.check(key, &obj)?;
            match self.delete_at(key, current.mod_revision).await? {
                Ok(revision) => return Ok(Some(revision)),
                Err(moved) => current = moved,
            }
        }
    }

    async fn list<T>(&self, prefix: &str) -> Result<Vec<T>>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        self.list_inner(prefix, 0).await
    }

    /// `storage/etcd3/stats.go` `resourceSizeEstimator.Stats`: a keys-only
    /// read for the count, the average size from the per-key cache.
    async fn stats(&self, prefix: &str) -> Result<crate::ResourceStats> {
        let (_rev, kvs) = retry_busy(RetryPolicy::default(), || {
            self.backend.list(prefix, "", 0, 0, true)
        })
        .await
        .map_err(|e| map_backend_error(prefix, "stats", "list keys", &e))?;
        let keys: Vec<String> = kvs.into_iter().map(|kv| kv.key).collect();
        Ok(self.sizes.stats(prefix, &keys))
    }

    // Paged lists pin every continuation to the first page's revision
    // (upstream `GetList`, `withRev` in `etcd3/store.go`). Without this
    // override the trait default answered with a live `list`, so an object
    // created mid-walk leaked into a later page (#2042). The backend's `List`
    // already takes a revision, as kine's does, and returns `Compacted` below
    // the compaction floor; that error's text ("has been compacted") routes it
    // to the resumable 410 in `list_paginated`.
    async fn list_at_revision<T>(&self, prefix: &str, revision: i64) -> Result<Vec<T>>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        self.list_inner(prefix, revision).await
    }

    async fn watch(&self, prefix: &str) -> Result<WatchStream> {
        // With a bus attached (all-in-one), internal consumers get the in-process
        // fast path. Without one, fall back to the native backend watch.
        match &self.bus {
            Some(bus) => Ok(bus.subscribe(prefix)),
            None => self.watch_native(prefix).await,
        }
    }

    async fn watch_from_revision(&self, prefix: &str, revision: i64) -> Result<WatchStream> {
        let watch_result = self
            .backend
            .watch(prefix, revision)
            .await
            .map_err(|e| Error::Storage(format!("Failed to create watch: {}", e)))?;

        info!(
            "Started watching prefix: {} from revision {}",
            prefix, revision
        );

        let mut events_rx = watch_result.events;
        let sizes = self.sizes.clone();

        let watch_stream = async_stream::stream! {
            while let Some(events) = events_rx.recv().await {
                for event in events {
                    let key = event.kv.key.clone();
                    let mod_revision = event.kv.mod_revision;

                    // Feed the size estimator like upstream's watch loop
                    // (storage/etcd3/watcher.go:408-415: UpdateKey on PUT,
                    // DeleteKey on DELETE) so a resource nobody reads still
                    // reports an average size (#2991).
                    if event.delete {
                        sizes.delete_key(&key, mod_revision);
                    } else {
                        sizes.update_key(&key, event.kv.value.len(), mod_revision);
                    }

                    if event.delete {
                        // For deletes, use prev_kv value if available, otherwise use kv value
                        // A decode failure ends the watch with an error, as
                        // upstream's `sendError` does, instead of delivering an
                        // empty object (storage/etcd3/watcher.go).
                        let raw_prev = match event.prev_kv.as_ref() {
                            Some(pk) => match crate::codec::decode_value(&pk.value) {
                                Ok(v) => v,
                                Err(e) => {
                                    yield Err(e);
                                    return;
                                }
                            },
                            None => String::new(),
                        };
                        let prev_value = Self::inject_resource_version(&raw_prev, mod_revision);
                        yield Ok(WatchEvent::Deleted(key, prev_value));
                    } else {
                        let raw_value = match crate::codec::decode_value(&event.kv.value) {
                            Ok(v) => v,
                            Err(e) => {
                                yield Err(e);
                                return;
                            }
                        };
                        let value = Self::inject_resource_version(&raw_value, mod_revision);
                        if event.create {
                            yield Ok(WatchEvent::Added(key, value));
                        } else {
                            yield Ok(WatchEvent::Modified(key, value));
                        }
                    }
                }
            }
        };

        Ok(Box::pin(watch_stream))
    }

    async fn current_revision(&self) -> Result<i64> {
        retry_busy(RetryPolicy::default(), || self.backend.current_revision())
            .await
            .map_err(|e| map_backend_error("", "get", "get current revision", &e))
    }

    async fn is_revision_compacted(&self, revision: i64) -> Result<bool> {
        // Try to list at the given revision — if compacted, rhino returns Compacted error
        match crate::latency::tracked(self.backend.list("/registry/", "", 1, revision, true)).await
        {
            Ok(_) => Ok(false),
            Err(rhino::backend::BackendError::Compacted) => Ok(true),
            Err(_) => Ok(false),
        }
    }
}

// Implement AuthzStorage for RhinoStorage — same pattern as EtcdStorage
#[async_trait]
impl<B: Backend + Send + Sync + 'static> AuthzStorage for RhinoStorage<B> {
    async fn get<T>(&self, key: &str, namespace: Option<&str>) -> Result<T>
    where
        T: DeserializeOwned + Send + Sync,
    {
        // IMPORTANT: order matters — `type_name::<RoleBinding>()` also matches
        // `contains("Role")`, so the more-specific `RoleBinding`/`ClusterRoleBinding`
        // checks must come first or they get shadowed.
        let full_key = match namespace {
            Some(ns) => {
                if std::any::type_name::<T>().contains("RoleBinding")
                    && !std::any::type_name::<T>().contains("Cluster")
                {
                    format!("/registry/rolebindings/{}/{}", ns, key)
                } else if std::any::type_name::<T>().contains("Role")
                    && !std::any::type_name::<T>().contains("Cluster")
                {
                    format!("/registry/roles/{}/{}", ns, key)
                } else {
                    format!("/registry/unknown/{}/{}", ns, key)
                }
            }
            None => {
                if std::any::type_name::<T>().contains("ClusterRoleBinding") {
                    format!("/registry/clusterrolebindings/{}", key)
                } else if std::any::type_name::<T>().contains("ClusterRole")
                    && !std::any::type_name::<T>().contains("Binding")
                {
                    format!("/registry/clusterroles/{}", key)
                } else {
                    format!("/registry/unknown/{}", key)
                }
            }
        };

        Storage::get(self, &full_key).await
    }

    async fn list<T>(&self, namespace: Option<&str>) -> Result<Vec<T>>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        // IMPORTANT: order matters — `type_name::<RoleBinding>()` also matches
        // `contains("Role")`, so the more-specific `RoleBinding`/`ClusterRoleBinding`
        // checks must come first or they get shadowed.
        let prefix = match namespace {
            Some(ns) => {
                if std::any::type_name::<T>().contains("RoleBinding")
                    && !std::any::type_name::<T>().contains("Cluster")
                {
                    format!("/registry/rolebindings/{}/", ns)
                } else if std::any::type_name::<T>().contains("Role")
                    && !std::any::type_name::<T>().contains("Cluster")
                {
                    format!("/registry/roles/{}/", ns)
                } else {
                    format!("/registry/unknown/{}/", ns)
                }
            }
            None => {
                if std::any::type_name::<T>().contains("ClusterRoleBinding") {
                    "/registry/clusterrolebindings/".to_string()
                } else if std::any::type_name::<T>().contains("ClusterRole")
                    && !std::any::type_name::<T>().contains("Binding")
                {
                    "/registry/clusterroles/".to_string()
                } else {
                    "/registry/unknown/".to_string()
                }
            }
        };

        Storage::list(self, &prefix).await
    }
}

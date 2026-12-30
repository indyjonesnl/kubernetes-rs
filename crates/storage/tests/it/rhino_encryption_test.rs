//! Encryption at rest through the SQLite backend: the value-transformer layer
//! (`TransformingBackend`) must hand the backend `k8s:enc:...` bytes for
//! configured resources and plaintext for the rest, and give callers the
//! plaintext back on get/list/watch.
//!
//! Upstream: `etcd3/store.go` (`TransformToStorage` on write,
//! `TransformFromStorage` on read, key as authenticated data) and
//! `encryptionconfig/config_test.go` (`TestEncryptionProviderConfigCorrect`
//! checks the stored prefix).
#![cfg(feature = "sqlite")]

use std::collections::HashMap;
use std::sync::Arc;

use futures::StreamExt;
use kubernetes_rs_common::storage_value::{
    aes, new_prefix_transformers, Error as TransformError, PrefixTransformer, Transformer,
};
use kubernetes_rs_storage::corrupt_obj::ignoring_store_read_error;
use kubernetes_rs_storage::rhino::RhinoStorage;
use kubernetes_rs_storage::transform::{
    StaticTransformers, TransformerHandle, TransformingBackend,
};
use kubernetes_rs_storage::{Storage, WatchEvent};
use serde_json::{json, Value};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{ConnectOptions, Row};

fn secrets_encrypted(key_byte: u8) -> TransformerHandle {
    encrypted_for(key_byte, vec![(String::new(), "secrets".to_string())])
}

/// AES-GCM for every `(group, resource)` override in `selectors`
/// (`encryptionconfig` `transformerFromOverrides` keys, `*` wildcards included).
fn encrypted_for(key_byte: u8, selectors: Vec<(String, String)>) -> TransformerHandle {
    let block = aes::new_cipher(&[key_byte; 32]).unwrap();
    let gcm = aes::new_gcm_transformer(&block).unwrap();
    let keyed = new_prefix_transformers(
        Some(TransformError::new("no matching key")),
        vec![PrefixTransformer {
            prefix: b"key1:".to_vec(),
            transformer: gcm,
        }],
    );
    let chain: Arc<dyn Transformer> = Arc::from(new_prefix_transformers(
        Some(TransformError::new("no matching prefix found")),
        vec![PrefixTransformer {
            prefix: b"k8s:enc:aesgcm:v1:".to_vec(),
            transformer: keyed,
        }],
    ));
    let mut overrides = HashMap::new();
    for selector in selectors {
        overrides.insert(selector, chain.clone());
    }
    TransformerHandle::new(Arc::new(StaticTransformers::new(overrides)))
}

async fn raw_value(db: &str, key: &str) -> Vec<u8> {
    let mut conn = SqliteConnectOptions::new()
        .filename(db)
        .connect()
        .await
        .unwrap();
    sqlx::query("SELECT value FROM kine WHERE name = ? AND deleted = 0 ORDER BY id DESC LIMIT 1")
        .bind(key)
        .fetch_one(&mut conn)
        .await
        .unwrap()
        .get::<Vec<u8>, _>(0)
}

fn secret() -> Value {
    json!({"apiVersion":"v1","kind":"Secret","metadata":{"name":"s1","namespace":"default"},
           "data":{"password":"cGFzc3dvcmQ="}})
}

#[tokio::test]
async fn secrets_are_encrypted_in_the_backend_and_plaintext_to_callers() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("k.db").to_string_lossy().into_owned();
    let st = RhinoStorage::with_transformers(&db, secrets_encrypted(7))
        .await
        .unwrap();

    let skey = "/registry/secrets/default/s1";
    let ckey = "/registry/configmaps/default/c1";
    let created: Value = st.create(skey, &secret()).await.unwrap();
    assert_eq!(created["data"]["password"], "cGFzc3dvcmQ=");
    st.create::<Value>(
        ckey,
        &json!({"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"c1","namespace":"default"}}),
    )
    .await
    .unwrap();

    let raw = raw_value(&db, skey).await;
    assert!(
        raw.starts_with(b"k8s:enc:aesgcm:v1:key1:"),
        "stored bytes: {:?}",
        String::from_utf8_lossy(&raw)
    );
    assert!(!String::from_utf8_lossy(&raw).contains("cGFzc3dvcmQ"));
    assert!(raw_value(&db, ckey).await.starts_with(b"{"));

    let got: Value = st.get(skey).await.unwrap();
    assert_eq!(got["data"]["password"], "cGFzc3dvcmQ=");
    let listed: Vec<Value> = st.list("/registry/secrets/").await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0]["data"]["password"], "cGFzc3dvcmQ=");

    // update re-encrypts
    let mut next = got.clone();
    next["data"]["password"] = json!("bmV3");
    st.update::<Value>(skey, &next).await.unwrap();
    assert!(raw_value(&db, skey)
        .await
        .starts_with(b"k8s:enc:aesgcm:v1:key1:"));
    let got: Value = st.get(skey).await.unwrap();
    assert_eq!(got["data"]["password"], "bmV3");
}

#[tokio::test]
async fn watch_events_are_decoded() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("k.db").to_string_lossy().into_owned();
    let st = RhinoStorage::with_transformers(&db, secrets_encrypted(7))
        .await
        .unwrap();
    let mut w = st.watch("/registry/secrets/").await.unwrap();
    st.create::<Value>("/registry/secrets/default/s1", &secret())
        .await
        .unwrap();
    let ev = tokio::time::timeout(std::time::Duration::from_secs(10), w.next())
        .await
        .expect("watch event")
        .expect("stream open")
        .expect("ok event");
    match ev {
        WatchEvent::Added(_, json) => assert!(json.contains("cGFzc3dvcmQ="), "{json}"),
        other => panic!("unexpected {other:?}"),
    }
}

#[tokio::test]
async fn wrong_key_and_missing_config_cannot_read_ciphertext() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("k.db").to_string_lossy().into_owned();
    let key = "/registry/secrets/default/s1";
    {
        let st = RhinoStorage::with_transformers(&db, secrets_encrypted(7))
            .await
            .unwrap();
        st.create::<Value>(key, &secret()).await.unwrap();
    }
    // A different AES key: authentication fails, never garbage plaintext.
    let st = RhinoStorage::with_transformers(&db, secrets_encrypted(9))
        .await
        .unwrap();
    assert!(st.get::<Value>(key).await.is_err());
    drop(st);
    // No config at all: the identity "encrypt check" transformer must not hand
    // ciphertext to the decoder as if it were an object.
    let st = RhinoStorage::with_transformers(
        &db,
        TransformerHandle::new(Arc::new(StaticTransformers::new(HashMap::new()))),
    )
    .await
    .unwrap();
    let err = st.get::<Value>(key).await.unwrap_err().to_string();
    assert!(err.contains("enc"), "{err}");
}

fn cr(name: &str) -> Value {
    json!({"apiVersion":"example.com/v1","kind":"Widget",
           "metadata":{"name":name,"namespace":"default"},"spec":{"size":3}})
}

#[tokio::test]
async fn custom_resources_are_selected_by_their_real_group() {
    // Custom resources are stored under `<group with _>_<plural>`
    // (api-server custom_resource.rs). `widgets.example.com` and
    // `*.example.com` must select them by group; a same-plural resource of
    // another group must stay plaintext.
    for selectors in [
        vec![("example.com".to_string(), "widgets".to_string())],
        vec![("example.com".to_string(), "*".to_string())],
        vec![("*".to_string(), "*".to_string())],
    ] {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("k.db").to_string_lossy().into_owned();
        let st = RhinoStorage::with_transformers(&db, encrypted_for(7, selectors.clone()))
            .await
            .unwrap();
        let mine = "/registry/example_com_widgets/default/w1";
        let other = "/registry/other_org_widgets/default/w2";
        st.create::<Value>(mine, &cr("w1")).await.unwrap();
        st.create::<Value>(other, &cr("w2")).await.unwrap();
        assert!(
            raw_value(&db, mine).await.starts_with(b"k8s:enc:"),
            "{selectors:?}: the selected CR group must be encrypted"
        );
        let named = selectors[0].0 != "*";
        assert_eq!(
            raw_value(&db, other).await.starts_with(b"k8s:enc:"),
            !named,
            "{selectors:?}: a same-plural CR of another group is encrypted only by `*.*`"
        );
        let got: Value = st.get(mine).await.unwrap();
        assert_eq!(got["spec"]["size"], 3);
    }
}

#[tokio::test]
async fn a_watch_ends_when_an_event_cannot_be_decoded() {
    // etcd3/watcher.go `transform`: a failed decode ends the watch instead of
    // silently dropping the event from an otherwise healthy stream.
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("k.db").to_string_lossy().into_owned();
    let writer = RhinoStorage::with_transformers(&db, secrets_encrypted(7))
        .await
        .unwrap();
    let reader = RhinoStorage::with_transformers(&db, secrets_encrypted(9))
        .await
        .unwrap();
    let mut w = reader.watch("/registry/secrets/").await.unwrap();
    writer
        .create::<Value>("/registry/secrets/default/s1", &secret())
        .await
        .unwrap();
    let next = tokio::time::timeout(std::time::Duration::from_secs(20), w.next())
        .await
        .expect("the watch must end, not hang");
    match next {
        None | Some(Err(_)) => {}
        Some(Ok(ev)) => panic!("an undecodable event was delivered: {ev:?}"),
    }
}

/// aes-gcm provider with `keys` in config order (first = primary, upstream
/// `GetTransformerOverrides`; non-first matches report `stale`).
fn secrets_keys(keys: &[(&str, u8)]) -> TransformerHandle {
    let inner = keys
        .iter()
        .map(|(name, byte)| PrefixTransformer {
            prefix: format!("{name}:").into_bytes(),
            transformer: aes::new_gcm_transformer(&aes::new_cipher(&[*byte; 32]).unwrap()).unwrap(),
        })
        .collect();
    let keyed = new_prefix_transformers(Some(TransformError::new("no matching key")), inner);
    let chain: Arc<dyn Transformer> = Arc::from(new_prefix_transformers(
        Some(TransformError::new("no matching prefix found")),
        vec![PrefixTransformer {
            prefix: b"k8s:enc:aesgcm:v1:".to_vec(),
            transformer: keyed,
        }],
    ));
    let mut overrides = HashMap::new();
    overrides.insert((String::new(), "secrets".to_string()), chain);
    TransformerHandle::new(Arc::new(StaticTransformers::new(overrides)))
}

/// Upstream `GuaranteedUpdate` (`etcd3/store.go`): `if !origState.stale &&
/// bytes.Equal(data, origState.data) { return }` -- a stale object is rewritten
/// even by a no-op update, so `kubectl replace` re-encrypts it under the new
/// primary key after a rotation.
#[tokio::test]
async fn noop_update_rewrites_a_stale_object_under_the_primary_key() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("k.db").to_string_lossy().into_owned();
    let skey = "/registry/secrets/default/s1";
    let st = RhinoStorage::with_transformers(&db, secrets_keys(&[("key1", 7)]))
        .await
        .unwrap();
    st.create::<Value>(skey, &secret()).await.unwrap();
    assert!(raw_value(&db, skey)
        .await
        .starts_with(b"k8s:enc:aesgcm:v1:key1:"));
    drop(st);

    // Rotation: key2 becomes primary, key1 is kept for reading.
    let handle = secrets_keys(&[("key2", 9), ("key1", 7)]);
    let st = kubernetes_rs_storage::StorageBackend::Sqlite(
        RhinoStorage::with_transformers(&db, handle).await.unwrap(),
    );
    let got: Value = st.get(skey).await.unwrap();
    // Identical content: previously short-circuited, leaving key1 ciphertext.
    st.update::<Value>(skey, &got).await.unwrap();
    assert!(
        raw_value(&db, skey)
            .await
            .starts_with(b"k8s:enc:aesgcm:v1:key2:"),
        "stale object was not rewritten"
    );
    // Now current: a second identical update is a true no-op.
    let before = raw_value(&db, skey).await;
    let got: Value = st.get(skey).await.unwrap();
    st.update::<Value>(skey, &got).await.unwrap();
    assert_eq!(raw_value(&db, skey).await, before);
}

/// Upstream checks the precondition before the no-op/stale handling: a stale
/// object updated with a stale resourceVersion is a Conflict, not a rewrite.
#[tokio::test]
async fn stale_object_with_mismatched_resource_version_conflicts() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("k.db").to_string_lossy().into_owned();
    let skey = "/registry/secrets/default/s1";
    let st = RhinoStorage::with_transformers(&db, secrets_keys(&[("key1", 7)]))
        .await
        .unwrap();
    st.create::<Value>(skey, &secret()).await.unwrap();
    drop(st);

    let handle = secrets_keys(&[("key2", 9), ("key1", 7)]);
    let st = kubernetes_rs_storage::StorageBackend::Sqlite(
        RhinoStorage::with_transformers(&db, handle).await.unwrap(),
    );
    let mut got: Value = st.get(skey).await.unwrap();
    got["metadata"]["resourceVersion"] = Value::String("1".into());
    let before = raw_value(&db, skey).await;
    assert!(
        st.update::<Value>(skey, &got).await.is_err(),
        "a mismatched resourceVersion must conflict"
    );
    assert_eq!(raw_value(&db, skey).await, before, "failed update wrote");
}

/// A transform failure while checking staleness is an error, never "fresh":
/// with the wrong key the object cannot be decoded, so the update must fail
/// instead of taking the no-op path.
#[tokio::test]
async fn undecodable_object_fails_the_update_instead_of_skipping_it() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("k.db").to_string_lossy().into_owned();
    let skey = "/registry/secrets/default/s1";
    let st = RhinoStorage::with_transformers(&db, secrets_keys(&[("key1", 7)]))
        .await
        .unwrap();
    st.create::<Value>(skey, &secret()).await.unwrap();
    drop(st);

    let st = kubernetes_rs_storage::StorageBackend::Sqlite(
        RhinoStorage::with_transformers(&db, secrets_keys(&[("key9", 1)]))
            .await
            .unwrap(),
    );
    let before = raw_value(&db, skey).await;
    assert!(st.update::<Value>(skey, &secret()).await.is_err());
    assert_eq!(raw_value(&db, skey).await, before);
}

/// Upstream `getState` (etcd3/store.go) fails when the stored object decrypts
/// but cannot be decoded; the update must not overwrite it. Reviewer finding on
/// #5422 (decrypts fine, but the plaintext is not JSON).
#[tokio::test]
async fn undecodable_plaintext_fails_the_update_instead_of_overwriting() {
    use rhino::backend::Backend;
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("k.db").to_string_lossy().into_owned();
    let skey = "/registry/secrets/default/s1";
    let rs = RhinoStorage::with_transformers(&db, secrets_keys(&[("key1", 7)]))
        .await
        .unwrap();
    // Encrypted by the transformer, but the plaintext is not JSON.
    rs.backend.create(skey, b"not json", 0).await.unwrap();
    let before = raw_value(&db, skey).await;
    let st = kubernetes_rs_storage::StorageBackend::Sqlite(rs);
    assert!(st.update::<Value>(skey, &secret()).await.is_err());
    assert_eq!(
        raw_value(&db, skey).await,
        before,
        "corrupt object was overwritten"
    );
}

/// `getState` decodes (and fails) before it records `stale`, so a malformed
/// object encrypted under an old, secondary key must not be overwritable
/// either: the stale flag only affects the no-op comparison.
#[tokio::test]
async fn stale_undecodable_plaintext_fails_the_update_instead_of_overwriting() {
    use rhino::backend::Backend;
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("k.db").to_string_lossy().into_owned();
    let skey = "/registry/secrets/default/s1";
    let rs = RhinoStorage::with_transformers(&db, secrets_keys(&[("key1", 7)]))
        .await
        .unwrap();
    rs.backend.create(skey, b"not json", 0).await.unwrap();
    drop(rs);
    // Rotation: key2 primary, key1 secondary, so the stored value is stale.
    let rs = RhinoStorage::with_transformers(&db, secrets_keys(&[("key2", 9), ("key1", 7)]))
        .await
        .unwrap();
    let before = raw_value(&db, skey).await;
    let st = kubernetes_rs_storage::StorageBackend::Sqlite(rs);
    assert!(st.update::<Value>(skey, &secret()).await.is_err());
    assert!(st
        .update_with_ttl::<Value>(skey, &secret(), 0)
        .await
        .is_err());
    assert_eq!(
        raw_value(&db, skey).await,
        before,
        "stale corrupt object was overwritten"
    );
}

/// An undecodable object must not be overwritable through `update_with_ttl`
/// either (it shares `getState` with `update`).
#[tokio::test]
async fn update_with_ttl_fails_on_undecodable_plaintext() {
    use rhino::backend::Backend;
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("k.db").to_string_lossy().into_owned();
    let skey = "/registry/secrets/default/s1";
    let rs = RhinoStorage::with_transformers(&db, secrets_keys(&[("key1", 7)]))
        .await
        .unwrap();
    rs.backend.create(skey, b"not json", 0).await.unwrap();
    let before = raw_value(&db, skey).await;
    let st = kubernetes_rs_storage::StorageBackend::Sqlite(rs);
    assert!(st
        .update_with_ttl::<Value>(skey, &secret(), 0)
        .await
        .is_err());
    assert_eq!(raw_value(&db, skey).await, before);
}

/// A stale but valid object still updates, and is re-encrypted under the
/// primary key.
#[tokio::test]
async fn stale_valid_object_updates_and_reencrypts_under_primary() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("k.db").to_string_lossy().into_owned();
    let skey = "/registry/secrets/default/s1";
    let rs = RhinoStorage::with_transformers(&db, secrets_keys(&[("key1", 7)]))
        .await
        .unwrap();
    rs.create::<Value>(skey, &secret()).await.unwrap();
    drop(rs);
    let rs = RhinoStorage::with_transformers(&db, secrets_keys(&[("key2", 9), ("key1", 7)]))
        .await
        .unwrap();
    let st = kubernetes_rs_storage::StorageBackend::Sqlite(rs);
    let mut got: Value = st.get(skey).await.unwrap();
    got["data"] = serde_json::json!({"k": "dg=="});
    st.update::<Value>(skey, &got).await.unwrap();
    assert!(raw_value(&db, skey)
        .await
        .starts_with(b"k8s:enc:aesgcm:v1:key2:"));
    let back: Value = st.get(skey).await.unwrap();
    assert_eq!(back["data"]["k"], "dg==");
}

/// Upstream `getState` (etcd3/store.go:1003-1046) decodes every non-nil kv,
/// including one with an empty value, and aborts on failure. An empty live value
/// must fail the update and stay untouched, not look like "no such key".
#[tokio::test]
async fn empty_stored_value_fails_the_update_instead_of_overwriting() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("k.db").to_string_lossy().into_owned();
    let skey = "/registry/secrets/default/s1";
    let rs = RhinoStorage::with_transformers(&db, secrets_keys(&[("key1", 7)]))
        .await
        .unwrap();
    rs.create::<Value>(skey, &secret()).await.unwrap();
    let mut conn = SqliteConnectOptions::new()
        .filename(&db)
        .connect()
        .await
        .unwrap();
    sqlx::query("UPDATE kine SET value = x'' WHERE name = ? AND deleted = 0")
        .bind(skey)
        .execute(&mut conn)
        .await
        .unwrap();
    drop(conn);
    assert!(raw_value(&db, skey).await.is_empty());
    let st = kubernetes_rs_storage::StorageBackend::Sqlite(rs);
    assert!(st.update::<Value>(skey, &secret()).await.is_err());
    assert!(
        raw_value(&db, skey).await.is_empty(),
        "empty object was overwritten"
    );
}

/// Backend whose first guarded `update` loses a race: just before it, another
/// writer replaces the stored value with `racer_value`, so the guarded write
/// reports `succeeded = false` and the unversioned-update retry re-reads.
struct RacingBackend {
    inner: rhino::SqliteBackend,
    racer_value: Vec<u8>,
    armed: std::sync::atomic::AtomicBool,
    /// Guarded deletes still to lose to a racing writer.
    delete_races: Arc<std::sync::atomic::AtomicUsize>,
    /// Guarded updates still to lose to a racing writer.
    update_races: Arc<std::sync::atomic::AtomicUsize>,
}

#[async_trait::async_trait]
impl rhino::backend::Backend for RacingBackend {
    async fn start(&self) -> rhino::backend::Result<()> {
        self.inner.start().await
    }
    async fn get(
        &self,
        key: &str,
        range_end: &str,
        limit: i64,
        revision: i64,
        keys_only: bool,
    ) -> rhino::backend::Result<(i64, Option<rhino::backend::KeyValue>)> {
        self.inner
            .get(key, range_end, limit, revision, keys_only)
            .await
    }
    async fn create(&self, key: &str, value: &[u8], lease: i64) -> rhino::backend::Result<i64> {
        self.inner.create(key, value, lease).await
    }
    async fn delete(
        &self,
        key: &str,
        revision: i64,
    ) -> rhino::backend::Result<(i64, Option<rhino::backend::KeyValue>, bool)> {
        use std::sync::atomic::Ordering::SeqCst;
        if self
            .delete_races
            .try_update(SeqCst, SeqCst, |n| n.checked_sub(1))
            .is_ok()
        {
            let (_, _, ok) = self
                .inner
                .update(key, &self.racer_value, revision, 0)
                .await?;
            assert!(ok, "racing write must win");
        }
        self.inner.delete(key, revision).await
    }
    async fn delete_prefix(
        &self,
        prefix: &str,
    ) -> rhino::backend::Result<(i64, i64, Vec<rhino::backend::KeyValue>)> {
        self.inner.delete_prefix(prefix).await
    }
    async fn list(
        &self,
        prefix: &str,
        start_key: &str,
        limit: i64,
        revision: i64,
        keys_only: bool,
    ) -> rhino::backend::Result<(i64, Vec<rhino::backend::KeyValue>)> {
        self.inner
            .list(prefix, start_key, limit, revision, keys_only)
            .await
    }
    async fn count(
        &self,
        prefix: &str,
        start_key: &str,
        revision: i64,
    ) -> rhino::backend::Result<(i64, i64)> {
        self.inner.count(prefix, start_key, revision).await
    }
    async fn update(
        &self,
        key: &str,
        value: &[u8],
        revision: i64,
        lease: i64,
    ) -> rhino::backend::Result<(i64, Option<rhino::backend::KeyValue>, bool)> {
        if self.armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
            let (_, _, ok) = self
                .inner
                .update(key, &self.racer_value, revision, 0)
                .await?;
            assert!(ok, "racing write must win");
        }
        use std::sync::atomic::Ordering::SeqCst;
        if self
            .update_races
            .try_update(SeqCst, SeqCst, |n| n.checked_sub(1))
            .is_ok()
        {
            let (_, _, ok) = self
                .inner
                .update(key, &self.racer_value, revision, 0)
                .await?;
            assert!(ok, "racing write must win");
        }
        self.inner.update(key, value, revision, lease).await
    }
    async fn watch(
        &self,
        key: &str,
        revision: i64,
    ) -> rhino::backend::Result<rhino::backend::WatchResult> {
        self.inner.watch(key, revision).await
    }
    async fn db_size(&self) -> rhino::backend::Result<i64> {
        self.inner.db_size().await
    }
    async fn current_revision(&self) -> rhino::backend::Result<i64> {
        self.inner.current_revision().await
    }
    async fn compact_revision(&self) -> rhino::backend::Result<i64> {
        self.inner.compact_revision().await
    }
    async fn wait_for_sync_to(&self, revision: i64) {
        self.inner.wait_for_sync_to(revision).await
    }
    async fn compact(&self, revision: i64) -> rhino::backend::Result<i64> {
        self.inner.compact(revision).await
    }
}

/// GuaranteedUpdate re-runs `getState` (transform + decode) on every retry
/// (etcd3/store.go): an unversioned update that loses its revision-guarded
/// write must re-validate the value it re-reads, which here became
/// undecodable between the first read and the retry.
#[tokio::test]
async fn unversioned_update_retry_revalidates_the_reread_object() {
    use rhino::backend::Backend;
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("k.db").to_string_lossy().into_owned();
    let skey = "/registry/secrets/default/s1";
    let inner = rhino::SqliteBackend::new(rhino::SqliteConfig {
        dsn: db.clone(),
        ..Default::default()
    })
    .await
    .unwrap();
    inner.start().await.unwrap();
    let rs = RhinoStorage {
        backend: Arc::new(RacingBackend {
            inner,
            racer_value: b"not json".to_vec(),
            armed: std::sync::atomic::AtomicBool::new(false),
            delete_races: Default::default(),
            update_races: Default::default(),
        }),
        bus: None,
        sizes: Default::default(),
    };
    rs.create::<Value>(skey, &secret()).await.unwrap();
    rs.backend
        .armed
        .store(true, std::sync::atomic::Ordering::SeqCst);
    // `secret()` carries no resourceVersion: the unversioned path.
    assert!(rs.update::<Value>(skey, &secret()).await.is_err());
    assert_eq!(
        raw_value(&db, skey).await,
        b"not json",
        "the undecodable object was overwritten on retry"
    );
}

/// With `AllowUnsafeMalformedObjectDeletion` on, a GET of a value no key can
/// decrypt is a corrupt object error. An ordinary delete of it fails and leaves
/// it stored (`getState` transforms before `OptimisticDelete`,
/// etcd3/store.go:1032-1035); only a delete ignoring the store read error
/// (`DeleteOptions.IgnoreStoreReadError`) removes it.
#[tokio::test]
#[serial_test::serial]
async fn an_undecryptable_object_is_reported_corrupt_and_can_be_deleted() {
    let _gate = crate::unsafe_deletion_gate::enabled();
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("k.db").to_string_lossy().into_owned();
    let skey = "/registry/secrets/default/s1";
    let st = RhinoStorage::with_transformers(&db, secrets_encrypted(7))
        .await
        .unwrap();
    st.create::<Value>(skey, &secret()).await.unwrap();
    drop(st);
    let st = RhinoStorage::with_transformers(&db, secrets_encrypted(9))
        .await
        .unwrap();

    let err = st.get::<Value>(skey).await.unwrap_err();
    assert!(
        kubernetes_rs_storage::corrupt_obj::is_corrupt_object(&err),
        "{err}"
    );
    let err = st.delete(skey).await.unwrap_err();
    assert!(err.to_string().contains("failed to decode"), "{err}");
    let err = st
        .delete_with_preconditions(skey, &Default::default())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("failed to decode"), "{err}");
    assert!(raw_value(&db, skey).await.starts_with(b"k8s:enc:"));

    ignoring_store_read_error(st.delete(skey)).await.unwrap();
    let err = st.get::<Value>(skey).await.unwrap_err();
    assert!(err.is_not_found(), "{err}");
}

/// `conditionalDelete` (etcd3/store.go) has no attempt limit: a delete that
/// keeps losing the revision to writers reads again until it wins.
#[tokio::test]
async fn delete_outlasts_concurrent_writers() {
    use rhino::backend::Backend;
    use std::sync::atomic::Ordering::SeqCst;
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("k.db").to_string_lossy().into_owned();
    let skey = "/registry/secrets/default/s1";
    let inner = rhino::SqliteBackend::new(rhino::SqliteConfig {
        dsn: db,
        ..Default::default()
    })
    .await
    .unwrap();
    inner.start().await.unwrap();
    let racing = RacingBackend {
        inner,
        racer_value: serde_json::to_vec(&secret()).unwrap(),
        armed: Default::default(),
        delete_races: Default::default(),
        update_races: Default::default(),
    };
    let races = racing.delete_races.clone();
    // Unencrypted, so the racer's plain JSON is readable.
    let st = RhinoStorage {
        backend: Arc::new(TransformingBackend::new(racing, Default::default())),
        bus: None,
        sizes: Default::default(),
    };

    st.create::<Value>(skey, &secret()).await.unwrap();
    races.store(20, SeqCst);
    st.delete(skey).await.unwrap();
    assert!(st.get::<Value>(skey).await.unwrap_err().is_not_found());

    st.create::<Value>(skey, &secret()).await.unwrap();
    races.store(20, SeqCst);
    st.delete_with_preconditions(skey, &Default::default())
        .await
        .unwrap();
    assert!(st.get::<Value>(skey).await.unwrap_err().is_not_found());
}

/// An unversioned write that keeps losing the revision to writers reads again
/// until it wins (`GuaranteedUpdate`, etcd3/store.go).
#[tokio::test]
async fn unversioned_update_outlasts_concurrent_writers() {
    use rhino::backend::Backend;
    use std::sync::atomic::Ordering::SeqCst;
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("k.db").to_string_lossy().into_owned();
    let skey = "/registry/secrets/default/s1";
    let inner = rhino::SqliteBackend::new(rhino::SqliteConfig {
        dsn: db,
        ..Default::default()
    })
    .await
    .unwrap();
    inner.start().await.unwrap();
    let rs = RhinoStorage {
        backend: Arc::new(RacingBackend {
            inner,
            racer_value: serde_json::to_vec(&secret()).unwrap(),
            armed: Default::default(),
            delete_races: Default::default(),
            update_races: Default::default(),
        }),
        bus: None,
        sizes: Default::default(),
    };
    rs.create::<Value>(skey, &secret()).await.unwrap();
    rs.backend.update_races.store(20, SeqCst);
    rs.update::<Value>(skey, &secret()).await.unwrap();
    rs.backend.update_races.store(20, SeqCst);
    rs.update_raw(skey, &secret()).await.unwrap();
}

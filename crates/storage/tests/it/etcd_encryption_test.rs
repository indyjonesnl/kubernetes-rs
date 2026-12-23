//! Encryption at rest through the etcd backend: the stored bytes of a
//! configured resource carry the `k8s:enc:` prefix, an unconfigured resource
//! stays plaintext, and get/list/watch hand the callers plaintext.
//!
//! Upstream: `etcd3/store.go` (`TransformToStorage` on write,
//! `TransformFromStorage` on read, key as authenticated data);
//! `encryptionconfig/config_test.go` `TestEncryptionProviderConfigCorrect`
//! reads the raw etcd value and checks the stored prefix. Soft-skips when
//! Docker is unavailable, like the other live-etcd tests.

use std::collections::HashMap;
use std::sync::Arc;

use futures::StreamExt;
use kubernetes_rs_common::storage_value::{
    aes, new_prefix_transformers, Error as TransformError, PrefixTransformer, Transformer,
};
use kubernetes_rs_storage::etcd::EtcdStorage;
use kubernetes_rs_storage::transform::{StaticTransformers, TransformerHandle};
use kubernetes_rs_storage::{Storage, WatchEvent};
use serde_json::{json, Value};
use testcontainers::{
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
    ContainerAsync, GenericImage, ImageExt, TestcontainersError,
};

fn secrets_encrypted(key_byte: u8) -> TransformerHandle {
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
    overrides.insert((String::new(), "secrets".to_string()), chain);
    TransformerHandle::new(Arc::new(StaticTransformers::new(overrides)))
}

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

async fn start() -> Option<(ContainerAsync<GenericImage>, String)> {
    let result = GenericImage::new("quay.io/coreos/etcd", "v3.5.17")
        .with_exposed_port(2379.tcp())
        .with_wait_for(WaitFor::message_on_stderr("ready to serve client requests"))
        .with_cmd([
            "/usr/local/bin/etcd",
            "--name=etcd-test",
            "--data-dir=/etcd-data",
            "--listen-client-urls=http://0.0.0.0:2379",
            "--advertise-client-urls=http://0.0.0.0:2379",
        ])
        .start()
        .await;
    let c = match result {
        Ok(c) => c,
        Err(TestcontainersError::Client(testcontainers::core::client::ClientError::Init(e))) => {
            eprintln!("skipping live etcd encryption test: Docker unavailable ({e})");
            return None;
        }
        Err(e) => panic!("failed to start etcd test container: {e}"),
    };
    let host = c.get_host().await.expect("host");
    let port = c.get_host_port_ipv4(2379).await.expect("port");
    Some((c, format!("http://{host}:{port}")))
}

async fn raw_value(endpoint: &str, key: &str) -> Vec<u8> {
    let mut client = etcd_client::Client::connect([endpoint], None)
        .await
        .unwrap();
    let resp = client.get(key, None).await.unwrap();
    resp.kvs().first().expect("key present").value().to_vec()
}

fn secret() -> Value {
    json!({"apiVersion":"v1","kind":"Secret","metadata":{"name":"s1","namespace":"default"},
           "data":{"password":"cGFzc3dvcmQ="}})
}

#[tokio::test]
async fn secrets_are_encrypted_in_etcd_and_plaintext_to_callers() {
    let Some((_c, ep)) = start().await else {
        return;
    };
    let storage = EtcdStorage::new(vec![ep.clone()])
        .await
        .unwrap()
        .with_transformers(secrets_encrypted(7));

    let key = "/registry/secrets/default/s1";
    let created: Value = storage.create(key, &secret()).await.unwrap();
    assert_eq!(created["data"]["password"], "cGFzc3dvcmQ=");

    let raw = raw_value(&ep, key).await;
    assert!(
        raw.starts_with(b"k8s:enc:aesgcm:v1:key1:"),
        "stored: {raw:?}"
    );
    assert!(!String::from_utf8_lossy(&raw).contains("cGFzc3dvcmQ="));

    // An unconfigured resource is stored as plain JSON.
    let cm = json!({"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"c","namespace":"default"},"data":{"a":"b"}});
    let _: Value = storage
        .create("/registry/configmaps/default/c", &cm)
        .await
        .unwrap();
    let raw = raw_value(&ep, "/registry/configmaps/default/c").await;
    assert!(serde_json::from_slice::<Value>(&raw).is_ok());

    let got: Value = storage.get(key).await.unwrap();
    assert_eq!(got["data"]["password"], "cGFzc3dvcmQ=");
    let listed: Vec<Value> = storage.list("/registry/secrets/").await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0]["data"]["password"], "cGFzc3dvcmQ=");
    // `GetList` runs `TransformFromStorage` on a paged LIST too.
    let (page, _) = storage
        .list_paginated::<Value>("/registry/secrets/", 10, None)
        .await
        .unwrap();
    assert_eq!(page[0]["data"]["password"], "cGFzc3dvcmQ=");
}

/// With `AllowUnsafeMalformedObjectDeletion` on, a value that cannot be
/// transformed is collected and the LIST reads on (`GetList`,
/// etcd3/store.go:816-822). Process-wide gate: nextest runs each test in its
/// own process.
#[tokio::test]
async fn untransformable_values_are_collected_and_the_list_reads_on() {
    let Some((_c, ep)) = start().await else {
        return;
    };
    kubernetes_rs_common::feature_gates::set_from_map(&[(
        "AllowUnsafeMalformedObjectDeletion".to_string(),
        true,
    )])
    .unwrap();
    let storage = EtcdStorage::new(vec![ep.clone()])
        .await
        .unwrap()
        .with_transformers(secrets_encrypted(7));
    let mut raw = etcd_client::Client::connect([ep], None).await.unwrap();
    raw.put("/registry/secrets/default/a", "not encrypted", None)
        .await
        .unwrap();
    for name in ["s1", "s2"] {
        let _: Value = storage
            .create(&format!("/registry/secrets/default/{name}"), &secret())
            .await
            .unwrap();
    }
    raw.put("/registry/secrets/default/z", "not encrypted", None)
        .await
        .unwrap();
    for r in [
        storage.list::<Value>("/registry/secrets/").await,
        storage
            .list_paginated::<Value>("/registry/secrets/", 1, None)
            .await
            .map(|p| p.0),
    ] {
        let Err(kubernetes_rs_common::Error::Status(status)) = r else {
            panic!("{r:?}");
        };
        let causes = status.details.unwrap().causes.unwrap();
        // `z` follows the two readable objects, so a page of one is full
        // before it is evaluated.
        assert_eq!(
            causes[0].field.as_deref(),
            Some("/registry/secrets/default/a")
        );
        assert!(causes[0]
            .message
            .as_deref()
            .unwrap()
            .contains("data from the storage is not transformable"));
    }
    kubernetes_rs_common::feature_gates::set_from_map(&[(
        "AllowUnsafeMalformedObjectDeletion".to_string(),
        false,
    )])
    .unwrap();
}

#[tokio::test]
async fn watch_delivers_decrypted_values_and_wrong_key_fails_reads() {
    let Some((_c, ep)) = start().await else {
        return;
    };
    let storage = EtcdStorage::new(vec![ep.clone()])
        .await
        .unwrap()
        .with_transformers(secrets_encrypted(7));
    let mut watch = storage.watch("/registry/secrets/").await.unwrap();
    let key = "/registry/secrets/default/s1";
    let _: Value = storage.create(key, &secret()).await.unwrap();
    match watch.next().await.unwrap().unwrap() {
        WatchEvent::Added(k, v) => {
            assert_eq!(k, key);
            assert!(v.contains("cGFzc3dvcmQ="), "{v}");
        }
        other => panic!("unexpected event {other:?}"),
    }

    // A server with a different key cannot read what the first one wrote.
    let other = EtcdStorage::new(vec![ep])
        .await
        .unwrap()
        .with_transformers(secrets_encrypted(9));
    assert!(other.get::<Value>(key).await.is_err());
}

/// Regression: resource selection must not depend on the physical etcd
/// prefix. Upstream's store holds its transformer independently of the key
/// (`etcd3/store.go` `New`) and only the authenticated data is the full key
/// (`authenticatedDataString(preparedKey)`). With `--etcd-prefix=/tenant` the
/// secret must still be encrypted, readable, listable and watchable, including
/// the decrypted previous value of a DELETE event.
#[tokio::test]
async fn custom_etcd_prefix_still_encrypts_and_delete_events_decrypt() {
    let Some((_c, ep)) = start().await else {
        return;
    };
    let storage = EtcdStorage::new(vec![ep.clone()])
        .await
        .unwrap()
        .with_key_prefix("/tenant")
        .with_transformers(secrets_encrypted(7));
    let mut watch = storage.watch("/registry/secrets/").await.unwrap();
    let key = "/registry/secrets/default/s1";
    let _: Value = storage.create(key, &secret()).await.unwrap();

    let raw = raw_value(&ep, "/tenant/secrets/default/s1").await;
    assert!(
        raw.starts_with(b"k8s:enc:aesgcm:v1:key1:"),
        "custom prefix bypassed encryption: {raw:?}"
    );
    assert!(!String::from_utf8_lossy(&raw).contains("cGFzc3dvcmQ="));

    let got: Value = storage.get(key).await.unwrap();
    assert_eq!(got["data"]["password"], "cGFzc3dvcmQ=");
    let listed: Vec<Value> = storage.list("/registry/secrets/").await.unwrap();
    assert_eq!(listed[0]["data"]["password"], "cGFzc3dvcmQ=");

    match watch.next().await.unwrap().unwrap() {
        WatchEvent::Added(k, v) => {
            assert_eq!(k, key);
            assert!(v.contains("cGFzc3dvcmQ="), "{v}");
        }
        other => panic!("unexpected event {other:?}"),
    }
    storage.delete(key).await.unwrap();
    match watch.next().await.unwrap().unwrap() {
        WatchEvent::Deleted(k, prev) => {
            assert_eq!(k, key);
            assert!(
                prev.contains("cGFzc3dvcmQ="),
                "previous value not decrypted: {prev}"
            );
        }
        other => panic!("unexpected event {other:?}"),
    }
}

/// After a key rotation an update re-encrypts under the new primary key
/// (upstream `GuaranteedUpdate` rewrites a stale object), built through the
/// real `StorageBackend::new_with_options` path with a custom prefix.
#[tokio::test]
async fn rotation_rewrites_under_new_key_via_new_with_options() {
    use kubernetes_rs_storage::{StorageBackend, StorageConfig};
    let Some((_c, ep)) = start().await else {
        return;
    };
    let key = "/registry/secrets/default/s1";
    let phys = "/tenant/secrets/default/s1";
    let cfg = || StorageConfig::Etcd {
        endpoints: vec![ep.clone()],
        tls: None,
    };
    let st = StorageBackend::new_with_options(
        cfg(),
        std::time::Duration::from_secs(300),
        Some(secrets_keys(&[("key1", 7)])),
    )
    .await
    .unwrap()
    .with_etcd_key_prefix("/tenant");
    let _: Value = st.create(key, &secret()).await.unwrap();
    assert!(raw_value(&ep, phys)
        .await
        .starts_with(b"k8s:enc:aesgcm:v1:key1:"));
    drop(st);

    let st = StorageBackend::new_with_options(
        cfg(),
        std::time::Duration::from_secs(300),
        Some(secrets_keys(&[("key2", 9), ("key1", 7)])),
    )
    .await
    .unwrap()
    .with_etcd_key_prefix("/tenant");
    let got: Value = st.get(key).await.unwrap();
    assert_eq!(got["data"]["password"], "cGFzc3dvcmQ=");
    let _: Value = st.update(key, &got).await.unwrap();
    assert!(
        raw_value(&ep, phys)
            .await
            .starts_with(b"k8s:enc:aesgcm:v1:key2:"),
        "stale object was not rewritten under the primary key"
    );
}

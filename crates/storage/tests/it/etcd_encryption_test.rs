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

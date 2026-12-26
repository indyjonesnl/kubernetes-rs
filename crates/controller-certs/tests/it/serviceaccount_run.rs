//! What wakes the two ServiceAccount controllers and how they retry
//! (pkg/controller/serviceaccount/serviceaccounts_controller.go and
//! tokens_controller.go).

use kubernetes_rs_common::resources::{Secret, ServiceAccount};
use kubernetes_rs_controller_certs::serviceaccount::ServiceAccountController;
use kubernetes_rs_storage::{build_key, MemoryStorage, Storage, WatchStream};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

type Result<T> = kubernetes_rs_common::Result<T>;

const DEFAULT_SA: &str = "/registry/serviceaccounts/ns/default";
const SECRET_KEY: &str = "/registry/secrets/ns/tok";

/// `MemoryStorage` with silent watches, whose lists and deletes can fail.
#[derive(Default)]
struct FaultStorage {
    inner: MemoryStorage,
    /// The next list of exactly this prefix fails.
    fail_list: Mutex<Option<&'static str>>,
    /// Every delete fails.
    fail_deletes: bool,
    deletes: AtomicUsize,
}

fn down() -> kubernetes_rs_common::Error {
    kubernetes_rs_common::Error::Storage("API server down".to_string())
}

#[async_trait::async_trait]
impl Storage for FaultStorage {
    async fn create<T>(&self, key: &str, value: &T) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        self.inner.create(key, value).await
    }
    async fn get<T>(&self, key: &str) -> Result<T>
    where
        T: DeserializeOwned + Send + Sync,
    {
        self.inner.get(key).await
    }
    async fn update<T>(&self, key: &str, value: &T) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        self.inner.update(key, value).await
    }
    async fn update_raw(&self, key: &str, value: &Value) -> Result<()> {
        self.inner.update_raw(key, value).await
    }
    async fn delete(&self, key: &str) -> Result<()> {
        self.deletes.fetch_add(1, Ordering::SeqCst);
        if self.fail_deletes {
            return Err(down());
        }
        self.inner.delete(key).await
    }
    async fn list<T>(&self, prefix: &str) -> Result<Vec<T>>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        let fails = {
            let mut fault = self.fail_list.lock().unwrap();
            let fails = *fault == Some(prefix);
            if fails {
                *fault = None;
            }
            fails
        };
        if fails {
            return Err(down());
        }
        self.inner.list(prefix).await
    }
    async fn watch(&self, _prefix: &str) -> Result<WatchStream> {
        Ok(Box::pin(futures::stream::pending()))
    }
    async fn watch_from_revision(&self, prefix: &str, _revision: i64) -> Result<WatchStream> {
        self.watch(prefix).await
    }
    async fn current_revision(&self) -> Result<i64> {
        self.inner.current_revision().await
    }
    async fn is_revision_compacted(&self, revision: i64) -> Result<bool> {
        self.inner.is_revision_compacted(revision).await
    }
}

async fn namespace(storage: &FaultStorage) {
    let ns = json!({"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": "ns"}});
    storage
        .create("/registry/namespaces/ns", &ns)
        .await
        .unwrap();
}

/// An empty token Secret of the ServiceAccount `sa`.
async fn token_secret(storage: &FaultStorage) {
    let secret = json!({"apiVersion": "v1", "kind": "Secret",
        "type": "kubernetes.io/service-account-token",
        "metadata": {"name": "tok", "namespace": "ns", "uid": "s1",
                     "annotations": {"kubernetes.io/service-account.name": "sa"}}});
    storage.create(SECRET_KEY, &secret).await.unwrap();
}

fn controller(storage: &Arc<FaultStorage>) -> Arc<ServiceAccountController<FaultStorage>> {
    let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
    let key = kubernetes_rs_common::sa_keys::signing_key_from_pem(key.serialize_pem().as_bytes())
        .unwrap();
    Arc::new(ServiceAccountController::new(storage.clone()).with_signing_key(key))
}

/// Neither controller's informers resync: no periodic sweep.
#[tokio::test(start_paused = true)]
async fn a_namespace_no_event_reported_is_never_swept_up() {
    let storage = Arc::new(FaultStorage::default());
    let task = tokio::spawn(controller(&storage).run());
    tokio::time::sleep(Duration::from_secs(1)).await;
    namespace(&storage).await;
    tokio::time::sleep(Duration::from_secs(48 * 3600)).await;
    assert!(storage.get::<ServiceAccount>(DEFAULT_SA).await.is_err());
    task.abort();
}

#[tokio::test(start_paused = true)]
async fn a_failed_list_is_retried() {
    for prefix in [
        "/registry/namespaces/",
        "/registry/serviceaccounts/",
        "/registry/secrets/",
    ] {
        let storage = Arc::new(FaultStorage::default());
        namespace(&storage).await;
        let account = json!({"apiVersion": "v1", "kind": "ServiceAccount",
            "metadata": {"name": "sa", "namespace": "ns", "uid": "u"}});
        storage
            .create(&build_key("serviceaccounts", Some("ns"), "sa"), &account)
            .await
            .unwrap();
        token_secret(&storage).await;
        *storage.fail_list.lock().unwrap() = Some(prefix);
        let task = tokio::spawn(controller(&storage).run());
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert!(
            storage.get::<ServiceAccount>(DEFAULT_SA).await.is_ok(),
            "{prefix}"
        );
        let secret: Secret = storage.get(SECRET_KEY).await.unwrap();
        assert!(
            secret.data.is_some_and(|d| d.contains_key("token")),
            "{prefix}"
        );
        task.abort();
    }
}

/// `deleteTokens` returns the errors of its deletes, so the key is retried.
#[tokio::test]
async fn a_failed_token_delete_fails_the_service_account_sync() {
    let storage = Arc::new(FaultStorage {
        fail_deletes: true,
        ..Default::default()
    });
    token_secret(&storage).await;
    let error = controller(&storage)
        .reconcile_serviceaccount("ns", "sa")
        .await
        .expect_err("the delete fails");
    assert!(error.to_string().contains("API server down"), "{error}");
}

/// `retryOrForget` with `maxRetries` 10.
#[tokio::test(start_paused = true)]
async fn the_tokens_controller_gives_up_after_ten_retries() {
    let storage = Arc::new(FaultStorage {
        fail_deletes: true,
        ..Default::default()
    });
    token_secret(&storage).await;
    let task = tokio::spawn(controller(&storage).run_tokens_controller());
    tokio::time::sleep(Duration::from_secs(48 * 3600)).await;
    assert_eq!(storage.deletes.load(Ordering::SeqCst), 11);
    task.abort();
}

//! `Storage::readiness_check` (`storage.Interface.ReadinessCheck`,
//! etcd3/store.go:700; prober `factory/etcd3.go:257`): bounded by the 2s
//! `DefaultReadinessTimeout`, so a wedged backend fails the probe instead of
//! hanging it.

use async_trait::async_trait;
use kubernetes_rs_common::{Error, Result};
use kubernetes_rs_storage::{Storage, StorageBackend, WatchStream};
use serde::{de::DeserializeOwned, Serialize};
use std::time::Duration;

#[derive(Clone, Copy)]
enum Mode {
    Hang,
    Fail,
}

struct Probe(Mode);

#[async_trait]
impl Storage for Probe {
    async fn create<T: Serialize + DeserializeOwned + Send + Sync>(
        &self,
        _: &str,
        _: &T,
    ) -> Result<T> {
        unimplemented!()
    }
    async fn get<T: DeserializeOwned + Send + Sync>(&self, _: &str) -> Result<T> {
        unimplemented!()
    }
    async fn update<T: Serialize + DeserializeOwned + Send + Sync>(
        &self,
        _: &str,
        _: &T,
    ) -> Result<T> {
        unimplemented!()
    }
    async fn update_raw(&self, _: &str, _: &serde_json::Value) -> Result<()> {
        unimplemented!()
    }
    async fn delete(&self, _: &str) -> Result<()> {
        unimplemented!()
    }
    async fn list<T: Serialize + DeserializeOwned + Send + Sync>(&self, _: &str) -> Result<Vec<T>> {
        unimplemented!()
    }
    async fn list_at_revision<T: Serialize + DeserializeOwned + Send + Sync>(
        &self,
        _: &str,
        _: i64,
    ) -> Result<Vec<T>> {
        unimplemented!()
    }
    async fn watch(&self, _: &str) -> Result<WatchStream> {
        unimplemented!()
    }
    async fn watch_from_revision(&self, _: &str, _: i64) -> Result<WatchStream> {
        unimplemented!()
    }
    async fn current_revision(&self) -> Result<i64> {
        match self.0 {
            Mode::Hang => std::future::pending().await,
            Mode::Fail => Err(Error::Storage("connection refused".into())),
        }
    }
    async fn is_revision_compacted(&self, _: i64) -> Result<bool> {
        Ok(false)
    }
}

#[tokio::test]
async fn healthy_backend_is_ready() {
    StorageBackend::new_memory()
        .readiness_check()
        .await
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn wedged_backend_fails_after_two_seconds() {
    let start = tokio::time::Instant::now();
    let err = Probe(Mode::Hang).readiness_check().await.unwrap_err();
    assert_eq!(start.elapsed(), Duration::from_secs(2));
    assert!(
        err.to_string().contains("error getting data from etcd"),
        "{err}"
    );
}

#[tokio::test]
async fn backend_error_is_wrapped() {
    let err = Probe(Mode::Fail).readiness_check().await.unwrap_err();
    assert!(err.to_string().contains("connection refused"), "{err}");
}

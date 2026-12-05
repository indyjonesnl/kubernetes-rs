//! The `etcd` / `etcd-readiness` checks: the probe (`etcd3ProberMonitor.Probe`,
//! factory/etcd3.go:257-270, a `Get` of `/registry/health`) and the
//! `newETCD3Check` wrapper (:153-223) that bounds it by the timeout and rate
//! limits it to one per half timeout, handing a refused call the last error.

use async_trait::async_trait;
use kubernetes_rs_common::{Error, Result};
use kubernetes_rs_storage::readiness::{ReadinessCheck, DEFAULT_READINESS_TIMEOUT};
use kubernetes_rs_storage::{Storage, StorageBackend, WatchStream};
use serde::{de::DeserializeOwned, Serialize};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Clone, Copy)]
enum Mode {
    Hang,
    NotFound,
    Fail,
    /// Hang on the first call only.
    HangFirst,
}

/// A backend whose `get` is the only thing the probe may touch.
struct Probe {
    mode: Mode,
    keys: Arc<Mutex<Vec<String>>>,
    calls: Arc<AtomicUsize>,
}

fn probe(mode: Mode) -> Probe {
    Probe {
        mode,
        keys: Arc::default(),
        calls: Arc::default(),
    }
}

#[async_trait]
impl Storage for Probe {
    async fn create<T: Serialize + DeserializeOwned + Send + Sync>(
        &self,
        _: &str,
        _: &T,
    ) -> Result<T> {
        unimplemented!()
    }
    async fn get<T: DeserializeOwned + Send + Sync>(&self, key: &str) -> Result<T> {
        self.keys.lock().unwrap().push(key.to_string());
        let n = self.calls.fetch_add(1, Ordering::SeqCst);
        match self.mode {
            Mode::Hang => std::future::pending().await,
            Mode::HangFirst if n == 0 => std::future::pending().await,
            Mode::HangFirst | Mode::NotFound => Err(Error::NotFound(key.into())),
            Mode::Fail => Err(Error::Storage("connection refused".into())),
        }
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
        unimplemented!("the probe reads /registry/health, not the revision")
    }
    async fn is_revision_compacted(&self, _: i64) -> Result<bool> {
        Ok(false)
    }
}

fn check() -> ReadinessCheck {
    ReadinessCheck::new(Duration::ZERO, DEFAULT_READINESS_TIMEOUT)
}

#[tokio::test]
async fn healthy_backend_is_ready() {
    StorageBackend::new_memory()
        .readiness_check()
        .await
        .unwrap();
    check().check(&StorageBackend::new_memory()).await.unwrap();
}

#[tokio::test]
async fn the_probe_reads_the_registry_health_key_and_a_missing_key_passes() {
    // `t.client.Get(ctx, path.Join("/", t.prefix, "health"))`: an absent key
    // is a successful etcd Get.
    let p = probe(Mode::NotFound);
    p.readiness_check().await.unwrap();
    assert_eq!(*p.keys.lock().unwrap(), vec!["/registry/health"]);
}

#[tokio::test]
async fn a_backend_error_is_wrapped_like_the_etcd_prober() {
    let err = probe(Mode::Fail).readiness_check().await.unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("error getting data from etcd"), "{msg}");
    assert!(msg.contains("connection refused"), "{msg}");
}

#[tokio::test(start_paused = true)]
async fn a_wedged_backend_fails_after_the_timeout() {
    let start = tokio::time::Instant::now();
    let err = check().check(&probe(Mode::Hang)).await.unwrap_err();
    assert_eq!(start.elapsed(), Duration::from_secs(2));
    assert_eq!(
        err,
        "error getting data from etcd: context deadline exceeded"
    );
}

#[tokio::test(start_paused = true)]
async fn the_timeout_is_configurable_and_zero_means_the_default() {
    let c = ReadinessCheck::new(Duration::from_millis(500), DEFAULT_READINESS_TIMEOUT);
    assert_eq!(c.timeout(), Duration::from_millis(500));
    let start = tokio::time::Instant::now();
    c.check(&probe(Mode::Hang)).await.unwrap_err();
    assert_eq!(start.elapsed(), Duration::from_millis(500));
    assert_eq!(check().timeout(), DEFAULT_READINESS_TIMEOUT);
}

#[tokio::test(start_paused = true)]
async fn calls_inside_half_a_timeout_get_the_last_error_without_probing() {
    // `rate.NewLimiter(rate.Every(timeout/2), 1)`: a refused call returns the
    // error of the last probe sent.
    let p = probe(Mode::Fail);
    let c = check();
    let first = c.check(&p).await.unwrap_err();
    assert_eq!(p.calls.load(Ordering::SeqCst), 1);
    tokio::time::advance(Duration::from_millis(900)).await;
    assert_eq!(c.check(&p).await.unwrap_err(), first);
    assert_eq!(p.calls.load(Ordering::SeqCst), 1, "no second backend read");
    tokio::time::advance(Duration::from_millis(100)).await;
    c.check(&p).await.unwrap_err();
    assert_eq!(
        p.calls.load(Ordering::SeqCst),
        2,
        "probes again after timeout/2"
    );
}

#[tokio::test(start_paused = true)]
async fn a_recovered_backend_is_reported_healthy_after_the_interval() {
    let c = check();
    c.check(&probe(Mode::Fail)).await.unwrap_err();
    // Inside the interval the stale error is returned even for a healthy backend.
    let healthy = probe(Mode::NotFound);
    c.check(&healthy).await.unwrap_err();
    assert_eq!(healthy.calls.load(Ordering::SeqCst), 0);
    tokio::time::advance(Duration::from_secs(1)).await;
    c.check(&healthy).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_call_during_the_first_probe_sees_the_initial_not_established_error() {
    // `lastError` starts as "etcd client connection not yet established"
    // (etcd3.go:199-200) and is returned to a call the limiter refuses before
    // any probe has finished.
    let p = Arc::new(probe(Mode::HangFirst));
    let c = Arc::new(check());
    let first = {
        let (p, c) = (p.clone(), c.clone());
        tokio::spawn(async move { c.check(&*p).await })
    };
    tokio::task::yield_now().await;
    let second = c.check(&*p).await.unwrap_err();
    assert_eq!(second, "etcd client connection not yet established");
    assert_eq!(p.calls.load(Ordering::SeqCst), 1);
    first.await.unwrap().unwrap_err();
}

#[tokio::test(start_paused = true)]
async fn a_slower_older_probe_does_not_overwrite_a_newer_result() {
    // `atomicLastError.Store`: only a probe that started later replaces the
    // stored error. Probe 1 hangs to its timeout, probe 2 (started after the
    // interval) succeeds first; probe 1's later failure must not win.
    let p = Arc::new(probe(Mode::HangFirst));
    let c = Arc::new(check());
    let first = {
        let (p, c) = (p.clone(), c.clone());
        tokio::spawn(async move { c.check(&*p).await })
    };
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_millis(1500)).await;
    c.check(&*p).await.unwrap(); // second probe succeeds
    first.await.unwrap().unwrap_err(); // first hits its 2s deadline
    tokio::time::advance(Duration::from_millis(100)).await;
    assert!(c.check(&*p).await.is_ok(), "the newer success is kept");
}

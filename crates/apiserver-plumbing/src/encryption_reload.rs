//! `--encryption-provider-config-automatic-reload`: the file-hash reload
//! controller.
//!
//! Ported from
//! `staging/src/k8s.io/apiserver/pkg/server/options/encryptionconfig/controller/controller.go`
//! (`DynamicEncryptionConfigContent`: `Run`, `processWorkItem`,
//! `processEncryptionConfig`) and the wiring in
//! `staging/src/k8s.io/apiserver/pkg/server/options/etcd.go`
//! (`maybeApplyResourceTransformers`, :292-335). Tests port
//! `controller_test.go` `TestController`.
//!
//! Upstream drives a one-key workqueue from a poll of
//! `EncryptionConfigFileChangePollDuration` (1m); a failed item is re-added
//! through the queue's rate limiter (`AddRateLimited`). Here the poll loop
//! sleeps for the rate limiter's exponential backoff after a failure
//! (`ItemExponentialFailureRateLimiter`, 5ms doubling, capped at the poll
//! period since the poll would re-add the key by then anyway).
//!
//! KMS plugins are not supported yet, so the parts of upstream that exist for
//! them (`validateNewTransformersHealth`, closing the old transformers, the
//! single-healthcheck rule) have no counterpart: a reload swaps the
//! transformer set in the [`TransformerHandle`] atomically
//! (`DynamicTransformers.Set`).

use std::sync::Arc;
use std::time::Duration;

use kubernetes_rs_storage::transform::{StaticTransformers, TransformerHandle};
use tracing::{error, info};

use crate::encryption_config::{get_encryption_config_hash, load_encryption_config_with_hash};
use crate::encryption_config_metrics::{self as metrics, Metrics};

/// `EncryptionConfigFileChangePollDuration` (controller.go:42).
pub const FILE_CHANGE_POLL_DURATION: Duration = Duration::from_secs(60);

/// First delay of `workqueue.DefaultTypedControllerRateLimiter`'s per-item
/// exponential limiter (`NewTypedItemExponentialFailureRateLimiter(5ms, 1000s)`).
const RATE_LIMIT_BASE: Duration = Duration::from_millis(5);

type HashFn = dyn Fn(&str) -> Result<String, String> + Send + Sync;
type LoadFn = dyn Fn(&str) -> Result<(StaticTransformers, String), String> + Send + Sync;

/// `DynamicEncryptionConfigContent`.
pub struct DynamicEncryptionConfigContent {
    name: String,
    file_path: String,
    /// `lastLoadedEncryptionConfigHash`.
    last_loaded_encryption_config_hash: String,
    /// `dynamicTransformers`.
    dynamic_transformers: TransformerHandle,
    /// `apiServerID`.
    api_server_id: String,
    metrics: Arc<Metrics>,
    /// `getEncryptionConfigHash` / `loadEncryptionConfig`, swappable in tests.
    get_encryption_config_hash: Box<HashFn>,
    load_encryption_config: Box<LoadFn>,
}

impl DynamicEncryptionConfigContent {
    /// `NewDynamicEncryptionConfiguration`.
    pub fn new(
        name: &str,
        file_path: &str,
        dynamic_transformers: TransformerHandle,
        config_content_hash: &str,
        api_server_id: &str,
    ) -> Self {
        metrics::register_metrics();
        Self {
            name: name.to_string(),
            file_path: file_path.to_string(),
            last_loaded_encryption_config_hash: config_content_hash.to_string(),
            dynamic_transformers,
            api_server_id: api_server_id.to_string(),
            metrics: metrics::global(),
            get_encryption_config_hash: Box::new(get_encryption_config_hash),
            load_encryption_config: Box::new(load_encryption_config_with_hash),
        }
    }

    /// Records into `metrics` instead of the process-global set.
    pub fn with_metrics(mut self, metrics: Arc<Metrics>) -> Self {
        self.metrics = metrics;
        self
    }

    /// `processEncryptionConfig`: `Some(new transformers, hash)` when the file
    /// content differs from the last loaded one.
    fn process_encryption_config(&self) -> Result<Option<(StaticTransformers, String)>, String> {
        let content_hash = (self.get_encryption_config_hash)(&self.file_path)?;

        // Do nothing if the content is the same.
        if content_hash == self.last_loaded_encryption_config_hash {
            return Ok(None);
        }

        let (set, loaded_hash) = (self.load_encryption_config)(&self.file_path)?;

        // Check again to avoid TOCTOU.
        if loaded_hash == self.last_loaded_encryption_config_hash {
            return Ok(None);
        }
        Ok(Some((set, loaded_hash)))
    }

    /// `processWorkItem`. `Ok(true)` when the transformers were replaced; an
    /// `Err` keeps the previous transformers and is the "rate limited re-add"
    /// case upstream.
    pub fn process_work_item(&mut self) -> Result<bool, String> {
        let result = self.process_encryption_config();
        match result {
            Err(e) => {
                self.metrics.record_failure(&self.api_server_id);
                error!(
                    "error processing encryption config file {}: {e}",
                    self.file_path
                );
                Err(e)
            }
            Ok(None) => Ok(false),
            Ok(Some((set, hash))) => {
                // `dynamicTransformers.Set`.
                self.dynamic_transformers.set(Arc::new(set));
                self.last_loaded_encryption_config_hash = hash.clone();
                info!("Loaded new encryption config content ({})", self.name);
                self.metrics.record_success(&self.api_server_id, &hash);
                Ok(true)
            }
        }
    }

    /// `Run`: poll the file every `poll`, re-processing sooner after a
    /// failure. Blocks until `stop` is signaled (the server lifecycle,
    /// `Run(ctx)` returning on `ctx.Done()`), as upstream.
    pub async fn run(
        mut self,
        poll: Duration,
        stop: kubernetes_rs_middleware::lifecycle::LifecycleSignal,
    ) {
        info!("Starting controller {}", self.name);
        let mut failures: u32 = 0;
        loop {
            let wait = match self.process_work_item() {
                Ok(_) => {
                    failures = 0;
                    poll
                }
                Err(_) => {
                    let backoff = RATE_LIMIT_BASE
                        .checked_mul(1u32.checked_shl(failures).unwrap_or(u32::MAX))
                        .unwrap_or(poll);
                    failures = failures.saturating_add(1);
                    backoff.min(poll)
                }
            };
            tokio::select! {
                _ = tokio::time::sleep(wait) => {}
                _ = stop.signaled() => break,
            }
            if stop.is_signaled() {
                break;
            }
        }
        info!("Shutting down controller {}", self.name);
    }
}

#[cfg(test)]
mod tests {
    //! Ports of `controller_test.go` `TestController` (the cases that do not
    //! involve KMS health checks): invalid config keeps the previous one,
    //! valid new config is applied, an identical config is a no-op, and a hash
    //! error keeps the previous config. Failing cases are the ones upstream
    //! counts as `wantAddRateLimitedCount: 1`.
    use super::*;
    use std::io::Write;

    const CONFIG_A: &str = "apiVersion: apiserver.config.k8s.io/v1\nkind: EncryptionConfiguration\nresources:\n- resources: [secrets]\n  providers:\n  - aescbc:\n      keys:\n      - name: key1\n        secret: a2tra2tra2tra2tra2tra2tra2tra2tra2tra2tra2s=\n";
    const CONFIG_B: &str = "apiVersion: apiserver.config.k8s.io/v1\nkind: EncryptionConfiguration\nresources:\n- resources: [secrets]\n  providers:\n  - aescbc:\n      keys:\n      - name: key2\n        secret: a2tra2tra2tra2tra2tra2tra2tra2tra2tra2tra2s=\n";

    fn write(f: &tempfile::NamedTempFile, content: &str) {
        std::fs::write(f.path(), content).unwrap();
    }

    fn controller(
        f: &tempfile::NamedTempFile,
    ) -> (
        DynamicEncryptionConfigContent,
        TransformerHandle,
        Arc<Metrics>,
    ) {
        let path = f.path().to_str().unwrap().to_string();
        let (set, hash) = load_encryption_config_with_hash(&path).unwrap();
        let handle = TransformerHandle::new(Arc::new(set));
        let m = Arc::new(Metrics::new());
        let c = DynamicEncryptionConfigContent::new("test", &path, handle.clone(), &hash, "id-1")
            .with_metrics(m.clone());
        (c, handle, m)
    }

    fn stored_prefix(handle: &TransformerHandle) -> Vec<u8> {
        let out = handle
            .to_storage("/registry/secrets/ns/a", b"{\"a\":1}")
            .unwrap();
        // `k8s:enc:<provider>:v1:<key>:` — the rest is a random IV and ciphertext.
        let end = out
            .iter()
            .enumerate()
            .filter(|(_, b)| **b == b':')
            .nth(4)
            .map(|(i, _)| i + 1)
            .unwrap();
        out[..end].to_vec()
    }

    #[test]
    fn invalid_config_keeps_previous_config() {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(CONFIG_A.as_bytes()).unwrap();
        let (mut c, handle, m) = controller(&f);
        let before = stored_prefix(&handle);
        write(&f, "apiVersion: apiserver.config.k8s.io/v1\nkind: EncryptionConfiguration\nresources: []\n");
        assert!(c.process_work_item().is_err());
        assert_eq!(stored_prefix(&handle), before);
        assert_eq!(m.reloads("failure", "id-1"), 1);
        assert_eq!(m.reloads("success", "id-1"), 0);
    }

    #[test]
    fn new_valid_config_is_applied() {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(CONFIG_A.as_bytes()).unwrap();
        let (mut c, handle, m) = controller(&f);
        let before = stored_prefix(&handle);
        assert!(before.starts_with(b"k8s:enc:aescbc:v1:key1:"));
        write(&f, CONFIG_B);
        assert_eq!(c.process_work_item(), Ok(true));
        let after = stored_prefix(&handle);
        assert!(after.starts_with(b"k8s:enc:aescbc:v1:key2:"), "{after:?}");
        assert_eq!(m.reloads("success", "id-1"), 1);
        // The new content is now the baseline: the next pass is a no-op.
        assert_eq!(c.process_work_item(), Ok(false));
    }

    #[tokio::test]
    async fn run_stops_when_server_stops() {
        use kubernetes_rs_middleware::lifecycle::LifecycleSignal;
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(CONFIG_A.as_bytes()).unwrap();
        let (c, _handle, _m) = controller(&f);
        let stop = LifecycleSignal::new("Stop");
        let task = tokio::spawn(c.run(Duration::from_secs(3600), stop.clone()));
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!task.is_finished());
        stop.signal();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("controller must stop on shutdown")
            .unwrap();
    }

    #[test]
    fn last_config_info_hash_label_is_not_rehashed() {
        let m = Metrics::new();
        let reg = prometheus::Registry::new();
        m.register_with(&reg);
        let file_hash = format!("sha256:{}", "ab".repeat(32));
        m.record_last_config_info("id-1", &file_hash);
        let fams = reg.gather();
        let fam = fams
            .iter()
            .find(|f| f.name() == "apiserver_encryption_config_controller_last_config_info")
            .expect("metric exported");
        let labels: std::collections::HashMap<_, _> = fam.get_metric()[0]
            .get_label()
            .iter()
            .map(|l| (l.name().to_string(), l.value().to_string()))
            .collect();
        assert_eq!(labels["hash"], file_hash);
        assert_eq!(labels["apiserver_id_hash"], metrics::get_hash("id-1"));
    }

    #[test]
    fn same_config_is_a_no_op() {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(CONFIG_A.as_bytes()).unwrap();
        let (mut c, handle, m) = controller(&f);
        let before = stored_prefix(&handle);
        assert_eq!(c.process_work_item(), Ok(false));
        assert_eq!(stored_prefix(&handle), before);
        assert_eq!(m.reloads("failure", "id-1"), 0);
        assert_eq!(m.reloads("success", "id-1"), 0);
    }

    #[test]
    fn hash_error_keeps_previous_config() {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(CONFIG_A.as_bytes()).unwrap();
        let (mut c, handle, m) = controller(&f);
        let before = stored_prefix(&handle);
        c.get_encryption_config_hash = Box::new(|_| Err("hash failed".into()));
        assert_eq!(c.process_work_item(), Err("hash failed".to_string()));
        assert_eq!(stored_prefix(&handle), before);
        assert_eq!(m.reloads("failure", "id-1"), 1);
    }

    #[test]
    fn missing_file_is_a_failure_not_a_panic() {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(CONFIG_A.as_bytes()).unwrap();
        let (mut c, _handle, _m) = controller(&f);
        c.file_path = "/nonexistent/enc.yaml".into();
        assert!(c.process_work_item().is_err());
    }
}

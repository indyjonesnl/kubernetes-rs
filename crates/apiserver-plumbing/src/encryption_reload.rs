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
//! A poll of `EncryptionConfigFileChangePollDuration` (1m) drives a one-key
//! rate limiting workqueue; the controller is started by a post-start hook.
//!
//! A new configuration is used only once its KMS plugins are healthy
//! (`validateNewTransformersHealth`); it then swaps the transformer set in the
//! [`TransformerHandle`] and the providers of the `kms-providers` health check
//! (`DynamicTransformers.Set`). The replaced transformers close themselves when
//! their last request is done.

use std::sync::Arc;
use std::time::{Duration, Instant as StdInstant};

use kubernetes_rs_storage::transform::TransformerHandle;
use tokio::time::Instant;
use tracing::{error, info};

use crate::encryption_config::{
    get_encryption_config_hash, load_encryption_config, LoadedEncryptionConfiguration,
};
use crate::encryption_config_metrics::{self as metrics, Metrics};
use crate::encryption_kms::{check_providers, install_health_check};
use crate::post_start_hooks::{spawn_starting_hook_with, PostStartHooks};
use crate::registry::workqueue::ControllerRateLimiter;

/// `EncryptionConfigFileChangePollDuration` (controller.go:42).
pub const FILE_CHANGE_POLL_DURATION: Duration = Duration::from_secs(60);

/// `workqueueKey` (controller.go:39).
const WORKQUEUE_KEY: &str = "key";
/// `minKMSPluginCloseGracePeriod`.
const MIN_KMS_PLUGIN_CLOSE_GRACE_PERIOD: Duration = Duration::from_secs(10);

type HashFn = dyn Fn(&str) -> Result<String, String> + Send + Sync;
type LoadFn = dyn Fn(&str) -> Result<LoadedEncryptionConfiguration, String> + Send + Sync;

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
    min_close_grace_period: Duration,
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
            load_encryption_config: {
                let api_server_id = api_server_id.to_string();
                Box::new(move |path| load_encryption_config(path, true, &api_server_id))
            },
            min_close_grace_period: MIN_KMS_PLUGIN_CLOSE_GRACE_PERIOD,
        }
    }

    /// Records into `metrics` instead of the process-global set.
    pub fn with_metrics(mut self, metrics: Arc<Metrics>) -> Self {
        self.metrics = metrics;
        self
    }

    /// `processEncryptionConfig`: the new configuration when the file content
    /// differs from the last loaded one.
    fn process_encryption_config(&self) -> Result<Option<LoadedEncryptionConfiguration>, String> {
        let content_hash = (self.get_encryption_config_hash)(&self.file_path)?;

        // Do nothing if the content is the same.
        if content_hash == self.last_loaded_encryption_config_hash {
            return Ok(None);
        }

        let loaded = (self.load_encryption_config)(&self.file_path)?;

        // Check again to avoid TOCTOU.
        if loaded.content_hash == self.last_loaded_encryption_config_hash {
            return Ok(None);
        }
        Ok(Some(loaded))
    }

    /// `validateNewTransformersHealth`: poll the new KMS plugins until they are
    /// healthy, for at most the close grace period.
    fn validate_new_transformers_health(
        &self,
        loaded: &LoadedEncryptionConfiguration,
    ) -> Result<(), String> {
        let timeout = loaded
            .kms_close_grace_period
            .max(self.min_close_grace_period);
        let start = StdInstant::now();
        loop {
            let Err(e) = check_providers(&loaded.kms_probes) else {
                return Ok(());
            };
            if start.elapsed() >= timeout {
                return Err(format!(
                    "health check for new transformers failed, polling error context deadline exceeded: {e}"
                ));
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// `processWorkItem`. `Ok(true)` when the transformers were replaced; an
    /// `Err` keeps the previous transformers and is the "rate limited re-add"
    /// case upstream. Blocks while KMS plugins are called.
    pub fn process_work_item(&mut self) -> Result<bool, String> {
        let result = self.process_encryption_config().and_then(|loaded| {
            let Some(loaded) = loaded else {
                return Ok(None);
            };
            self.validate_new_transformers_health(&loaded)?;
            Ok(Some(loaded))
        });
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
            Ok(Some(loaded)) => {
                // `dynamicTransformers.Set`.
                self.dynamic_transformers.set(Arc::new(loaded.transformers));
                install_health_check(loaded.kms_probes, loaded.kms_combined_check);
                self.last_loaded_encryption_config_hash = loaded.content_hash.clone();
                info!("Loaded new encryption config content ({})", self.name);
                self.metrics
                    .record_success(&self.api_server_id, &loaded.content_hash);
                Ok(true)
            }
        }
    }

    /// `Run`: `wait.PollUntilContextCancel(.., immediate)` adds the one key to
    /// the workqueue every `poll`; a failed item is re-added through
    /// `AddRateLimited`, so it is also processed after the rate limiter's
    /// delay. As upstream, the key is never forgotten, so the backoff grows
    /// over the process lifetime. Blocks until `stop` is signaled.
    pub async fn run(
        mut self,
        poll: Duration,
        stop: kubernetes_rs_middleware::lifecycle::LifecycleSignal,
    ) {
        info!("Starting controller {}", self.name);
        // `workqueue.DefaultTypedControllerRateLimiter`.
        let mut rate_limiter = ControllerRateLimiter::new();
        // The pending rate limited add; the delaying queue keeps the earliest
        // time of a key that is added again.
        let mut retry_at: Option<Instant> = None;
        let mut ticker = tokio::time::interval(poll);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                biased;
                _ = stop.signaled() => break,
                _ = async { tokio::time::sleep_until(retry_at.unwrap()).await },
                    if retry_at.is_some() => retry_at = None,
                _ = ticker.tick() => {}
            }
            // KMS calls and the health poll block.
            let processed = tokio::task::spawn_blocking(move || {
                let failed = self.process_work_item().is_err();
                (self, failed)
            })
            .await;
            let failed;
            (self, failed) = match processed {
                Ok(processed) => processed,
                Err(e) => {
                    error!("encryption config reload controller stopped: {e}");
                    return;
                }
            };
            if failed {
                let now = Instant::now();
                let at = now + rate_limiter.when_at(WORKQUEUE_KEY, now);
                retry_at = Some(retry_at.map_or(at, |pending| pending.min(at)));
            }
        }
        info!("Shutting down controller {}", self.name);
    }
}

/// `maybeApplyResourceTransformers` (etcd.go:292-335): the transformers of
/// `--encryption-provider-config` and, with automatic reload, the controller
/// that swaps them (start it with [`register_post_start_hook`]). Installs the
/// KMS health checks when KMS plugins or automatic reload are
/// configured. A bad file stops startup.
pub fn load_transformers(
    path: &str,
    automatic_reload: bool,
) -> anyhow::Result<(TransformerHandle, Option<DynamicEncryptionConfigContent>)> {
    let api_server_id = std::env::var("HOSTNAME").unwrap_or_default();
    let loaded = load_encryption_config(path, automatic_reload, &api_server_id)
        .map_err(|e| anyhow::anyhow!("--encryption-provider-config: {e}"))?;
    info!("Encryption at rest configured from {path}");
    let handle = TransformerHandle::new(Arc::new(loaded.transformers));
    // With reload the check is there even without a plugin: a later
    // configuration may add one.
    if automatic_reload || !loaded.kms_probes.is_empty() {
        install_health_check(loaded.kms_probes, loaded.kms_combined_check);
    }
    let hash = loaded.content_hash;
    let controller = automatic_reload.then(|| {
        metrics::record_encryption_config_last_config_info(&api_server_id, &hash);
        DynamicEncryptionConfigContent::new(
            "encryption-provider-config-automatic-reload-controller",
            path,
            handle.clone(),
            &hash,
            &api_server_id,
        )
    });
    Ok((handle, controller))
}

/// The `PostStartHook` of `maybeApplyResourceTransformers` (etcd.go).
pub const AUTOMATIC_RELOAD_HOOK: &str = "start-encryption-provider-config-automatic-reload";

/// Register [`AUTOMATIC_RELOAD_HOOK`], which starts `controller` and returns.
pub fn register_post_start_hook(
    registry: &PostStartHooks,
    controller: DynamicEncryptionConfigContent,
    stop: kubernetes_rs_middleware::lifecycle::LifecycleSignal,
) {
    spawn_starting_hook_with(registry, AUTOMATIC_RELOAD_HOOK, move || {
        tokio::spawn(controller.run(FILE_CHANGE_POLL_DURATION, stop));
    });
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
        let loaded = load_encryption_config(&path, true, "id-1").unwrap();
        let hash = loaded.content_hash;
        let handle = TransformerHandle::new(Arc::new(loaded.transformers));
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

    /// `validateNewTransformersHealth`: a plugin that stays down keeps the old
    /// transformers.
    #[test]
    fn a_new_config_with_an_unhealthy_kms_plugin_is_not_applied() {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(CONFIG_A.as_bytes()).unwrap();
        let (mut c, handle, m) = controller(&f);
        c.min_close_grace_period = Duration::from_millis(200);
        write(&f, "apiVersion: apiserver.config.k8s.io/v1\nkind: EncryptionConfiguration\nresources:\n- resources: [secrets]\n  providers:\n  - kms:\n      apiVersion: v2\n      name: down\n      endpoint: unix:///@kubernetes-rs-no-such-plugin\n      timeout: 50ms\n");
        let error = c.process_work_item().unwrap_err();
        assert!(
            error.starts_with("health check for new transformers failed, polling error context deadline exceeded: kms-provider-0: "),
            "{error}"
        );
        assert!(stored_prefix(&handle).starts_with(b"k8s:enc:aescbc:v1:key1:"));
        assert_eq!(m.reloads("failure", "id-1"), 1);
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

    /// `AddRateLimited`: 5ms doubling, with no wait for the next poll.
    #[tokio::test(start_paused = true)]
    async fn a_failed_item_is_retried_through_the_rate_limiter() {
        use kubernetes_rs_middleware::lifecycle::LifecycleSignal;
        use std::sync::atomic::{AtomicUsize, Ordering};
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(CONFIG_A.as_bytes()).unwrap();
        let (mut c, _handle, _m) = controller(&f);
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        c.get_encryption_config_hash = Box::new(move |_| {
            seen.fetch_add(1, Ordering::SeqCst);
            Err("hash failed".into())
        });
        let stop = LifecycleSignal::new("Stop");
        let task = tokio::spawn(c.run(Duration::from_secs(3600), stop.clone()));
        // At 0, 5, 15, 35 and 75ms.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 5);
        stop.signal();
        task.await.unwrap();
    }

    /// The controller starts from its post-start hook (etcd.go).
    #[tokio::test]
    async fn starts_from_a_post_start_hook() {
        use kubernetes_rs_middleware::lifecycle::LifecycleSignal;
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(CONFIG_A.as_bytes()).unwrap();
        let (c, _handle, _m) = controller(&f);
        let registry = PostStartHooks::new();
        let stop = LifecycleSignal::new("Stop");
        register_post_start_hook(&registry, c, stop.clone());
        tokio::time::timeout(Duration::from_secs(5), async {
            while registry.check(AUTOMATIC_RELOAD_HOOK) != Some(Ok(())) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("hook finishes");
        stop.signal();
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

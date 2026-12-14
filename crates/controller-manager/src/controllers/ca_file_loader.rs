//! Dynamic cert/key file content for the CSR signers' CA.
//!
//! Port of `DynamicCertKeyPairContent`
//! (staging/src/k8s.io/apiserver/pkg/server/dynamiccertificates/dynamic_serving_content.go),
//! which `newCAProvider` (pkg/controller/certificates/signer/ca_provider.go:30-35)
//! uses via `NewDynamicServingContentFromFiles("csr-controller", caFile, caKeyFile)`
//! and `CSRSigningController.Run` runs (signer.go:104-109).
//!
//! The pair is loaded once at construction (a failure there aborts startup);
//! [`CaFileLoader::run`] then watches both files (inotify where upstream uses
//! fsnotify) and reloads on any change. A failed reload (missing or empty file,
//! key not matching the certificate, e.g. one file of a rotation written before
//! the other) keeps the previous content and is retried with the exponential
//! backoff of the upstream work queue (5ms doubling to 1000s,
//! `DefaultTypedControllerRateLimiter`'s item limiter); the next event of the
//! other file reloads it. If the watch itself fails it is restarted after a
//! minute (`wait.Until(..., time.Minute, ...)`). No polling otherwise: an idle
//! CA costs one inotify instance.

use std::sync::{Arc, RwLock};
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use futures::StreamExt;
use inotify::{EventMask, Inotify, WatchDescriptor, WatchMask};
use tracing::{error, info};

/// `wait.Until(watchCertKeyFile, time.Minute, ...)` in `Run`.
const WATCH_RESTART_DELAY: Duration = Duration::from_secs(60);
/// `workqueue.DefaultTypedControllerRateLimiter` item limiter: base delay.
const RETRY_BASE: Duration = Duration::from_millis(5);
/// ... and max delay.
const RETRY_MAX: Duration = Duration::from_secs(1000);

pub struct CaFileLoader {
    /// `name`: `csr-controller::<certFile>::<keyFile>`.
    name: String,
    cert_file: String,
    key_file: String,
    /// `certKeyPair`: the last successfully read cert and key bytes.
    content: RwLock<(Vec<u8>, Vec<u8>)>,
}

impl CaFileLoader {
    /// `NewDynamicServingContentFromFiles`: loads the pair once; an empty
    /// filename, an unreadable or empty file, or a key that does not match the
    /// certificate is an error.
    pub fn new(purpose: &str, cert_file: &str, key_file: &str) -> Result<Arc<Self>> {
        if cert_file.is_empty() || key_file.is_empty() {
            return Err(anyhow!("missing filename for serving cert"));
        }
        let loader = Arc::new(Self {
            name: format!("{purpose}::{cert_file}::{key_file}"),
            cert_file: cert_file.to_string(),
            key_file: key_file.to_string(),
            content: RwLock::new((Vec::new(), Vec::new())),
        });
        loader.load_cert_key_pair()?;
        Ok(loader)
    }

    /// `Name`.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// `CurrentCertKeyContent`.
    pub fn current_cert_key_content(&self) -> (Vec<u8>, Vec<u8>) {
        self.content.read().unwrap().clone()
    }

    /// `loadCertKeyPair`: determine the next set of content for the files.
    pub fn load_cert_key_pair(&self) -> Result<()> {
        let cert =
            std::fs::read(&self.cert_file).with_context(|| format!("open {}", self.cert_file))?;
        let key =
            std::fs::read(&self.key_file).with_context(|| format!("open {}", self.key_file))?;
        if cert.is_empty() || key.is_empty() {
            return Err(anyhow!("missing content for serving cert {:?}", self.name));
        }
        // Ensure that the key matches the cert and both are valid (`tls.X509KeyPair`).
        super::cert_authority::validate_x509_key_pair(&cert, &key)?;

        let mut current = self.content.write().unwrap();
        if current.0 == cert && current.1 == key {
            return Ok(());
        }
        *current = (cert, key);
        info!(name = %self.name, "Loaded a new cert/key pair");
        Ok(())
    }

    /// `Run`: watch the files until the task is aborted.
    pub async fn run(self: Arc<Self>) {
        info!(name = %self.name, "Starting controller");
        loop {
            if let Err(e) = self.watch_cert_key_file().await {
                error!("Failed to watch cert and key file, will retry later: {e:#}");
            }
            tokio::time::sleep(WATCH_RESTART_DELAY).await;
        }
    }

    fn watch_mask() -> WatchMask {
        // The fsnotify event mask for a file (as the apiserver-core port).
        WatchMask::MOVED_TO
            | WatchMask::MOVED_FROM
            | WatchMask::CREATE
            | WatchMask::ATTRIB
            | WatchMask::MODIFY
            | WatchMask::MOVE_SELF
            | WatchMask::DELETE
            | WatchMask::DELETE_SELF
    }

    /// `processNextWorkItem`'s sync, with its rate-limited requeue on error.
    fn sync(&self, failures: &mut u32) -> Option<Duration> {
        match self.load_cert_key_pair() {
            Ok(()) => {
                *failures = 0;
                None
            }
            Err(e) => {
                error!("{} failed with : {e:#}", self.name);
                let delay = RETRY_BASE
                    .saturating_mul(1u32.checked_shl(*failures).unwrap_or(u32::MAX))
                    .min(RETRY_MAX);
                *failures = failures.saturating_add(1);
                Some(delay)
            }
        }
    }

    /// `watchCertKeyFile`.
    async fn watch_cert_key_file(&self) -> Result<()> {
        let mut failures = 0u32;
        // Check now so the content is checked periodically even if the watch fails.
        let mut retry;
        // (the first sync's retry is superseded by the one after the watch is up)
        self.sync(&mut failures);

        let inotify =
            Inotify::init().map_err(|e| anyhow!("error creating fsnotify watcher: {e}"))?;
        let mut watches = inotify.watches();
        let mut watched: Vec<(WatchDescriptor, String)> = Vec::with_capacity(2);
        for file in [&self.cert_file, &self.key_file] {
            let wd = watches
                .add(file, Self::watch_mask())
                .map_err(|e| anyhow!("error adding watch for file {file}: {e}"))?;
            watched.push((wd, file.clone()));
        }
        // Check again in case the file was updated before the watch started.
        retry = self.sync(&mut failures);

        let mut events = inotify.into_event_stream(vec![0u8; 4096])?;
        loop {
            let event = match retry {
                Some(delay) => tokio::select! {
                    ev = events.next() => ev,
                    _ = tokio::time::sleep(delay) => {
                        retry = self.sync(&mut failures);
                        continue;
                    }
                },
                None => events.next().await,
            };
            let Some(event) = event else {
                return Ok(());
            };
            let event = event.map_err(|e| anyhow!("received fsnotify error: {e}"))?;
            // `handleWatchEvent`: a removed or renamed file lost its watch;
            // add it again (before the reload, so no event is missed).
            let rewatch = event
                .mask
                .intersects(EventMask::DELETE_SELF | EventMask::MOVE_SELF);
            if rewatch {
                if let Some(entry) = watched.iter_mut().find(|(wd, _)| *wd == event.wd) {
                    let _ = watches.remove(entry.0.clone());
                    entry.0 = watches
                        .add(&entry.1, Self::watch_mask())
                        .map_err(|e| anyhow!("error adding watch for file {}: {e}", entry.1))?;
                }
            }
            retry = self.sync(&mut failures);
        }
    }
}

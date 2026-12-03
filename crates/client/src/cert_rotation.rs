//! Client certificate rotation detection.
//!
//! Port of `dynamicClientCert` (`staging/src/k8s.io/client-go/transport/cert_rotation.go`):
//! `loadClientCert`, `certsEqual` and `run` (re-check every
//! `CertCallbackRefreshDuration`, retrying a failed load with backoff).
//!
//! Slice 1: the reload/compare/poll controller. Upstream's reaction to a
//! rotation is `connDialer.CloseAll()`, which here is the caller-supplied
//! `on_rotation` hook; wiring it to rebuild [`crate::http::ApiClient`]'s HTTP
//! connections with the new identity is a follow-up, because the client's
//! `reqwest::Client` identity is fixed at construction.

use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;

use anyhow::{Context, Result};

/// `CertCallbackRefreshDuration` (cert_rotation.go:37).
pub const CERT_CALLBACK_REFRESH_DURATION: Duration = Duration::from_secs(5 * 60);

/// The PEM cert chain and private key (`tls.Certificate`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CertKeyPair {
    pub cert_pem: Vec<u8>,
    pub key_pem: Vec<u8>,
}

/// The `reloadFunc` that re-reads a cert/key file pair (`tls.LoadX509KeyPair`).
pub fn file_reloader(
    cert_file: impl Into<PathBuf>,
    key_file: impl Into<PathBuf>,
) -> impl Fn() -> Result<CertKeyPair> {
    let (c, k) = (cert_file.into(), key_file.into());
    move || {
        let read = |p: &Path| std::fs::read(p).with_context(|| format!("reading {}", p.display()));
        Ok(CertKeyPair {
            cert_pem: read(&c)?,
            key_pem: read(&k)?,
        })
    }
}

/// `dynamicClientCert`.
pub struct ClientCertRotator<R> {
    reload: R,
    current: Mutex<Option<CertKeyPair>>,
}

impl<R: Fn() -> Result<CertKeyPair>> ClientCertRotator<R> {
    pub fn new(reload: R) -> Self {
        Self {
            reload,
            current: Mutex::new(None),
        }
    }

    /// `loadClientCert`: reload, and report whether this replaced a previously
    /// loaded certificate. "The first certificate requested is not a rotation
    /// that is worth closing connections for" (cert_rotation.go:79-82).
    pub fn load_client_cert(&self) -> Result<(CertKeyPair, bool)> {
        let cert = (self.reload)()?;
        let mut cur = self.current.lock().unwrap_or_else(|p| p.into_inner());
        match cur.as_ref() {
            Some(have) if *have == cert => Ok((cert, false)),
            Some(_) => {
                *cur = Some(cert.clone());
                Ok((cert, true))
            }
            None => {
                *cur = Some(cert.clone());
                Ok((cert, false))
            }
        }
    }

    /// The certificate currently in use, if one was loaded.
    pub fn current(&self) -> Option<CertKeyPair> {
        self.current
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// `run`: load immediately and then every `refresh`, calling `on_rotation`
    /// with the new certificate when it changed. A failed load is logged and
    /// retried after `retry_delay` (the rate-limited queue's backoff, here a
    /// fixed delay). Runs until the future is dropped.
    pub async fn run(
        &self,
        refresh: Duration,
        retry_delay: Duration,
        mut on_rotation: impl FnMut(&CertKeyPair),
    ) {
        loop {
            let wait = match self.load_client_cert() {
                Ok((cert, rotated)) => {
                    if rotated {
                        tracing::info!(
                            "Certificate rotation detected, shutting down client connections to start using new credentials"
                        );
                        on_rotation(&cert);
                    }
                    refresh
                }
                Err(e) => {
                    tracing::error!("Loading client cert failed: {e:#}");
                    retry_delay
                }
            };
            tokio::time::sleep(wait).await;
        }
    }
}

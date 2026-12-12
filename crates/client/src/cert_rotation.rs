//! Client certificate rotation detection.
//!
//! Port of `dynamicClientCert` (`staging/src/k8s.io/client-go/transport/cert_rotation.go`):
//! `loadClientCert`, `certsEqual` and `run` (re-check every
//! `CertCallbackRefreshDuration`, retrying a failed load with the workqueue's per-item exponential backoff).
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

/// `tls.Certificate`: the PEM cert chain and private key, parsed and checked
/// at construction like `tls.X509KeyPair`. Equality is `certsEqual`
/// (cert_rotation.go:100-123): the certificate DER chain and the parsed private
/// key are compared, never the PEM text, so re-encoded identical material is not
/// a rotation. (`SignedCertificateTimestamps` and `OCSPStaple` are always empty
/// for a pair read from files, as with `tls.LoadX509KeyPair`.) Go's
/// `reflect.DeepEqual` of the parsed `PrivateKey` is encoding-independent (the
/// same key as PKCS#1, SEC1 or PKCS#8 is equal), so the key is compared by its
/// canonical identity: the SubjectPublicKeyInfo of the parsed key, which is
/// determined by the key and not by how it was serialised.
#[derive(Clone)]
pub struct CertKeyPair {
    cert_pem: Vec<u8>,
    key_pem: Vec<u8>,
    chain_der: Vec<Vec<u8>>,
    /// Canonical identity of the parsed private key (its SPKI DER).
    key_id: Vec<u8>,
}

impl CertKeyPair {
    /// `tls.X509KeyPair(certPEMBlock, keyPEMBlock)`: parse the certificate
    /// chain and the private key, and require that the key belongs to the
    /// leaf certificate.
    pub fn new(cert_pem: Vec<u8>, key_pem: Vec<u8>) -> Result<Self, String> {
        let certs = rustls_pemfile::certs(&mut cert_pem.as_slice())
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| e.to_string())?;
        if certs.is_empty() {
            return Err("tls: failed to find any PEM data in certificate input".into());
        }
        let key = rustls_pemfile::private_key(&mut key_pem.as_slice())
            .map_err(|e| e.to_string())?
            .ok_or_else(|| "tls: failed to find any PEM data in key input".to_string())?;
        let signer = rustls::crypto::aws_lc_rs::sign::any_supported_type(&key)
            .map_err(|e| format!("tls: failed to parse private key: {e}"))?;
        let key_id = signer
            .public_key()
            .map(|spki| spki.as_ref().to_vec())
            .unwrap_or_else(|| key.secret_der().to_vec());
        // X509KeyPair also rejects a key that does not match the certificate.
        rustls::sign::CertifiedKey::new(certs.clone(), signer)
            .keys_match()
            .map_err(|_| "tls: private key does not match public key".to_string())?;
        Ok(Self {
            chain_der: certs.iter().map(|c| c.as_ref().to_vec()).collect(),
            key_id,
            cert_pem,
            key_pem,
        })
    }

    pub fn cert_pem(&self) -> &[u8] {
        &self.cert_pem
    }

    pub fn key_pem(&self) -> &[u8] {
        &self.key_pem
    }
}

/// `certsEqual`.
impl PartialEq for CertKeyPair {
    fn eq(&self, other: &Self) -> bool {
        self.chain_der == other.chain_der && self.key_id == other.key_id
    }
}

impl Eq for CertKeyPair {}

/// The private key is never printed.
impl std::fmt::Debug for CertKeyPair {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CertKeyPair")
            .field("certificates", &self.chain_der.len())
            .field("key", &"<redacted>")
            .finish()
    }
}

/// The `reloadFunc` that re-reads a cert/key file pair (`tls.LoadX509KeyPair`):
/// read both files, parse them and check that they match.
pub fn file_reloader(
    cert_file: impl Into<PathBuf>,
    key_file: impl Into<PathBuf>,
) -> impl Fn() -> Result<CertKeyPair> {
    let (c, k) = (cert_file.into(), key_file.into());
    move || {
        let read = |p: &Path| std::fs::read(p).with_context(|| format!("reading {}", p.display()));
        CertKeyPair::new(read(&c)?, read(&k)?)
            .map_err(|e| anyhow::anyhow!("loading client cert/key pair: {e}"))
    }
}

/// `NewTypedItemExponentialFailureRateLimiter[string](5*time.Millisecond,
/// 1000*time.Second)` for the single work item, the per-item half of
/// `DefaultTypedControllerRateLimiter` (workqueue/default_rate_limiters.go:50-56).
/// The other half (a 10 qps / 100 burst bucket across items) cannot bind for
/// one item whose delay doubles on every failure, so it is not modelled.
struct ItemBackoff {
    failures: u32,
}

impl ItemBackoff {
    const BASE: Duration = Duration::from_millis(5);
    const MAX: Duration = Duration::from_secs(1000);

    /// `When`: base * 2^failures, capped; counts the failure.
    fn when(&mut self) -> Duration {
        let backoff = Self::BASE.as_nanos() as f64 * 2f64.powi(self.failures.min(1024) as i32);
        self.failures = self.failures.saturating_add(1);
        if backoff > i64::MAX as f64 {
            return Self::MAX;
        }
        Duration::from_nanos(backoff as u64).min(Self::MAX)
    }

    /// `Forget`.
    fn forget(&mut self) {
        self.failures = 0;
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

    /// `run`: load immediately and then every `refresh`
    /// (`wait.PollImmediateUntil(CertCallbackRefreshDuration, ...)` adds the work
    /// item), calling `on_rotation` with the new certificate when it changed.
    /// A failed load is logged and re-queued with the per-item exponential
    /// backoff of `AddRateLimited` (`processNextWorkItem`); a success resets it
    /// (`Forget`). A poll tick while a retry is pending loads at once (the queue
    /// dedups the key) and leaves that retry scheduled; a later failure never
    /// pushes a pending retry out (`delayingType.insert`). Runs until the future is dropped.
    pub async fn run(&self, refresh: Duration, mut on_rotation: impl FnMut(&CertKeyPair)) {
        let mut backoff = ItemBackoff { failures: 0 };
        let mut next_tick = tokio::time::Instant::now();
        // The delaying queue's waiting entry for the work item: a pending
        // `AddRateLimited`. It survives a poll-triggered attempt and is only
        // consumed when its own deadline passes (`waitingLoop` pops it and
        // re-adds the key, delaying_queue.go:298-307).
        let mut retry_at: Option<tokio::time::Instant> = None;
        loop {
            let due = retry_at.map_or(next_tick, |r| r.min(next_tick));
            tokio::time::sleep_until(due).await;
            let now = tokio::time::Instant::now();
            if now >= next_tick {
                next_tick += refresh;
            }
            if retry_at.is_some_and(|r| r <= now) {
                retry_at = None;
            }
            match self.load_client_cert() {
                Ok((cert, rotated)) => {
                    backoff.forget();
                    if rotated {
                        tracing::info!(
                            "Certificate rotation detected, shutting down client connections to start using new credentials"
                        );
                        on_rotation(&cert);
                    }
                }
                Err(e) => {
                    tracing::error!("Loading client cert failed: {e:#}");
                    // `AddRateLimited` -> `AddAfter` -> `insert`: an entry already
                    // waiting keeps the EARLIER deadline (delaying_queue.go:355-369).
                    let new = now + backoff.when();
                    retry_at = Some(retry_at.map_or(new, |old| old.min(new)));
                }
            }
        }
    }
}

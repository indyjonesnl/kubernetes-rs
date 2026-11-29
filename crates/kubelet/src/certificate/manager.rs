//! Certificate manager state: port of the decision logic of
//! `client-go/util/certificate/certificate_manager.go` (`manager`):
//! `certSatisfiesTemplateLocked` (:643), `nextRotationDeadline` (:697),
//! `jitteryDuration` (:723), `updateCached` (:733), `updateServerError`
//! (:746), `Current`/`ServerHealthy` (:383-400), the usage sets
//! (`kubeletClient*Usages*`, `DefaultKubeletClientGetUsages` :108) and
//! `certificateWaitTimeout` (:48). The rotation loop and CSR submission
//! (`run`, `rotateCerts`) build on this state and are separate work.

use std::collections::BTreeSet;
use std::net::IpAddr;
use std::sync::RwLock;
use std::time::Duration;

use chrono::{DateTime, Utc};
use kubernetes_rs_common::resources::KeyUsage;
use rand::Rng;

/// `certificateWaitTimeout` (certificate_manager.go:48).
pub const CERTIFICATE_WAIT_TIMEOUT: Duration = Duration::from_secs(15 * 60);

/// `kubeletClientUsagesWithEncipherment` (certificate_manager.go:94-101).
pub fn kubelet_client_usages_with_encipherment() -> Vec<KeyUsage> {
    vec![
        KeyUsage::DigitalSignature,
        KeyUsage::KeyEncipherment,
        KeyUsage::ClientAuth,
    ]
}

/// `kubeletClientUsagesNoEncipherment` (certificate_manager.go:103-111).
pub fn kubelet_client_usages_no_encipherment() -> Vec<KeyUsage> {
    vec![KeyUsage::DigitalSignature, KeyUsage::ClientAuth]
}

/// Key algorithm of the private key a CSR is made for, which picks the
/// usages (`DefaultKubeletClientGetUsages`, certificate_manager.go:108-115).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrivateKeyKind {
    Rsa,
    Ecdsa,
}

/// `DefaultKubeletClientGetUsages`: RSA keys can encipher, others cannot.
pub fn default_kubelet_client_get_usages(key: PrivateKeyKind) -> Vec<KeyUsage> {
    match key {
        PrivateKeyKind::Rsa => kubelet_client_usages_with_encipherment(),
        PrivateKeyKind::Ecdsa => kubelet_client_usages_no_encipherment(),
    }
}

/// The fields of `x509.CertificateRequest` that `certSatisfiesTemplate`
/// compares (`Subject.CommonName`, `DNSNames`, `IPAddresses`,
/// `Subject.Organization`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CertTemplate {
    pub common_name: String,
    pub dns_names: Vec<String>,
    pub ip_addresses: Vec<IpAddr>,
    pub organization: Vec<String>,
}

/// The leaf fields the manager reads from `tls.Certificate.Leaf`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CertLeaf {
    pub common_name: String,
    pub dns_names: Vec<String>,
    pub ip_addresses: Vec<IpAddr>,
    pub organization: Vec<String>,
    pub not_before: DateTime<Utc>,
    pub not_after: DateTime<Utc>,
}

/// How the server answered a CSR request, as `updateServerError` classifies
/// the error with `apierrors.Is*`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerError {
    /// `IsUnauthorized`.
    Unauthorized,
    /// `IsUnexpectedServerError`: a proxy or load balancer problem.
    UnexpectedServerResponse,
    /// `IsNotFound`.
    NotFound,
    /// `IsForbidden`.
    Forbidden,
    /// Anything else.
    Other,
}

struct CertState {
    cert: Option<CertLeaf>,
    server_health: bool,
}

/// The cached certificate, template and rotation flags of `manager`.
pub struct CertManagerState {
    state: RwLock<CertState>,
    template: RwLock<Option<CertTemplate>>,
    /// `forceRotation`: next deadline is now (certificate_manager.go:698-702).
    force_rotation: std::sync::atomic::AtomicBool,
    jittery_duration: fn(f64) -> Duration,
}

/// `wait.Jitter(duration, 0.2) - totalDuration*0.3`: rotation at 70-90% of
/// the lifetime (certificate_manager.go:723-726).
pub fn jittery_duration(total: f64) -> Duration {
    let jitter = rand::rng().random::<f64>();
    let d = total + jitter * 0.2 * total - total * 0.3;
    Duration::from_nanos(d.max(0.0) as u64)
}

impl Default for CertManagerState {
    fn default() -> Self {
        Self::new()
    }
}

impl CertManagerState {
    pub fn new() -> Self {
        Self {
            state: RwLock::new(CertState {
                cert: None,
                server_health: false,
            }),
            template: RwLock::new(None),
            force_rotation: std::sync::atomic::AtomicBool::new(false),
            jittery_duration,
        }
    }

    /// Replace the jitter (the test hook `jitteryDuration` is a variable
    /// upstream, certificate_manager.go:722).
    pub fn with_jittery_duration(mut self, f: fn(f64) -> Duration) -> Self {
        self.jittery_duration = f;
        self
    }

    pub fn set_template(&self, template: Option<CertTemplate>) {
        *self.template.write().unwrap() = template;
    }

    pub fn set_force_rotation(&self, force: bool) {
        self.force_rotation
            .store(force, std::sync::atomic::Ordering::SeqCst);
    }

    /// `Current` (:383): the cached certificate, if any.
    pub fn current(&self) -> Option<CertLeaf> {
        self.state.read().unwrap().cert.clone()
    }

    /// `ServerHealthy` (:395).
    pub fn server_healthy(&self) -> bool {
        self.state.read().unwrap().server_health
    }

    /// `updateCached` (:733): store the new certificate, assume the server
    /// healthy, return the old certificate.
    pub fn update_cached(&self, cert: CertLeaf) -> Option<CertLeaf> {
        let mut s = self.state.write().unwrap();
        s.server_health = true;
        s.cert.replace(cert)
    }

    /// `updateServerError` (:746): infer server health from the error.
    pub fn update_server_error(&self, err: ServerError) {
        let mut s = self.state.write().unwrap();
        s.server_health = match err {
            // SSL terminating proxies may report this instead of the master.
            ServerError::Unauthorized => true,
            // A proxy or load balancer problem, not the master.
            ServerError::UnexpectedServerResponse => false,
            ServerError::NotFound | ServerError::Forbidden => true,
            ServerError::Other => false,
        };
    }

    /// `certSatisfiesTemplateLocked` (:643): extra names or orgs in the
    /// certificate do not trigger a renewal; missing ones do.
    pub fn cert_satisfies_template(&self) -> bool {
        let s = self.state.read().unwrap();
        self.satisfies_locked(&s)
    }

    fn satisfies_locked(&self, s: &CertState) -> bool {
        let Some(cert) = &s.cert else {
            return false;
        };
        let template = self.template.read().unwrap();
        let Some(t) = template.as_ref() else {
            return true;
        };
        if t.common_name != cert.common_name {
            return false;
        }
        let missing = |want: &[String], have: &[String]| {
            let have: BTreeSet<_> = have.iter().collect();
            want.iter().any(|w| !have.contains(w))
        };
        if missing(&t.dns_names, &cert.dns_names) {
            return false;
        }
        let ips = |v: &[IpAddr]| v.iter().map(|i| i.to_string()).collect::<Vec<_>>();
        if missing(&ips(&t.ip_addresses), &ips(&cert.ip_addresses)) {
            return false;
        }
        !missing(&t.organization, &cert.organization)
    }

    /// `nextRotationDeadline` (:697): now when forced or when the
    /// certificate does not satisfy the template, otherwise `notBefore` plus
    /// the jittered 70-90% of the lifetime.
    pub fn next_rotation_deadline(&self, now: DateTime<Utc>) -> DateTime<Utc> {
        if self
            .force_rotation
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return now;
        }
        let s = self.state.read().unwrap();
        if !self.satisfies_locked(&s) {
            return now;
        }
        let cert = s.cert.as_ref().expect("satisfied implies a cert");
        let total = (cert.not_after - cert.not_before)
            .num_nanoseconds()
            .unwrap_or(i64::MAX) as f64;
        let d = (self.jittery_duration)(total);
        cert.not_before + chrono::Duration::from_std(d).unwrap_or_else(|_| chrono::Duration::zero())
    }
}

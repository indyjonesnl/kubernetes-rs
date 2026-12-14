//! A minimal X.509 certificate authority used by the CSR signing controller to
//! issue certificates for approved [`CertificateSigningRequest`]s.
//!
//! Mirrors the upstream kube-controller-manager signer
//! (`pkg/controller/certificates/signer` + `pkg/controller/certificates/authority`):
//! the signer parses the PKCS#10 request, builds an X.509 leaf whose Subject and
//! SANs come from the request, sets KeyUsage/ExtKeyUsage from the API
//! `spec.usages` (NOT the embedded CSR extensions — the API field is
//! authoritative upstream), and signs it with the cluster CA key, writing the
//! PEM into `status.certificate`.
//!
//! [`CertificateSigningRequest`]: kubernetes_rs_common::resources::CertificateSigningRequest

use super::ca_file_loader::CaFileLoader;
use anyhow::{anyhow, Context, Result};
use kubernetes_rs_common::resources::KeyUsage;
use rcgen::{
    Certificate, CertificateParams, CertificateSigningRequestParams, ExtendedKeyUsagePurpose, IsCa,
    KeyPair, KeyUsagePurpose,
};
use std::sync::{Arc, RwLock};

/// Default issued-certificate lifetime when a CSR does not request one, matching
/// upstream's 1-year default (`pkg/controller/certificates/signer`).
const DEFAULT_DURATION_SECS: i64 = 365 * 24 * 60 * 60;

/// Backdate applied to NotBefore. Upstream `signer.sign`
/// (`pkg/controller/certificates/signer/signer.go`): `Backdate: 5 * time.Minute`.
const BACKDATE_SECS: i64 = 5 * 60;
/// Certificates shorter than this do not backdate NotAfter. Upstream
/// `signer.sign`: `Short: 8 * time.Hour`.
pub const SHORT_SECS: i64 = 8 * 60 * 60;
/// Lower bound on a requested lifetime. Upstream `signer.duration`:
/// `const min = 10 * time.Minute`.
const MIN_DURATION_SECS: i64 = 10 * 60;

/// Port of upstream `signer.duration` (signer.go:219): the requested
/// `expirationSeconds` is honoured when between 10 minutes and `cert_ttl`
/// (`--cluster-signing-duration`), clamped otherwise; `None` yields `cert_ttl`.
pub fn signing_duration(expiration_seconds: Option<i32>, cert_ttl: i64) -> i64 {
    match expiration_seconds {
        None => cert_ttl,
        Some(s) => {
            let requested = i64::from(s);
            if requested > cert_ttl {
                cert_ttl
            } else if requested < MIN_DURATION_SECS {
                MIN_DURATION_SECS
            } else {
                requested
            }
        }
    }
}

/// Port of `PermissiveSigningPolicy.apply` validity logic
/// (`pkg/controller/certificates/authority/policies.go:68-96`). Returns
/// `(not_before, not_after)` as unix seconds. NotAfter is truncated to the
/// signer's NotAfter, and signing fails closed when the signer has expired.
pub fn signing_policy_window(now: i64, ttl: i64, signer_not_after: i64) -> Result<(i64, i64)> {
    let not_before = now - BACKDATE_SECS;
    let mut not_after = if ttl < SHORT_SECS {
        // short lived: do not backdate the end time
        now + ttl
    } else {
        now + ttl - BACKDATE_SECS
    };
    if not_after >= signer_not_after {
        not_after = signer_not_after;
    }
    if not_before >= signer_not_after {
        return Err(anyhow!(
            "the signer has expired: NotAfter={signer_not_after}"
        ));
    }
    if now >= signer_not_after {
        return Err(anyhow!(
            "refusing to sign a certificate that expired in the past: NotAfter={signer_not_after}"
        ));
    }
    Ok((not_before, not_after))
}

pub fn unix_to_dt(secs: i64) -> Result<time::OffsetDateTime> {
    time::OffsetDateTime::from_unix_timestamp(secs).map_err(|e| anyhow!("invalid timestamp: {e}"))
}

/// The parsed CA, one immutable snapshot of the files' content. Port of
/// `authority.CertificateAuthority` as `caProvider.setCA` builds it
/// (ca_provider.go:49-70): the raw PEM is kept so `current_ca` can tell when
/// the loader's content moved on.
struct CaMaterial {
    raw_cert: Vec<u8>,
    raw_key: Vec<u8>,
    /// Issuer reconstructed from the CA cert params + key. Only its
    /// distinguished name, key-identifier method and signing key feed into
    /// `signed_by`, so leaves carry the real CA's issuer DN and are signed by
    /// the real CA key — i.e. they chain to the on-disk CA certificate.
    issuer: Certificate,
    ca_key: KeyPair,
    /// The CA certificate's NotAfter; issued certs are truncated to it.
    ca_not_after: time::OffsetDateTime,
}

/// DER length prefix.
fn der_len(n: usize) -> Vec<u8> {
    if n < 0x80 {
        vec![n as u8]
    } else {
        let bytes: Vec<u8> = n
            .to_be_bytes()
            .into_iter()
            .skip_while(|b| *b == 0)
            .collect();
        let mut out = vec![0x80 | bytes.len() as u8];
        out.extend(bytes);
        out
    }
}

fn der_tlv(tag: u8, content: &[u8]) -> Vec<u8> {
    let mut out = vec![tag];
    out.extend(der_len(content.len()));
    out.extend_from_slice(content);
    out
}

/// Read one TLV at the start of `data`, returning (tag, content, rest).
fn read_tlv(data: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let (&tag, rest) = data.split_first()?;
    let (&first, rest) = rest.split_first()?;
    let (len, rest) = if first < 0x80 {
        (usize::from(first), rest)
    } else {
        let n = usize::from(first & 0x7f);
        if n == 0 || n > 4 || rest.len() < n {
            return None;
        }
        let len = rest[..n]
            .iter()
            .fold(0usize, |l, b| (l << 8) | usize::from(*b));
        (len, &rest[n..])
    };
    (rest.len() >= len).then(|| (tag, &rest[..len], &rest[len..]))
}

/// `keyutil.ParsePrivateKeyPEM` (client-go/util/keyutil/key.go): accepts PKCS#1
/// (`RSA PRIVATE KEY`), SEC1 (`EC PRIVATE KEY`) and PKCS#8 (`PRIVATE KEY`).
/// rcgen only reads PKCS#8, so the first two are wrapped into a PKCS#8
/// `PrivateKeyInfo` (RFC 5958) carrying the same key.
fn parse_private_key_pem(key_pem: &str) -> Result<KeyPair> {
    let Some(block) = pem::parse_many(key_pem)
        .map_err(|e| anyhow!("{e}"))?
        .into_iter()
        .find(|p| {
            matches!(
                p.tag(),
                "PRIVATE KEY" | "RSA PRIVATE KEY" | "EC PRIVATE KEY"
            )
        })
    else {
        return Err(anyhow!(
            "data does not contain a valid RSA or ECDSA private key"
        ));
    };
    let alg_id = match block.tag() {
        "PRIVATE KEY" => return KeyPair::from_pem(key_pem).map_err(|e| anyhow!("{e}")),
        // rsaEncryption (1.2.840.113549.1.1.1), NULL parameters
        "RSA PRIVATE KEY" => der_tlv(
            0x30,
            &[
                &[
                    0x06, 0x09, 0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x01,
                ][..],
                &[0x05, 0x00],
            ]
            .concat(),
        ),
        _ => {
            // ECPrivateKey: SEQUENCE { version, privateKey, [0] curve OID, [1] publicKey }
            let (_, seq, _) =
                read_tlv(block.contents()).ok_or_else(|| anyhow!("malformed EC private key"))?;
            let mut rest = seq;
            let mut curve = None;
            while let Some((tag, content, next)) = read_tlv(rest) {
                if tag == 0xa0 {
                    curve = read_tlv(content)
                        .filter(|(t, _, _)| *t == 0x06)
                        .map(|_| content);
                }
                rest = next;
            }
            let curve = curve.ok_or_else(|| anyhow!("EC private key without curve parameters"))?;
            // id-ecPublicKey (1.2.840.10045.2.1) + the curve OID
            der_tlv(
                0x30,
                &[
                    &[0x06, 0x07, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01][..],
                    curve,
                ]
                .concat(),
            )
        }
    };
    let pkcs8 = der_tlv(
        0x30,
        &[
            &[0x02, 0x01, 0x00][..],
            &alg_id,
            &der_tlv(0x04, block.contents()),
        ]
        .concat(),
    );
    KeyPair::try_from(pkcs8.as_slice()).map_err(|e| anyhow!("{e}"))
}

/// `setCA`'s parsing (ca_provider.go:44-70): exactly one certificate, and a
/// private key.
fn parse_material(name: &str, ca_cert_pem: &[u8], ca_key_pem: &[u8]) -> Result<CaMaterial> {
    let certs = pem::parse_many(ca_cert_pem)
        .map_err(|e| anyhow!("error reading CA cert file {name:?}: {e}"))?
        .into_iter()
        .filter(|p| p.tag() == "CERTIFICATE")
        .count();
    // `cert.ParseCertsPEM` fails when no certificate is found; then the
    // count check (ca_provider.go:54-56).
    if certs == 0 {
        return Err(anyhow!(
            "error reading CA cert file {name:?}: data does not contain any valid RSA or ECDSA certificates"
        ));
    }
    if certs != 1 {
        return Err(anyhow!(
            "error reading CA cert file {name:?}: expected 1 certificate, found {certs}"
        ));
    }
    let cert_str = std::str::from_utf8(ca_cert_pem)
        .map_err(|e| anyhow!("error reading CA cert file {name:?}: {e}"))?;
    let key_str = std::str::from_utf8(ca_key_pem)
        .map_err(|e| anyhow!("error reading CA key file {name:?}: {e}"))?;
    let ca_key = parse_private_key_pem(key_str)
        .map_err(|e| anyhow!("error reading CA key file {name:?}: {e}"))?;
    let params = CertificateParams::from_ca_cert_pem(cert_str)
        .map_err(|e| anyhow!("error reading CA cert file {name:?}: {e}"))?;
    let ca_not_after = params.not_after;
    let issuer = params
        .self_signed(&ca_key)
        .context("reconstructing CA issuer certificate")?;
    Ok(CaMaterial {
        raw_cert: ca_cert_pem.to_vec(),
        raw_key: ca_key_pem.to_vec(),
        issuer,
        ca_key,
        ca_not_after,
    })
}

/// `tls.X509KeyPair` as `loadCertKeyPair` uses it (dynamic_serving_content.go:
/// 96-100): the first certificate must be a valid X.509 certificate and the
/// private key must be its key.
pub(crate) fn validate_x509_key_pair(cert_pem: &[u8], key_pem: &[u8]) -> Result<()> {
    let first = pem::parse_many(cert_pem)
        .map_err(|e| anyhow!("tls: failed to find any PEM data in certificate input: {e}"))?
        .into_iter()
        .find(|p| p.tag() == "CERTIFICATE")
        .ok_or_else(|| anyhow!("tls: failed to find certificate PEM data in certificate input"))?;
    let (_, x509) = x509_parser::parse_x509_certificate(first.contents())
        .map_err(|e| anyhow!("tls: failed to parse certificate: {e}"))?;
    let key_str = std::str::from_utf8(key_pem)
        .map_err(|e| anyhow!("tls: failed to parse private key: {e}"))?;
    let key = parse_private_key_pem(key_str)
        .map_err(|e| anyhow!("tls: failed to parse private key: {e}"))?;
    if key.public_key_raw() != x509.public_key().subject_public_key.data.as_ref() {
        return Err(anyhow!("tls: private key does not match public key"));
    }
    Ok(())
}

/// A cluster certificate authority capable of signing approved CSRs.
///
/// Built from the cluster CA cert + key PEM. When built from files
/// ([`CertificateAuthority::from_files`]) it behaves as upstream's `caProvider`
/// (ca_provider.go:37-85): [`CertificateAuthority::run_reloader`] keeps the
/// file content current and every signature re-checks it
/// (`currentCA`), so a rotated CA is used without a restart. Cheap to share
/// behind an `Arc`.
pub struct CertificateAuthority {
    /// `caValue`: the CA currently signing.
    material: RwLock<Arc<CaMaterial>>,
    /// `caLoader`; `None` for a CA built from PEM strings.
    loader: Option<Arc<CaFileLoader>>,
    /// `--cluster-signing-duration`: the longest lifetime given to a signed
    /// certificate (signer.go `duration`'s `max`); CSRs may ask for shorter.
    cert_ttl_secs: i64,
}

impl CertificateAuthority {
    /// Build a CA from the cluster CA certificate and private key, both PEM.
    /// Static: there are no files to reload.
    pub fn from_pem(ca_cert_pem: &str, ca_key_pem: &str) -> Result<Self> {
        let material = parse_material("", ca_cert_pem.as_bytes(), ca_key_pem.as_bytes())?;
        Ok(Self {
            material: RwLock::new(Arc::new(material)),
            loader: None,
            cert_ttl_secs: DEFAULT_DURATION_SECS,
        })
    }

    /// Set `--cluster-signing-duration` (csrsigningcontroller.go:48).
    pub fn with_cert_ttl(mut self, ttl: std::time::Duration) -> Self {
        self.cert_ttl_secs = i64::try_from(ttl.as_secs()).unwrap_or(i64::MAX);
        self
    }

    /// `currentCA` (ca_provider.go:72-85): the CA for the loader's current
    /// content, re-parsed when it differs from the one in use. A failed parse
    /// is returned (and retried on the next call) while the previous CA is kept.
    fn current_ca(&self) -> Result<Arc<CaMaterial>> {
        let current = self.material.read().unwrap().clone();
        let Some(loader) = &self.loader else {
            return Ok(current);
        };
        let (cert, key) = loader.current_cert_key_content();
        if current.raw_cert == cert && current.raw_key == key {
            return Ok(current);
        }
        // the bytes weren't equal, so we have to set and then load
        let next = Arc::new(parse_material(loader.name(), &cert, &key)?);
        *self.material.write().unwrap() = next.clone();
        tracing::info!(name = %loader.name(), "CSR signing CA reloaded");
        Ok(next)
    }

    /// `DynamicCertKeyPairContent.RunOnce`: reload the files now. A no-op for a
    /// CA without files.
    pub fn reload_from_files(&self) -> Result<()> {
        match &self.loader {
            Some(loader) => loader.load_cert_key_pair(),
            None => Ok(()),
        }
    }

    /// `dynamicCertReloader.Run` (signer.go:104-109): the task that watches the
    /// CA files. `None` for a CA that has no files.
    pub fn run_reloader(&self) -> Option<tokio::task::JoinHandle<()>> {
        self.loader
            .as_ref()
            .map(|loader| tokio::spawn(Arc::clone(loader).run()))
    }

    /// Sign an approved CSR, returning the issued leaf certificate as PEM.
    ///
    /// `request_pem` is the PKCS#10 `CERTIFICATE REQUEST` PEM (the CSR's
    /// `spec.request`). `usages` is the API `spec.usages` list, which is
    /// authoritative for the issued cert's KeyUsage/ExtKeyUsage. `expiration`
    /// is `spec.expirationSeconds`, defaulting to one year.
    pub fn sign(
        &self,
        request_pem: &str,
        usages: &[KeyUsage],
        expiration_seconds: Option<i32>,
    ) -> Result<String> {
        let ca = self.current_ca()?;

        // Parse + verify the PKCS#10 request. `from_pem` also checks the CSR's
        // self-signature, so a tampered request is rejected here.
        let mut csr = CertificateSigningRequestParams::from_pem(request_pem)
            .map_err(|e| anyhow!("parsing certificate signing request: {e}"))?;

        // `spec.usages` is authoritative for the issued certificate's usages,
        // mirroring the upstream signer — override anything embedded in the
        // request's own extensions.
        let (key_usages, extended_key_usages) = map_usages(usages)?;
        csr.params.key_usages = key_usages;
        csr.params.extended_key_usages = extended_key_usages;

        // `x509.CreateCertificate` sets the leaf's AuthorityKeyId to the parent's
        // SubjectKeyId.
        csr.params.use_authority_key_identifier_extension = true;

        // A signed leaf is never itself a CA.
        csr.params.is_ca = IsCa::ExplicitNoCa;

        // Validity per upstream PermissiveSigningPolicy (see
        // `signing_policy_window`); TTL per `signing_duration`.
        let ttl = signing_duration(expiration_seconds, self.cert_ttl_secs);
        let (nb, na) = signing_policy_window(
            chrono::Utc::now().timestamp(),
            ttl,
            ca.ca_not_after.unix_timestamp(),
        )?;
        csr.params.not_before = unix_to_dt(nb)?;
        csr.params.not_after = unix_to_dt(na)?;

        let cert = csr
            .signed_by(&ca.issuer, &ca.ca_key)
            .map_err(|e| anyhow!("signing certificate: {e}"))?;
        Ok(cert.pem())
    }

    /// Build a CA by reading the cert + key PEM from the given file paths
    /// (`newCAProvider`, ca_provider.go:30-47). Both must be non-empty names.
    pub fn from_files(cert_path: &str, key_path: &str) -> Result<Self> {
        let loader = CaFileLoader::new("csr-controller", cert_path, key_path)
            .map_err(|e| anyhow!("error reading CA cert file {cert_path:?}: {e:#}"))?;
        let (cert, key) = loader.current_cert_key_content();
        let material = parse_material(loader.name(), &cert, &key)?;
        Ok(Self {
            material: RwLock::new(Arc::new(material)),
            loader: Some(loader),
            cert_ttl_secs: DEFAULT_DURATION_SECS,
        })
    }
}

/// Load the cluster CA from the `KUBERNETES_RS_CA_CERT_FILE` +
/// `KUBERNETES_RS_CA_KEY_FILE` environment variables, enabling the in-process CSR
/// signer. Returns `None` (signer disabled, issuance left to an external signer)
/// when either var is unset or the material cannot be loaded.
pub fn load_cluster_ca_from_env() -> Option<std::sync::Arc<CertificateAuthority>> {
    let cert_path = std::env::var("KUBERNETES_RS_CA_CERT_FILE").ok()?;
    let key_path = std::env::var("KUBERNETES_RS_CA_KEY_FILE").ok()?;
    match CertificateAuthority::from_files(&cert_path, &key_path) {
        Ok(ca) => {
            tracing::info!("CSR signer enabled (cluster CA loaded from {cert_path})");
            Some(std::sync::Arc::new(ca))
        }
        Err(e) => {
            tracing::warn!("CSR signer disabled — failed to load cluster CA: {e:#}");
            None
        }
    }
}

/// Map the Kubernetes `spec.usages` strings to rcgen KeyUsage / ExtendedKeyUsage
/// purposes. Port of upstream `keyUsagesFromStrings`
/// (`pkg/controller/certificates/authority/policies.go:133-170`) with its
/// `keyUsageDict` / `extKeyUsageDict` (:104-131): every usage maps to a KeyUsage
/// bit or an ExtKeyUsage (OCSP signing, IPsec and SGC included), duplicates
/// collapse, ExtKeyUsages come out sorted by their Go `x509.ExtKeyUsage` value
/// (`sortedExtKeyUsage`), and any other value fails with
/// `unrecognized usage values: [...]` so signing errors and is retried.
pub fn map_usages(
    usages: &[KeyUsage],
) -> Result<(Vec<KeyUsagePurpose>, Vec<ExtendedKeyUsagePurpose>)> {
    use KeyUsage as K;
    let mut ku = Vec::new();
    // (Go x509.ExtKeyUsage value, purpose)
    let mut eku: Vec<(u8, ExtendedKeyUsagePurpose)> = Vec::new();
    let mut unrecognized: Vec<String> = Vec::new();
    for usage in usages {
        let e = |v: u8, p: ExtendedKeyUsagePurpose| (v, p);
        match usage {
            K::Signing | K::DigitalSignature => {
                push_unique(&mut ku, KeyUsagePurpose::DigitalSignature)
            }
            K::ContentCommitment => push_unique(&mut ku, KeyUsagePurpose::ContentCommitment),
            K::KeyEncipherment => push_unique(&mut ku, KeyUsagePurpose::KeyEncipherment),
            K::KeyAgreement => push_unique(&mut ku, KeyUsagePurpose::KeyAgreement),
            K::DataEncipherment => push_unique(&mut ku, KeyUsagePurpose::DataEncipherment),
            K::CertSign => push_unique(&mut ku, KeyUsagePurpose::KeyCertSign),
            K::CRLSign => push_unique(&mut ku, KeyUsagePurpose::CrlSign),
            K::EncipherOnly => push_unique(&mut ku, KeyUsagePurpose::EncipherOnly),
            K::DecipherOnly => push_unique(&mut ku, KeyUsagePurpose::DecipherOnly),
            K::Any => push_unique(&mut eku, e(0, ExtendedKeyUsagePurpose::Any)),
            K::ServerAuth => push_unique(&mut eku, e(1, ExtendedKeyUsagePurpose::ServerAuth)),
            K::ClientAuth => push_unique(&mut eku, e(2, ExtendedKeyUsagePurpose::ClientAuth)),
            K::CodeSigning => push_unique(&mut eku, e(3, ExtendedKeyUsagePurpose::CodeSigning)),
            K::EmailProtection | K::SMIME => {
                push_unique(&mut eku, e(4, ExtendedKeyUsagePurpose::EmailProtection))
            }
            // RFC 5280 id-kp-ipsecEndSystem / Tunnel / User (1.3.6.1.5.5.7.3.5-7).
            K::IPSECEndSystem => push_unique(
                &mut eku,
                e(
                    5,
                    ExtendedKeyUsagePurpose::Other(vec![1, 3, 6, 1, 5, 5, 7, 3, 5]),
                ),
            ),
            K::IPSECTunnel => push_unique(
                &mut eku,
                e(
                    6,
                    ExtendedKeyUsagePurpose::Other(vec![1, 3, 6, 1, 5, 5, 7, 3, 6]),
                ),
            ),
            K::IPSECUser => push_unique(
                &mut eku,
                e(
                    7,
                    ExtendedKeyUsagePurpose::Other(vec![1, 3, 6, 1, 5, 5, 7, 3, 7]),
                ),
            ),
            K::Timestamping => push_unique(&mut eku, e(8, ExtendedKeyUsagePurpose::TimeStamping)),
            K::OCSPSigning => push_unique(&mut eku, e(9, ExtendedKeyUsagePurpose::OcspSigning)),
            // Go's x509.ExtKeyUsageMicrosoftServerGatedCrypto / NetscapeServerGatedCrypto
            // (crypto/x509 oidExtKeyUsageMicrosoftServerGatedCrypto, ...Netscape...).
            K::MicrosoftSGC => push_unique(
                &mut eku,
                e(
                    10,
                    ExtendedKeyUsagePurpose::Other(vec![1, 3, 6, 1, 4, 1, 311, 10, 3, 3]),
                ),
            ),
            K::NetscapeSGC => push_unique(
                &mut eku,
                e(
                    11,
                    ExtendedKeyUsagePurpose::Other(vec![2, 16, 840, 1, 113730, 4, 1]),
                ),
            ),
            K::Unknown(s) => unrecognized.push(s.clone()),
        }
    }
    if !unrecognized.is_empty() {
        return Err(anyhow!("unrecognized usage values: {unrecognized:?}"));
    }
    eku.sort_by_key(|(rank, _)| *rank);
    Ok((ku, eku.into_iter().map(|(_, p)| p).collect()))
}

fn push_unique<T: PartialEq>(v: &mut Vec<T>, item: T) {
    if !v.contains(&item) {
        v.push(item);
    }
}

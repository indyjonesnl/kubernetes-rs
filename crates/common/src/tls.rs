use anyhow::{Context, Result};
use rcgen::{CertificateParams, DistinguishedName, DnType, Ia5String, SanType};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use std::str::FromStr;
use std::sync::Arc;

// Install the default crypto provider on module load
fn install_crypto_provider() {
    use rustls::crypto::CryptoProvider;
    let _ = CryptoProvider::install_default(rustls::crypto::aws_lc_rs::default_provider());
}

// Call it immediately when the module is loaded
static CRYPTO_INIT: std::sync::Once = std::sync::Once::new();
fn ensure_crypto_provider() {
    CRYPTO_INIT.call_once(install_crypto_provider);
}

/// `--tls-min-version` / `--tls-cipher-suites` for the serving listeners
/// (staging/src/k8s.io/apiserver/pkg/server/options/serving.go:186-193,
/// `SecureServingOptions.ApplyTo` setting `tlsConfig.MinVersion` and
/// `.CipherSuites`).
#[derive(Clone, Debug, Default)]
pub struct TlsPolicy {
    /// `MinVersion == tls.VersionTLS13` (rustls implements only 1.2 and 1.3;
    /// the default `DefaultTLSVersion` is 1.2).
    pub tls13_only: bool,
    /// `CipherSuites`: constrains TLS 1.2 only, as in Go (the TLS 1.3 suites
    /// are not configurable). Empty keeps the default list.
    pub cipher_suites: Vec<rustls::SupportedCipherSuite>,
}

static SERVING_POLICY: std::sync::OnceLock<TlsPolicy> = std::sync::OnceLock::new();

/// Set the process-wide serving policy; call once at startup, before any
/// listener config is built. Returns false when a policy was already set.
/// (Process scoped because the api-server is its own binary; upstream carries
/// the same `tls.Config` on `SecureServingInfo`.)
pub fn set_serving_tls_policy(policy: TlsPolicy) -> bool {
    SERVING_POLICY.set(policy).is_ok()
}

static DISABLE_HTTP2_SERVING: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// `--disable-http2-serving` (options/serving.go:168, `SecureServingInfo.DisableHTTP2`):
/// stop advertising `h2` via ALPN. Process scoped like [`set_serving_tls_policy`];
/// call once at startup, before any listener config is built.
pub fn set_disable_http2_serving(disable: bool) {
    DISABLE_HTTP2_SERVING.store(disable, std::sync::atomic::Ordering::SeqCst);
}

/// The ALPN list of the serving listeners (secure_serving.go:51-58: `h2` is
/// dropped from `NextProtos` when `DisableHTTP2`).
fn serving_alpn() -> Vec<Vec<u8>> {
    if DISABLE_HTTP2_SERVING.load(std::sync::atomic::Ordering::SeqCst) {
        vec![b"http/1.1".to_vec()]
    } else {
        vec![b"h2".to_vec(), b"http/1.1".to_vec()]
    }
}

/// The rustls server config builder honouring [`TlsPolicy`]; mirrors
/// `middleware::secure_serving::serve::build_server_config`.
pub fn server_builder(
    policy: Option<&TlsPolicy>,
) -> Result<rustls::ConfigBuilder<rustls::ServerConfig, rustls::WantsVerifier>> {
    let Some(policy) = policy else {
        return rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .context("unable to build the TLS configuration");
    };
    let mut provider = rustls::crypto::aws_lc_rs::default_provider();
    if !policy.cipher_suites.is_empty() {
        let mut suites: Vec<rustls::SupportedCipherSuite> = provider
            .cipher_suites
            .iter()
            .copied()
            .filter(|s| matches!(s, rustls::SupportedCipherSuite::Tls13(_)))
            .collect();
        for s in &policy.cipher_suites {
            if matches!(s, rustls::SupportedCipherSuite::Tls12(_)) && !suites.contains(s) {
                suites.push(*s);
            }
        }
        provider.cipher_suites = suites;
    }
    let versions: &[&'static rustls::SupportedProtocolVersion] = if policy.tls13_only {
        &[&rustls::version::TLS13]
    } else {
        &[&rustls::version::TLS12, &rustls::version::TLS13]
    };
    rustls::ServerConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(versions)
        .context("unable to build the TLS configuration")
}

/// TLS certificate configuration
pub struct TlsConfig {
    pub cert: Vec<CertificateDer<'static>>,
    pub key: PrivateKeyDer<'static>,
    pub cert_pem: Option<String>, // PEM-encoded certificate for distribution to clients
}

impl TlsConfig {
    /// Generate a self-signed certificate for development/testing
    pub fn generate_self_signed(common_name: &str, subject_alt_names: Vec<String>) -> Result<Self> {
        Self::generate_self_signed_with(common_name, subject_alt_names, true)
    }

    /// [`Self::generate_self_signed`]; `is_ca` false makes a plain end-entity
    /// certificate (webpki refuses a CA certificate used as the server's end
    /// entity, `CaUsedAsEndEntity`).
    pub fn generate_self_signed_with(
        common_name: &str,
        subject_alt_names: Vec<String>,
        is_ca: bool,
    ) -> Result<Self> {
        ensure_crypto_provider();
        let mut params = CertificateParams::default();

        // Set certificate validity (10 years for development/testing)
        // Valid from 2024 to 2034
        params.not_before = rcgen::date_time_ymd(2024, 1, 1);
        params.not_after = rcgen::date_time_ymd(2034, 12, 31);

        // Mark this as a CA certificate so it can be trusted as a root CA
        if is_ca {
            params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        }

        // Set distinguished name
        let mut dn = DistinguishedName::new();
        dn.push(DnType::CommonName, common_name);
        dn.push(DnType::OrganizationName, "kubernetes-rs");
        dn.push(DnType::CountryName, "US");
        params.distinguished_name = dn;

        // Add subject alternative names (SANs)
        for san in subject_alt_names {
            if san.parse::<std::net::IpAddr>().is_ok() {
                params
                    .subject_alt_names
                    .push(SanType::IpAddress(san.parse()?));
            } else {
                params
                    .subject_alt_names
                    .push(SanType::DnsName(Ia5String::from_str(&san)?));
            }
        }

        // Generate certificate
        let key_pair = rcgen::KeyPair::generate()?;
        let cert = params.self_signed(&key_pair)?;
        let cert_pem = cert.pem();
        let key_pem = key_pair.serialize_pem();

        // Parse to rustls types
        let cert_der = rustls_pemfile::certs(&mut cert_pem.as_bytes())
            .collect::<std::result::Result<Vec<_>, _>>()
            .context("Failed to parse certificate")?;

        let key_der = rustls_pemfile::private_key(&mut key_pem.as_bytes())
            .context("Failed to read private key")?
            .ok_or_else(|| anyhow::anyhow!("Failed to parse private key"))?;

        Ok(TlsConfig {
            cert: cert_der,
            key: key_der,
            cert_pem: Some(cert_pem),
        })
    }

    /// Load certificate and key from PEM files
    pub fn from_pem_files(cert_path: &str, key_path: &str) -> Result<Self> {
        ensure_crypto_provider();
        let cert_pem = std::fs::read(cert_path).context("Failed to read certificate file")?;
        let key_pem = std::fs::read(key_path).context("Failed to read key file")?;

        let cert_der = rustls_pemfile::certs(&mut cert_pem.as_slice())
            .collect::<std::result::Result<Vec<_>, _>>()
            .context("Failed to parse certificate")?;

        let key_der = rustls_pemfile::private_key(&mut key_pem.as_slice())
            .context("Failed to read private key")?
            .ok_or_else(|| anyhow::anyhow!("Failed to parse private key"))?;

        Ok(TlsConfig {
            cert: cert_der,
            key: key_der,
            cert_pem: String::from_utf8(cert_pem).ok(), // Try to convert to String, None if invalid UTF-8
        })
    }

    /// Create rustls server config
    pub fn into_server_config(self) -> Result<Arc<rustls::ServerConfig>> {
        ensure_crypto_provider();
        let mut config = server_builder(SERVING_POLICY.get())?
            .with_no_client_auth()
            .with_cert_resolver(loopback_aware_single_cert(self.cert, self.key)?);

        // Enable HTTP/2 via ALPN negotiation.
        // K8s API server advertises h2 and http/1.1.
        // Go's client-go prefers HTTP/2 for multiplexed watch streams.
        // Without ALPN, client-go falls back to HTTP/1.1 which has
        // connection pooling issues that cause "context canceled" watch errors.
        // K8s ref: staging/src/k8s.io/apiserver/pkg/server/options/serving.go
        config.alpn_protocols = serving_alpn();

        Ok(Arc::new(config))
    }

    /// [`Self::into_server_config`] with an explicit [`TlsPolicy`] instead of
    /// the process-wide one.
    pub fn into_server_config_with_policy(
        self,
        policy: &TlsPolicy,
    ) -> Result<Arc<rustls::ServerConfig>> {
        ensure_crypto_provider();
        let mut config = server_builder(Some(policy))?
            .with_no_client_auth()
            .with_cert_resolver(loopback_aware_single_cert(self.cert, self.key)?);
        config.alpn_protocols = serving_alpn();
        Ok(Arc::new(config))
    }

    /// Create rustls server config with mutual TLS (mTLS)
    pub fn into_mtls_server_config(
        self,
        client_ca_cert_path: &str,
    ) -> Result<Arc<rustls::ServerConfig>> {
        self.into_mtls_server_config_for_cas(&[client_ca_cert_path])
    }

    /// [`Self::into_mtls_server_config`] trusting the union of several client
    /// CA bundles. Upstream builds the TLS `ClientCAs` pool from the union of
    /// `--client-ca-file` and `--requestheader-client-ca-file`
    /// (`AuthenticationInfo.ApplyClientCert`,
    /// staging/src/k8s.io/apiserver/pkg/server/config.go:535-548); which
    /// authenticator a presented cert is honoured by is decided per request
    /// against that authenticator's own CA (`x509.Verifier`).
    pub fn into_mtls_server_config_for_cas(
        self,
        client_ca_cert_paths: &[&str],
    ) -> Result<Arc<rustls::ServerConfig>> {
        let client_auth_roots = load_ca_roots(client_ca_cert_paths)?;
        self.mtls_server_config_with_roots(client_auth_roots)
    }

    /// [`Self::into_mtls_server_config_for_cas`] over an in-memory PEM bundle,
    /// without consuming `self`: the dynamic client-CA controller rebuilds the
    /// serving config from the current bundle on every change
    /// (`DynamicServingCertificateController.syncCerts`,
    /// staging/src/k8s.io/apiserver/pkg/server/dynamiccertificates/tlsconfig.go:150-216,
    /// which clones `baseTLSConfig` and swaps `ClientCAs`).
    pub fn mtls_server_config_for_ca_bundle(
        &self,
        client_ca_bundle: &[u8],
    ) -> Result<Arc<rustls::ServerConfig>> {
        ensure_crypto_provider();
        let roots = parse_ca_bundle("client CA bundle", client_ca_bundle)?;
        TlsConfig {
            cert: self.cert.clone(),
            key: self.key.clone_key(),
            cert_pem: None,
        }
        .mtls_server_config_with_roots(roots)
    }

    fn mtls_server_config_with_roots(
        self,
        client_auth_roots: rustls::RootCertStore,
    ) -> Result<Arc<rustls::ServerConfig>> {
        // `allow_unauthenticated` makes the client certificate OPTIONAL, matching
        // upstream apiserver semantics: `--client-ca-file` *enables* x509
        // authentication but does not *require* a client cert (it requests one,
        // RequestClientCert). Clients that authenticate by bearer token (kubectl,
        // service accounts) connect without presenting a cert; clients that do
        // present one get it verified against the CA, and the verified chain is
        // surfaced to the auth middleware for CN→user / O→groups mapping (#1129).
        // A mandatory verifier (`.build()`) would instead reject every
        // bearer-token client at the TLS handshake.
        let client_cert_verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
            Arc::new(client_auth_roots),
            Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
        )
        .allow_unauthenticated()
        .build()
        .context("Failed to build client cert verifier")?;

        let mut config = server_builder(SERVING_POLICY.get())?
            .with_client_cert_verifier(client_cert_verifier)
            .with_cert_resolver(loopback_aware_single_cert(self.cert, self.key)?);

        // Match into_server_config: advertise h2 + http/1.1 so client-go uses
        // HTTP/2 for watch multiplexing (see the note there).
        config.alpn_protocols = serving_alpn();

        Ok(Arc::new(config))
    }
}

/// Parse a PEM CA bundle into a root store. Like `cert.NewPoolFromBytes`
/// (client-go/util/cert/pem.go), content without any certificate is an error.
pub fn parse_ca_bundle(name: &str, pem: &[u8]) -> Result<rustls::RootCertStore> {
    let certs = rustls_pemfile::certs(&mut &*pem)
        .collect::<std::result::Result<Vec<_>, _>>()
        .with_context(|| format!("error loading CA bundle for {name:?}"))?;
    let mut roots = rustls::RootCertStore::empty();
    let (added, _) = roots.add_parsable_certificates(certs);
    if added == 0 {
        anyhow::bail!(
            "error loading CA bundle for {name:?}: data does not contain any valid certificates"
        );
    }
    Ok(roots)
}

/// [`client_cert_verifier_for_ca_file`] over an in-memory bundle
/// (`newCABundleAndVerifier`, dynamic_cafile_content.go).
pub fn client_cert_verifier_for_ca_bundle(
    name: &str,
    pem: &[u8],
) -> Result<Arc<dyn rustls::server::danger::ClientCertVerifier>> {
    ensure_crypto_provider();
    let roots = parse_ca_bundle(name, pem)?;
    rustls::server::WebPkiClientVerifier::builder_with_provider(
        Arc::new(roots),
        Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
    )
    .build()
    .context("Failed to build client cert verifier")
}

/// Read PEM CA bundle files into one root store (the union of the bundles).
fn load_ca_roots(paths: &[&str]) -> Result<rustls::RootCertStore> {
    let mut roots = rustls::RootCertStore::empty();
    for path in paths {
        let pem = std::fs::read(path)
            .with_context(|| format!("Failed to read client CA certificate {path}"))?;
        let certs = rustls_pemfile::certs(&mut pem.as_slice())
            .collect::<std::result::Result<Vec<_>, _>>()
            .with_context(|| format!("Failed to parse client CA certificate {path}"))?;
        roots.add_parsable_certificates(certs);
    }
    Ok(roots)
}

/// A client-certificate verifier over one CA bundle file, for deciding which
/// authenticator a presented cert belongs to. Mirrors the per-authenticator
/// `VerifyOptions` of `x509.Verifier` (x509.go:229-255), as opposed to the
/// union pool used for the TLS handshake.
pub fn client_cert_verifier_for_ca_file(
    ca_path: &str,
) -> Result<Arc<dyn rustls::server::danger::ClientCertVerifier>> {
    ensure_crypto_provider();
    let roots = load_ca_roots(&[ca_path])?;
    rustls::server::WebPkiClientVerifier::builder_with_provider(
        Arc::new(roots),
        Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
    )
    .build()
    .context("Failed to build client cert verifier")
}

/// Whether two PEM bundles share an identical certificate
/// (`certificatesOverlap`, pkg/kubeapiserver/options/authentication.go:329-338).
pub fn ca_files_overlap(a: &str, b: &str) -> Result<bool> {
    let read = |p: &str| -> Result<Vec<CertificateDer<'static>>> {
        let pem = std::fs::read(p).with_context(|| format!("Failed to read {p}"))?;
        rustls_pemfile::certs(&mut pem.as_slice())
            .collect::<std::result::Result<Vec<_>, _>>()
            .with_context(|| format!("Failed to parse {p}"))
    };
    let (a, b) = (read(a)?, read(b)?);
    Ok(a.iter().any(|x| b.iter().any(|y| x == y)))
}

/// TLS configuration for clients
pub struct TlsClientConfig {
    pub ca_cert: Vec<CertificateDer<'static>>,
    pub client_cert: Option<Vec<CertificateDer<'static>>>,
    pub client_key: Option<PrivateKeyDer<'static>>,
}

impl TlsClientConfig {
    /// Create client config with CA certificate (server verification only)
    pub fn new(ca_cert_path: &str) -> Result<Self> {
        let ca_pem = std::fs::read(ca_cert_path).context("Failed to read CA certificate")?;
        let ca_cert = rustls_pemfile::certs(&mut ca_pem.as_slice())
            .collect::<std::result::Result<Vec<_>, _>>()
            .context("Failed to parse CA certificate")?;

        Ok(TlsClientConfig {
            ca_cert,
            client_cert: None,
            client_key: None,
        })
    }
}

/// Check that a PEM certificate chain and a PEM private key form a key pair —
/// Go's `crypto/tls.X509KeyPair` (`src/crypto/tls/tls.go`), which the Secret
/// strategy calls for `kubernetes.io/tls` secrets. The error text is Go's,
/// since it reaches clients verbatim as a warning.
///
/// Two differences remain. A certificate that does not parse reports Go's
/// generic `x509: malformed certificate` rather than the specific
/// `x509.ParseCertificate` error. And a PEM block whose body is not valid
/// base64 fails the whole input here, where `pem.Decode` skips just that
/// block.
pub fn x509_key_pair(cert_pem: &[u8], key_pem: &[u8]) -> std::result::Result<(), String> {
    use rustls::crypto::aws_lc_rs::default_provider;
    use rustls::pki_types::{PrivatePkcs1KeyDer, PrivatePkcs8KeyDer, PrivateSec1KeyDer};
    use rustls::SignatureAlgorithm;
    use x509_parser::oid_registry::{
        OID_KEY_TYPE_EC_PUBLIC_KEY, OID_PKCS1_RSAENCRYPTION, OID_SIG_ED25519,
    };

    // `pem.Decode` loops: CERTIFICATE blocks are the chain, the rest skipped.
    let mut chain = Vec::new();
    let mut skipped = Vec::new();
    for block in pem::parse_many(cert_pem).unwrap_or_default() {
        if block.tag() == "CERTIFICATE" {
            chain.push(block.into_contents());
        } else {
            skipped.push(block.tag().to_string());
        }
    }
    if chain.is_empty() {
        if skipped.is_empty() {
            return Err("tls: failed to find any PEM data in certificate input".to_string());
        }
        if skipped.len() == 1 && skipped[0].ends_with("PRIVATE KEY") {
            return Err("tls: failed to find certificate PEM data in certificate input, but did find a private key; PEM inputs may have been switched".to_string());
        }
        return Err(format!(
            "tls: failed to find \"CERTIFICATE\" PEM block in certificate input after skipping PEM blocks of the following types: [{}]",
            skipped.join(" ")
        ));
    }

    // The first block of type "PRIVATE KEY" or "* PRIVATE KEY".
    skipped.clear();
    let mut key_der = None;
    for block in pem::parse_many(key_pem).unwrap_or_default() {
        if block.tag() == "PRIVATE KEY" || block.tag().ends_with(" PRIVATE KEY") {
            key_der = Some(block.into_contents());
            break;
        }
        skipped.push(block.tag().to_string());
    }
    let Some(key_der) = key_der else {
        if skipped.is_empty() {
            return Err("tls: failed to find any PEM data in key input".to_string());
        }
        if skipped.len() == 1 && skipped[0] == "CERTIFICATE" {
            return Err(
                "tls: found a certificate rather than a key in the PEM for the private key"
                    .to_string(),
            );
        }
        return Err(format!(
            "tls: failed to find PEM block with type ending in \"PRIVATE KEY\" in key input after skipping PEM blocks of the following types: [{}]",
            skipped.join(" ")
        ));
    };

    let (_, leaf) = x509_parser::parse_x509_certificate(&chain[0])
        .map_err(|_| "x509: malformed certificate".to_string())?;

    // `parsePrivateKey`: PKCS #1, then PKCS #8, then SEC 1, whatever the
    // block's type says.
    let provider = default_provider();
    let candidates: [PrivateKeyDer<'static>; 3] = [
        PrivatePkcs1KeyDer::from(key_der.clone()).into(),
        PrivatePkcs8KeyDer::from(key_der.clone()).into(),
        PrivateSec1KeyDer::from(key_der).into(),
    ];
    let key = candidates
        .into_iter()
        .find_map(|der| provider.key_provider.load_private_key(der).ok())
        .ok_or_else(|| "tls: failed to parse private key".to_string())?;

    // The switch on the certificate's public key type.
    let public_key_oid = &leaf.public_key().algorithm.algorithm;
    let expected = if *public_key_oid == OID_PKCS1_RSAENCRYPTION {
        SignatureAlgorithm::RSA
    } else if *public_key_oid == OID_KEY_TYPE_EC_PUBLIC_KEY {
        SignatureAlgorithm::ECDSA
    } else if *public_key_oid == OID_SIG_ED25519 {
        SignatureAlgorithm::ED25519
    } else {
        return Err("tls: unknown public key algorithm".to_string());
    };
    if key.algorithm() != expected {
        return Err("tls: private key type does not match public key type".to_string());
    }
    let certified =
        rustls::sign::CertifiedKey::new(chain.into_iter().map(CertificateDer::from).collect(), key);
    certified
        .keys_match()
        .map_err(|_| "tls: private key does not match public key".to_string())
}

/// `LoopbackClientServerNameOverride` (apiserver/pkg/server/config_selfclient.go):
/// the SNI name the loopback client sends so the server selects the loopback
/// certificate; the client also verifies the server certificate against it.
pub const LOOPBACK_CLIENT_SERVER_NAME: &str = "apiserver-loopback-client";

static LOOPBACK_CERT: std::sync::OnceLock<Arc<rustls::sign::CertifiedKey>> =
    std::sync::OnceLock::new();

/// Generates the self-signed loopback serving certificate (the `loopbackCert`
/// of `SecureServingInfo.NewLoopbackClientConfig`; server/options/serving_with_loopback.go
/// `GenerateSelfSignedCertKeyWithFixtures(LoopbackClientServerNameOverride, ...)`),
/// installs it so every serving config built afterwards serves it for SNI
/// [`LOOPBACK_CLIENT_SERVER_NAME`], and returns its PEM (the loopback client's
/// CA). A second call returns the first certificate's PEM.
pub fn install_loopback_cert() -> Result<String> {
    static PEM: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    if let Some(p) = PEM.get() {
        return Ok(p.clone());
    }
    let t = TlsConfig::generate_self_signed_with(
        LOOPBACK_CLIENT_SERVER_NAME,
        vec![LOOPBACK_CLIENT_SERVER_NAME.to_string()],
        false,
    )?;
    let pem = t.cert_pem.clone().unwrap_or_default();
    let certified = certified_key(t.cert, t.key)?;
    let _ = LOOPBACK_CERT.set(Arc::new(certified));
    Ok(PEM.get_or_init(|| pem).clone())
}

fn certified_key(
    cert: Vec<rustls::pki_types::CertificateDer<'static>>,
    key: rustls::pki_types::PrivateKeyDer<'static>,
) -> Result<rustls::sign::CertifiedKey> {
    ensure_crypto_provider();
    rustls::sign::CertifiedKey::from_der(cert, key, &rustls::crypto::aws_lc_rs::default_provider())
        .context("invalid serving certificate")
}

/// Serves `inner`'s certificate, except the loopback certificate for SNI
/// [`LOOPBACK_CLIENT_SERVER_NAME`] once [`install_loopback_cert`] has run.
#[derive(Debug)]
pub struct LoopbackAwareResolver {
    inner: Arc<dyn rustls::server::ResolvesServerCert>,
}

impl LoopbackAwareResolver {
    pub fn new(inner: Arc<dyn rustls::server::ResolvesServerCert>) -> Self {
        Self { inner }
    }
}

impl rustls::server::ResolvesServerCert for LoopbackAwareResolver {
    fn resolve(
        &self,
        hello: rustls::server::ClientHello<'_>,
    ) -> Option<Arc<rustls::sign::CertifiedKey>> {
        if hello.server_name() == Some(LOOPBACK_CLIENT_SERVER_NAME) {
            if let Some(c) = LOOPBACK_CERT.get() {
                return Some(c.clone());
            }
        }
        self.inner.resolve(hello)
    }
}

/// A resolver that always answers with one certificate.
#[derive(Debug)]
pub struct FixedCertResolver(pub Arc<rustls::sign::CertifiedKey>);

impl rustls::server::ResolvesServerCert for FixedCertResolver {
    fn resolve(
        &self,
        _: rustls::server::ClientHello<'_>,
    ) -> Option<Arc<rustls::sign::CertifiedKey>> {
        Some(self.0.clone())
    }
}

/// `with_single_cert` plus the loopback SNI certificate.
pub fn loopback_aware_single_cert(
    cert: Vec<rustls::pki_types::CertificateDer<'static>>,
    key: rustls::pki_types::PrivateKeyDer<'static>,
) -> Result<Arc<dyn rustls::server::ResolvesServerCert>> {
    let fixed = FixedCertResolver(Arc::new(certified_key(cert, key)?));
    Ok(Arc::new(LoopbackAwareResolver::new(Arc::new(fixed))))
}

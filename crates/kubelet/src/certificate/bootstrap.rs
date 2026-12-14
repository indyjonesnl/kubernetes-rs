//! Kubelet client certificate bootstrap: port of
//! `pkg/kubelet/certificate/bootstrap/bootstrap.go` (`LoadClientCert` :132,
//! `writeKubeconfigFromBootstrapping`, `isClientConfigStillValid`,
//! `requestNodeCertificate`, `digestedName`), the CSR helpers of
//! `client-go/util/certificate/csr/csr.go` (`RequestCertificateWithContext`,
//! `WaitForCertificate`, `ensureCompatible`) and the file store of
//! `client-go/util/certificate/certificate_store.go` (`fileStore.Update`).
//!
//! Deviations: the private key is generated as ECDSA P-256 PKCS#8 (rcgen),
//! upstream writes SEC1 `EC PRIVATE KEY`; both are accepted on read. Only the
//! `certificates.k8s.io/v1` API is used (no v1beta1 fallback, removed in 1.22).

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use kubernetes_rs_client::http::{header_key_escape, ApiClient};
use kubernetes_rs_client::kubeconfig::LoadingRules;
use kubernetes_rs_common::resources::{
    CertificateSigningRequest, CertificateSigningRequestSpec, KeyUsage,
};
use kubernetes_rs_common::types::ObjectMeta;
use rcgen::PublicKeyData as _;
use rcgen::{CertificateParams, CertificateSigningRequestParams, DnType, KeyPair};
use sha2::{Digest, Sha512_256};

/// `tmpPrivateKeyFile` (bootstrap.go:51).
pub const TMP_PRIVATE_KEY_FILE: &str = "kubelet-client.key.tmp";
/// `certificatesv1.KubeAPIServerClientKubeletSignerName`.
pub const KUBE_APISERVER_CLIENT_KUBELET_SIGNER: &str =
    "kubernetes.io/kube-apiserver-client-kubelet";
const CSR_PATH: &str = "/apis/certificates.k8s.io/v1/certificatesigningrequests";
const STORE_PREFIX: &str = "kubelet-client";

// ---- file store (certificate_store.go) ----

/// `certificate.NewFileStore("kubelet-client", dir, dir, "", "")`.
pub struct FileStore {
    dir: PathBuf,
}

impl FileStore {
    /// `NewFileStore("kubelet-client", dir, dir, "", "")`
    /// (certificate_store.go:73-105): builds the store, then `recover()`s an
    /// interrupted rotation.
    pub fn new(dir: &Path) -> Result<Self> {
        let s = Self {
            dir: dir.to_path_buf(),
        };
        s.recover()?;
        Ok(s)
    }

    /// `fileStore.updateSymlink` (certificate_store.go:253-308): `current` must be
    /// absent or a symlink, a stale `updated` symlink is removed (a regular file
    /// is an error and is left alone), then `updated` is pointed at `filename`
    /// and renamed over `current`.
    fn update_symlink(&self, filename: &Path) -> Result<()> {
        use std::os::unix::fs::symlink;
        let lstat = |p: &Path| match std::fs::symlink_metadata(p) {
            Ok(md) => Ok(Some(md)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(anyhow::Error::from(e)),
        };
        let current = self.current_path();
        let mut current_exists = false;
        if let Some(md) = lstat(&current)? {
            if !md.file_type().is_symlink() {
                bail!("expected {current:?} to be a symlink but it is a file");
            }
            current_exists = true;
        }
        let updated = self.filename("updated");
        if let Some(md) = lstat(&updated)? {
            if !md.file_type().is_symlink() {
                bail!("expected {updated:?} to be a symlink but it is a file");
            }
            std::fs::remove_file(&updated)
                .map_err(|e| anyhow!("unable to remove {updated:?}: {e}"))?;
        }
        // fileExists (os.Stat): the new pair file must exist.
        std::fs::metadata(filename).map_err(|_| {
            anyhow!("file {filename:?} does not exist so it can not be used as the currently selected cert/key")
        })?;
        let abs = std::path::absolute(filename)?;
        symlink(&abs, &updated)
            .map_err(|e| anyhow!("unable to create a symlink from {updated:?} to {abs:?}: {e}"))?;
        if current_exists {
            std::fs::remove_file(&current)
                .map_err(|e| anyhow!("unable to remove {current:?}: {e}"))?;
        }
        std::fs::rename(&updated, &current)
            .map_err(|e| anyhow!("unable to rename {updated:?} to {current:?}: {e}"))
    }

    /// `fileStore.recover` (certificate_store.go:112-140): when `current` does
    /// not exist but the `updated` symlink does, rename it to `current`.
    fn recover(&self) -> Result<()> {
        // fileExists: os.Stat, "not exist" is false, any other error stops.
        match std::fs::metadata(self.current_path()) {
            Ok(_) => return Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        let updated = self.filename("updated");
        match std::fs::symlink_metadata(&updated) {
            Ok(md) if md.file_type().is_symlink() => {}
            Ok(_) => bail!("expected {updated:?} to be a symlink but it is a file"),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e.into()),
        }
        let current = self.current_path();
        std::fs::rename(&updated, &current)
            .map_err(|e| anyhow!("unable to rename {updated:?} to {current:?}: {e}"))
    }

    fn filename(&self, qualifier: &str) -> PathBuf {
        self.dir.join(format!("{STORE_PREFIX}-{qualifier}.pem"))
    }

    /// `CurrentPath`: the `kubelet-client-current.pem` symlink.
    pub fn current_path(&self) -> PathBuf {
        self.filename("current")
    }

    /// `Current`: the PEM key of the current pair, when the file parses as a
    /// certificate plus key.
    pub fn current_key_pem(&self) -> Option<String> {
        let data = std::fs::read_to_string(self.current_path()).ok()?;
        let blocks = pem::parse_many(&data).ok()?;
        blocks.iter().find(|b| b.tag().ends_with("PRIVATE KEY"))?;
        blocks.iter().find(|b| b.tag() == "CERTIFICATE")?;
        // loadFile (certificate_store.go) uses tls.X509KeyPair: a key that does
        // not belong to the certificate is rejected.
        x509_key_pair(data.as_bytes(), data.as_bytes()).ok()?;
        let key = blocks.iter().find(|b| b.tag().ends_with("PRIVATE KEY"))?;
        Some(pem::encode(key))
    }

    /// `Update` (:204): write `kubelet-client-<timestamp>.pem` (certs then key,
    /// mode 0600), then repoint the `current` symlink.
    pub fn update(&self, cert_pem: &[u8], key_pem: &str) -> Result<PathBuf> {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        std::fs::create_dir_all(&self.dir).with_context(|| {
            format!(
                "could not create directory {:?} to store certificates",
                self.dir
            )
        })?;
        let ts = chrono::Local::now().format("%Y-%m-%d-%H-%M-%S").to_string();
        let path = self.filename(&ts);
        let certs =
            pem::parse_many(cert_pem).map_err(|e| anyhow!("invalid certificate data: {e}"))?;
        let certs: Vec<_> = certs.iter().filter(|b| b.tag() == "CERTIFICATE").collect();
        if certs.is_empty() {
            bail!("invalid certificate data: no certificates");
        }
        let key = pem::parse(key_pem).map_err(|_| anyhow!("invalid key data"))?;
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .mode(0o600)
            .open(&path)
            .with_context(|| format!("could not open {path:?}"))?;
        for c in certs {
            f.write_all(pem::encode(c).as_bytes())?;
        }
        f.write_all(pem::encode(&key).as_bytes())?;
        f.sync_all()
            .with_context(|| format!("failed to sync certificate data to disk (file: {path:?})"))?;

        // loadFile(certPath) (:239) before updateSymlink: a pair that does not
        // load (tls.X509KeyPair) is never made current.
        let written = std::fs::read(&path)?;
        x509_key_pair(&written, &written)
            .with_context(|| format!("could not load the written pair {path:?}"))?;

        self.update_symlink(&path)?;
        Ok(path)
    }
}

// ---- rest.Config subset + loadRESTClientConfig / LoadClientConfig ----

/// The subset of `restclient.Config` that `bootstrap.go` reads and writes:
/// `Host`, the bearer/basic/exec/auth-provider credentials and the
/// `TLSClientConfig` fields (including `ServerName`, which is carried and
/// reported to exec plugins; the HTTP client cannot yet override SNI, #5435)
/// and the `Impersonate` config.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RestClientConfig {
    pub host: String,
    pub insecure: bool,
    pub ca_file: String,
    pub ca_data: Vec<u8>,
    pub cert_file: String,
    pub cert_data: Vec<u8>,
    pub key_file: String,
    pub key_data: Vec<u8>,
    pub bearer_token: String,
    /// `restclient.Config.BearerTokenFile` (clientcmd `TokenFile`).
    pub bearer_token_file: String,
    /// `restclient.Config.Username` / `Password` (basic auth).
    pub username: String,
    pub password: String,
    /// `restclient.Config.ExecProvider` (clientcmd `AuthInfo.Exec`).
    pub exec_provider: Option<kubernetes_rs_client::exec_auth::ExecConfig>,
    /// `restclient.Config.AuthProvider` name: no in-tree providers exist, so
    /// building a client with one fails like an unregistered provider upstream
    /// (`plugin.GetAuthProvider`: "no Auth Provider found for name").
    pub auth_provider: Option<String>,
    /// `TLSClientConfig.ServerName` (clientcmd `Cluster.TLSServerName`).
    pub server_name: String,
    /// `restclient.ImpersonationConfig` (`UserName`, `UID`, `Groups`, `Extra`).
    pub impersonate_user: String,
    pub impersonate_uid: String,
    pub impersonate_groups: Vec<String>,
    pub impersonate_extra: std::collections::BTreeMap<String, Vec<String>>,
}

impl RestClientConfig {
    /// `restclient.AnonymousClientConfig`: server identification only, no
    /// credentials.
    pub fn anonymous(&self) -> Self {
        Self {
            host: self.host.clone(),
            insecure: self.insecure,
            ca_file: self.ca_file.clone(),
            ca_data: self.ca_data.clone(),
            // AnonymousClientConfig (rest/config.go:639-645) keeps ServerName.
            server_name: self.server_name.clone(),
            ..Self::default()
        }
    }

    /// `dataFromSliceOrFile` for the client cert and key: inline data wins,
    /// else the file is read.
    fn client_cert_and_key(&self) -> Result<(Vec<u8>, Vec<u8>)> {
        fn pick(data: &[u8], file: &str, what: &str) -> Result<Vec<u8>> {
            if !data.is_empty() {
                return Ok(data.to_vec());
            }
            if file.is_empty() {
                bail!("no {what} configured");
            }
            std::fs::read(file).with_context(|| format!("reading {what} {file}"))
        }
        Ok((
            pick(&self.cert_data, &self.cert_file, "client certificate")?,
            pick(&self.key_data, &self.key_file, "client key")?,
        ))
    }
}

/// `loadRESTClientConfig` (bootstrap.go): load `kubeconfig` alone (explicit
/// path, relative file references resolved against it) and flatten its current
/// context into a rest config (`NewNonInteractiveClientConfig(...).ClientConfig()`).
pub fn load_rest_client_config(kubeconfig: &Path) -> Result<RestClientConfig> {
    use base64::engine::general_purpose::STANDARD;
    let loaded = LoadingRules {
        explicit_path: kubeconfig.to_string_lossy().into_owned(),
        ..Default::default()
    }
    .load()?;
    let ctx = loaded
        .contexts
        .iter()
        .find(|c| c.name == loaded.current_context)
        .map(|c| &c.context)
        .ok_or_else(|| {
            anyhow!(
                "invalid configuration: context was not found for specified context: {}",
                loaded.current_context
            )
        })?;
    let cluster = &loaded
        .clusters
        .iter()
        .find(|c| c.name == ctx.cluster)
        .ok_or_else(|| {
            anyhow!(
                "invalid configuration: cluster {:?} was not found for context {:?}",
                ctx.cluster,
                loaded.current_context
            )
        })?
        .cluster;
    if cluster.server.is_empty() {
        bail!(
            "invalid configuration: no server found for cluster {:?}",
            ctx.cluster
        );
    }
    let decode = |d: &Option<String>| -> Result<Vec<u8>> {
        match d {
            Some(d) => Ok(STANDARD.decode(d.trim())?),
            None => Ok(Vec::new()),
        }
    };
    let mut cfg = RestClientConfig {
        host: cluster.server.clone(),
        insecure: cluster.insecure_skip_tls_verify.unwrap_or(false),
        ca_file: cluster.certificate_authority.clone().unwrap_or_default(),
        ca_data: decode(&cluster.certificate_authority_data)?,
        server_name: cluster.tls_server_name.clone().unwrap_or_default(),
        ..Default::default()
    };
    if !ctx.user.is_empty() {
        let user = &loaded
            .users
            .iter()
            .find(|u| u.name == ctx.user)
            .ok_or_else(|| {
                anyhow!(
                    "invalid configuration: auth info {:?} was not found for context {:?}",
                    ctx.user,
                    loaded.current_context
                )
            })?
            .user;
        cfg.cert_file = user.client_certificate.clone().unwrap_or_default();
        cfg.cert_data = decode(&user.client_certificate_data)?;
        cfg.key_file = user.client_key.clone().unwrap_or_default();
        cfg.key_data = decode(&user.client_key_data)?;
        cfg.bearer_token = user.token.clone().unwrap_or_default();
        cfg.bearer_token_file = user.token_file.clone().unwrap_or_default();
        cfg.username = user.username.clone().unwrap_or_default();
        cfg.password = user.password.clone().unwrap_or_default();
        cfg.exec_provider = user.exec.clone();
        cfg.auth_provider = user.auth_provider.as_ref().map(|a| a.name.clone());
        cfg.impersonate_user = user.impersonate.clone().unwrap_or_default();
        cfg.impersonate_uid = user.impersonate_uid.clone().unwrap_or_default();
        cfg.impersonate_groups = user.impersonate_groups.clone();
        cfg.impersonate_extra = user
            .impersonate_user_extra
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
    }
    Ok(cfg)
}

/// `LoadClientConfig` (bootstrap.go): returns `(cert_config, user_config)`.
/// Without a bootstrap kubeconfig only `kubeconfig_path` is used for both. With
/// one, a still-valid `kubeconfig_path` is used for both; otherwise
/// `kubeconfig_path` is (re)written from the bootstrap kubeconfig pointing at
/// the client cert in `cert_dir`, the bootstrap config is used to request
/// certs and the anonymous-plus-cert config for everything else, so later
/// restarts request new certs with the most recent client cert.
pub fn load_client_config(
    kubeconfig_path: &Path,
    bootstrap_path: Option<&Path>,
    cert_dir: &Path,
) -> Result<(RestClientConfig, RestClientConfig)> {
    let Some(bootstrap_path) = bootstrap_path else {
        let c = load_rest_client_config(kubeconfig_path)
            .map_err(|e| anyhow!("unable to load kubeconfig: {e}"))?;
        tracing::debug!("No bootstrapping requested, will use kubeconfig");
        return Ok((c.clone(), c));
    };
    let store =
        FileStore::new(cert_dir).map_err(|_| anyhow!("unable to build bootstrap cert store"))?;
    if is_client_config_still_valid(kubeconfig_path)? {
        let c = load_rest_client_config(kubeconfig_path)
            .map_err(|e| anyhow!("unable to load kubeconfig: {e}"))?;
        tracing::debug!("Current kubeconfig file contents are still valid, no bootstrap necessary");
        return Ok((c.clone(), c));
    }
    let bootstrap = load_rest_client_config(bootstrap_path)
        .map_err(|e| anyhow!("unable to load bootstrap kubeconfig: {e}"))?;
    let pem_path = store.current_path();
    let mut client = bootstrap.anonymous();
    client.cert_file = pem_path.to_string_lossy().into_owned();
    client.key_file = client.cert_file.clone();
    write_kubeconfig_from_bootstrapping(&client, kubeconfig_path, &pem_path)?;
    tracing::debug!(
        "Use the bootstrap credentials to request a cert, and set kubeconfig to point to the certificate dir"
    );
    Ok((bootstrap, client))
}

// ---- isClientConfigStillValid (bootstrap.go) ----

/// `isClientConfigStillValid`: true when the kubeconfig exists and its client
/// certificates are all unexpired. A stat error other than not-exist stops
/// bootstrapping; an unloadable config, TLS material or certificate means "not
/// valid" (upstream logs these via `HandleError` and returns `false, nil`).
pub fn is_client_config_still_valid(kubeconfig_path: &Path) -> Result<bool> {
    match std::fs::metadata(kubeconfig_path) {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => bail!(
            "error reading existing bootstrap kubeconfig {}: {e}",
            kubeconfig_path.display()
        ),
    }
    let not_valid = |what: &str, e: &dyn std::fmt::Display| {
        tracing::error!(
            "unable to {what} from existing bootstrap client config read from {}: {e}",
            kubeconfig_path.display()
        );
        Ok(false)
    };
    let cfg = match load_rest_client_config(kubeconfig_path) {
        Ok(c) => c,
        Err(e) => return not_valid("read existing bootstrap client config", &e),
    };
    // transport.TLSConfigFor: the cert and key must both be loadable.
    let (cert_pem, key_pem) = match cfg.client_cert_and_key() {
        Ok(v) => v,
        Err(e) => return not_valid("load TLS configuration", &e),
    };
    if let Err(e) = x509_key_pair(&cert_pem, &key_pem) {
        return not_valid("load TLS configuration", &e);
    }
    match certs_unexpired(&cert_pem) {
        Ok(true) => Ok(true),
        Ok(false) => not_valid("load TLS certificates", &"expired or no certificates"),
        Err(e) => not_valid("load TLS certificates", &e),
    }
}

/// `now.After(cert.NotAfter)` for every certificate; false when there is none.
fn certs_unexpired(pem_data: &[u8]) -> Result<bool> {
    let blocks = pem::parse_many(pem_data)?;
    let mut n = 0;
    let now = chrono::Utc::now().timestamp();
    for b in blocks.iter().filter(|b| b.tag() == "CERTIFICATE") {
        let (_, c) = x509_parser::parse_x509_certificate(b.contents())
            .map_err(|e| anyhow!("parsing certificate: {e}"))?;
        if now > c.validity().not_after.timestamp() {
            return Ok(false);
        }
        n += 1;
    }
    Ok(n > 0)
}

// ---- CSR (bootstrap.go requestNodeCertificate / digestedName) ----

fn usages_for_ecdsa() -> Vec<KeyUsage> {
    vec![KeyUsage::DigitalSignature, KeyUsage::ClientAuth]
}

fn usage_str(u: &KeyUsage) -> String {
    serde_json::to_value(u)
        .ok()
        .and_then(|v| v.as_str().map(String::from))
        .unwrap_or_default()
}

/// `digestedName` (bootstrap.go:~345): `node-csr-` + base64url(sha512/256) of
/// the delimited public key, CN, organizations and usages.
pub fn digested_name(
    public_key_der: &[u8],
    common_name: &str,
    orgs: &[&str],
    usages: &[KeyUsage],
) -> String {
    let enc = |d: &[u8]| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(d);
    let mut h = Sha512_256::new();
    let mut write = |d: &[u8]| {
        h.update(enc(d).as_bytes());
        h.update(b"|");
    };
    write(public_key_der);
    write(common_name.as_bytes());
    for o in orgs {
        write(o.as_bytes());
    }
    for u in usages {
        write(usage_str(u).as_bytes());
    }
    format!("node-csr-{}", enc(&h.finalize()))
}

/// The node client CSR: `O=system:nodes`, `CN=system:node:<name>`.
pub fn node_csr_pem(key: &KeyPair, node_name: &str) -> Result<String> {
    let mut p = CertificateParams::new(Vec::new())?;
    p.distinguished_name
        .push(DnType::OrganizationName, "system:nodes");
    p.distinguished_name
        .push(DnType::CommonName, format!("system:node:{node_name}"));
    Ok(p.serialize_request(key)?.pem()?)
}

/// `ensureCompatible` (csr.go:320): an existing CSR of the same name must
/// carry our key, the same subject and signer, and (if issued) unexpired certs.
pub fn ensure_compatible(
    existing: &CertificateSigningRequest,
    new_csr_pem: &str,
    signer: &str,
    key: &KeyPair,
) -> Result<()> {
    let old_pem = decode_request(&existing.spec.request)?;
    let old = CertificateSigningRequestParams::from_pem(&old_pem)
        .map_err(|e| anyhow!("unable to parse new csr: {e}"))?;
    let new = CertificateSigningRequestParams::from_pem(new_csr_pem)
        .map_err(|e| anyhow!("unable to parse original csr: {e}"))?;
    if old.params.distinguished_name != new.params.distinguished_name {
        bail!(
            "csr subjects differ: new: {:?}, orig: {:?}",
            old.params.distinguished_name,
            new.params.distinguished_name
        );
    }
    if !existing.spec.signer_name.is_empty() && existing.spec.signer_name != signer {
        bail!(
            "csr signerNames differ: new {:?}, orig: {:?}",
            existing.spec.signer_name,
            signer
        );
    }
    // newCSR.PublicKey = signer.Public(); CheckSignature(): the existing request
    // must be signed by our key.
    if old.public_key.der_bytes() != key.der_bytes() {
        bail!("error validating signature new CSR against old key: public key differs");
    }
    if let Some(cert) = existing
        .status
        .as_ref()
        .and_then(|s| s.certificate.as_deref())
        .filter(|c| !c.is_empty())
    {
        let bytes = STANDARD
            .decode(cert.trim())
            .unwrap_or_else(|_| cert.as_bytes().to_vec());
        match certs_unexpired(&bytes) {
            Ok(true) => {}
            Ok(false) => bail!("one of the certificates for the CSR has expired"),
            Err(e) => bail!("error parsing signed certificate for CSR: {e}"),
        }
    }
    Ok(())
}

fn decode_request(req: &str) -> Result<String> {
    let bytes = STANDARD
        .decode(req.trim())
        .unwrap_or_else(|_| req.as_bytes().to_vec());
    String::from_utf8(bytes).context("CSR request is not UTF-8 PEM")
}

/// One evaluation of `WaitForCertificate`'s event handler (csr.go:244-285):
/// `Ok(Some(cert))` once approved and issued, `Err` on UID change, denial or
/// failure, `Ok(None)` to keep waiting.
pub fn check_csr(csr: &CertificateSigningRequest, req_uid: &str) -> Result<Option<Vec<u8>>> {
    if csr.metadata.uid != req_uid {
        bail!("csr {:?} changed UIDs", csr.metadata.name);
    }
    let mut approved = false;
    for c in csr
        .status
        .as_ref()
        .and_then(|s| s.conditions.as_ref())
        .into_iter()
        .flatten()
    {
        let (reason, msg) = (
            c.reason.clone().unwrap_or_default(),
            c.message.clone().unwrap_or_default(),
        );
        match c.type_.as_str() {
            "Denied" => {
                bail!("certificate signing request is denied, reason: {reason}, message: {msg}")
            }
            "Failed" => {
                bail!("certificate signing request failed, reason: {reason}, message: {msg}")
            }
            "Approved" => approved = true,
            _ => {}
        }
    }
    if approved {
        if let Some(cert) = csr
            .status
            .as_ref()
            .and_then(|s| s.certificate.as_deref())
            .filter(|c| !c.is_empty())
        {
            return Ok(Some(
                STANDARD
                    .decode(cert.trim())
                    .unwrap_or_else(|_| cert.as_bytes().to_vec()),
            ));
        }
    }
    Ok(None)
}

/// `RequestCertificateWithContext` (csr.go:61): create the CSR, or reuse a
/// compatible existing one of the same name. Returns `(name, uid)`.
async fn request_certificate(
    client: &ApiClient,
    csr_pem: &str,
    name: &str,
    usages: Vec<KeyUsage>,
    key: &KeyPair,
) -> Result<(String, String)> {
    let csr = CertificateSigningRequest {
        api_version: "certificates.k8s.io/v1".into(),
        kind: "CertificateSigningRequest".into(),
        metadata: ObjectMeta {
            name: name.to_string(),
            ..Default::default()
        },
        spec: CertificateSigningRequestSpec {
            request: STANDARD.encode(csr_pem),
            signer_name: KUBE_APISERVER_CLIENT_KUBELET_SIGNER.into(),
            usages,
            ..Default::default()
        },
        status: None,
    };
    let (code, res) = client
        .post_with_status::<_, CertificateSigningRequest>(CSR_PATH, &csr)
        .await;
    match res {
        Ok(created) => Ok((created.metadata.name, created.metadata.uid)),
        Err(_) if code == 409 => {
            tracing::info!("csr for this node already exists, reusing");
            let req: CertificateSigningRequest = client
                .get(&format!("{CSR_PATH}/{name}"))
                .await
                .map_err(|e| anyhow!("cannot retrieve certificate signing request: {e}"))?;
            ensure_compatible(&req, csr_pem, KUBE_APISERVER_CLIENT_KUBELET_SIGNER, key)
                .map_err(|e| anyhow!("retrieved csr is not compatible: {e}"))?;
            Ok((req.metadata.name, req.metadata.uid))
        }
        Err(e) => Err(anyhow!("cannot create certificate signing request: {e}")),
    }
}

/// `WaitForCertificate` (csr.go:177): poll the CSR until `check_csr` yields a
/// certificate. (Upstream uses list+watch; polling is equivalent for the
/// single named object.)
async fn wait_for_certificate(
    client: &ApiClient,
    name: &str,
    uid: &str,
    timeout: Duration,
) -> Result<Vec<u8>> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Ok(csr) = client
            .get::<CertificateSigningRequest>(&format!("{CSR_PATH}/{name}"))
            .await
        {
            if let Some(cert) = check_csr(&csr, uid)? {
                return Ok(cert);
            }
        }
        if tokio::time::Instant::now() >= deadline {
            bail!("timed out waiting for the condition");
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// `waitForServer` (bootstrap.go): poll `/healthz` for up to `deadline`.
async fn wait_for_server(client: &ApiClient, deadline: Duration) -> Result<()> {
    let end = tokio::time::Instant::now() + deadline;
    while tokio::time::Instant::now() < end {
        if client.get_text("/healthz").await.is_ok() {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    bail!("timed out waiting to connect to apiserver")
}

/// `writeKubeconfigFromBootstrapping` (bootstrap.go): a kubeconfig with the
/// bootstrap kubeconfig's cluster and the issued cert/key pair.
pub fn write_kubeconfig_from_bootstrapping(
    bootstrap: &RestClientConfig,
    kubeconfig_path: &Path,
    pem_path: &Path,
) -> Result<()> {
    let mut c = serde_json::json!({ "server": bootstrap.host });
    if bootstrap.insecure {
        c["insecure-skip-tls-verify"] = true.into();
    }
    // CAFile wins over CAData (`caFile, caData := ...; if len(caFile)==0 {caData=...}`).
    if !bootstrap.ca_file.is_empty() {
        c["certificate-authority"] = bootstrap.ca_file.clone().into();
    } else if !bootstrap.ca_data.is_empty() {
        c["certificate-authority-data"] = STANDARD.encode(&bootstrap.ca_data).into();
    }
    let pem = pem_path.to_string_lossy();
    let cfg = serde_json::json!({
        "apiVersion": "v1", "kind": "Config",
        "clusters": [{"name": "default-cluster", "cluster": c}],
        "users": [{"name": "default-auth", "user": {"client-certificate": pem, "client-key": pem}}],
        "contexts": [{"name": "default-context", "context": {"cluster": "default-cluster", "user": "default-auth", "namespace": "default"}}],
        "current-context": "default-context",
    });
    if let Some(dir) = kubeconfig_path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .mode(0o600)
        .open(kubeconfig_path)?;
    f.write_all(serde_yaml::to_string(&cfg)?.as_bytes())?;
    Ok(())
}

/// `tls.X509KeyPair(certPEM, keyPEM)` (called by `transport.TLSConfigFor`,
/// client-go transport/transport.go:137): the PEM must hold a certificate chain
/// and a private key, and the key's public half must equal the leaf
/// certificate's public key (Go's `X509KeyPair` compares them per key type).
/// RSA and P-256 are compared on the SPKI directly (Go accepts RSA keys that
/// rustls' aws-lc provider refuses as too small); other types go through
/// `CertifiedKey::keys_match`.
fn x509_key_pair(cert_pem: &[u8], key_pem: &[u8]) -> Result<()> {
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};
    let certs: Vec<CertificateDer<'static>> = pem::parse_many(cert_pem)?
        .into_iter()
        .filter(|b| b.tag() == "CERTIFICATE")
        .map(|b| CertificateDer::from(b.into_contents()))
        .collect();
    if certs.is_empty() {
        bail!("tls: failed to find any PEM data in certificate input");
    }
    let key = pem::parse_many(key_pem)?
        .into_iter()
        .find(|b| b.tag().ends_with("PRIVATE KEY"))
        .ok_or_else(|| anyhow!("tls: failed to find any PEM data in key input"))?;
    let (_, leaf) = x509_parser::parse_x509_certificate(certs[0].as_ref())
        .map_err(|e| anyhow!("tls: failed to parse certificate: {e}"))?;
    let cert_spki = leaf.tbs_certificate.subject_pki.raw;
    let mismatch = || anyhow!("tls: private key does not match public key");

    // Parse the RSA private key structurally (no size validation, as Go's
    // x509.ParsePKCS1PrivateKey) and compare modulus + exponent with the cert.
    let der = key.contents();
    // Go's parsePrivateKey tries PKCS#1, then PKCS#8, then SEC1, whatever the
    // PEM type says.
    let rsa_der: Option<&[u8]> = if rsa::pkcs1::RsaPrivateKey::try_from(der).is_ok() {
        Some(der)
    } else {
        rsa::pkcs8::PrivateKeyInfo::try_from(der)
            .ok()
            .filter(|i| i.algorithm.oid == rsa::pkcs1::ALGORITHM_OID)
            .map(|i| i.private_key)
    };
    if let Some(rsa_der) = rsa_der {
        let k = rsa::pkcs1::RsaPrivateKey::try_from(rsa_der)
            .map_err(|e| anyhow!("tls: failed to parse private key: {e}"))?;
        let strip = |b: &[u8]| -> Vec<u8> {
            let i = b.iter().position(|x| *x != 0).unwrap_or(b.len());
            b[i..].to_vec()
        };
        return match leaf.tbs_certificate.subject_pki.parsed() {
            Ok(x509_parser::public_key::PublicKey::RSA(p))
                if strip(p.modulus) == strip(k.modulus.as_bytes())
                    && strip(p.exponent) == strip(k.public_exponent.as_bytes()) =>
            {
                Ok(())
            }
            _ => Err(mismatch()),
        };
    }
    use rsa::pkcs8::DecodePrivateKey as _;
    let ec_key = p256::SecretKey::from_sec1_der(der)
        .ok()
        .or_else(|| p256::SecretKey::from_pkcs8_der(der).ok());
    if let Some(k) = ec_key {
        use rsa::pkcs8::EncodePublicKey as _;
        let spki = k.public_key().to_public_key_der()?;
        return if spki.as_bytes() == cert_spki {
            Ok(())
        } else {
            Err(mismatch())
        };
    }
    let der = match key.tag() {
        "PRIVATE KEY" => PrivateKeyDer::try_from(der.to_vec())
            .map_err(|e| anyhow!("tls: failed to parse private key: {e}"))?,
        "RSA PRIVATE KEY" => PrivateKeyDer::Pkcs1(der.to_vec().into()),
        "EC PRIVATE KEY" => PrivateKeyDer::Sec1(der.to_vec().into()),
        t => bail!("tls: unsupported private key PEM type {t}"),
    };
    let signing = rustls::crypto::aws_lc_rs::sign::any_supported_type(&der)
        .map_err(|e| anyhow!("tls: failed to parse private key: {e}"))?;
    rustls::sign::CertifiedKey::new(certs, signing)
        .keys_match()
        .map_err(|_| mismatch())
}

fn api_client(cfg: &RestClientConfig) -> Result<ApiClient> {
    let ca = if !cfg.ca_data.is_empty() {
        Some(cfg.ca_data.clone())
    } else if !cfg.ca_file.is_empty() {
        Some(std::fs::read(&cfg.ca_file).with_context(|| format!("reading {}", cfg.ca_file))?)
    } else {
        None
    };
    // `HasCertAuth` (transport/config.go): cert AND key configured. Once they
    // are, an unreadable or mismatched pair is an error (`TLSConfigFor` ->
    // `tls.X509KeyPair`, `clientset.NewForConfig`), not anonymous access.
    let has_cert = !cfg.cert_data.is_empty() || !cfg.cert_file.is_empty();
    let has_key = !cfg.key_data.is_empty() || !cfg.key_file.is_empty();
    let (cert, key) = if has_cert && has_key {
        let (c, k) = cfg.client_cert_and_key()?;
        x509_key_pair(&c, &k)?;
        (Some(c), Some(k))
    } else {
        (None, None)
    };
    if let Some(name) = &cfg.auth_provider {
        bail!("no Auth Provider found for name \"{name}\"");
    }
    let mut client = ApiClient::with_tls(
        &cfg.host,
        cfg.insecure,
        ca,
        cert,
        key,
        (!cfg.bearer_token.is_empty()).then(|| cfg.bearer_token.clone()),
    )?;
    // NewImpersonatingRoundTripper (transport/round_trippers.go:247-267).
    if !cfg.impersonate_user.is_empty()
        || !cfg.impersonate_uid.is_empty()
        || !cfg.impersonate_groups.is_empty()
        || !cfg.impersonate_extra.is_empty()
    {
        let mut h = vec![("Impersonate-User".to_string(), cfg.impersonate_user.clone())];
        if !cfg.impersonate_uid.is_empty() {
            h.push(("Impersonate-Uid".to_string(), cfg.impersonate_uid.clone()));
        }
        for g in &cfg.impersonate_groups {
            h.push(("Impersonate-Group".to_string(), g.clone()));
        }
        for (k, vs) in &cfg.impersonate_extra {
            for v in vs {
                h.push((
                    format!("Impersonate-Extra-{}", header_key_escape(k)),
                    v.clone(),
                ));
            }
        }
        client = client.with_extra_headers(h);
    }
    if !cfg.username.is_empty() {
        client = client.with_basic_auth(&cfg.username, &cfg.password)?;
    }
    if !cfg.bearer_token_file.is_empty() {
        client = client.with_bearer_token_file(&cfg.bearer_token_file)?;
    }
    if let Some(exec) = &cfg.exec_provider {
        // rest/transport.go:122-137 + rest/exec.go ConfigToExecCluster: the
        // cluster is sent only when provideClusterInfo is set.
        let cluster = exec
            .provide_cluster_info
            .then(|| kubernetes_rs_client::exec_auth::Cluster {
                server: cfg.host.clone(),
                tls_server_name: cfg.server_name.clone(),
                insecure_skip_tls_verify: cfg.insecure,
                certificate_authority_data: if cfg.ca_data.is_empty() {
                    std::fs::read(&cfg.ca_file).unwrap_or_default()
                } else {
                    cfg.ca_data.clone()
                },
                ..Default::default()
            });
        let auth = kubernetes_rs_client::exec_auth::Authenticator::new(exec, cluster)
            .map_err(|e| anyhow!("{e}"))?;
        client = client.with_exec_authenticator(std::sync::Arc::new(auth));
    }
    Ok(client)
}

/// `LoadClientCert` (bootstrap.go:132): when `kubeconfig_path` is missing or
/// holds an expired/invalid client cert, request a node client certificate with
/// the bootstrap kubeconfig, store it in `cert_dir` and write `kubeconfig_path`.
pub async fn load_client_cert(
    kubeconfig_path: &Path,
    bootstrap_path: &Path,
    cert_dir: &Path,
    node_name: &str,
) -> Result<()> {
    if is_client_config_still_valid(kubeconfig_path)? {
        tracing::debug!(
            "Kubeconfig exists and is valid, skipping bootstrap: {}",
            kubeconfig_path.display()
        );
        return Ok(());
    }
    let bootstrap = load_rest_client_config(bootstrap_path)
        .map_err(|e| anyhow!("unable to load bootstrap kubeconfig: {e}"))?;
    let client =
        api_client(&bootstrap).context("unable to create certificates signing request client")?;
    let store =
        FileStore::new(cert_dir).map_err(|_| anyhow!("unable to build bootstrap cert store"))?;

    // Reuse the key of the current pair, else the cached tmp key, else a new one
    // (LoadOrGenerateKeyFile keeps the key across restarts until the CSR succeeds).
    let priv_key_path = cert_dir.join(TMP_PRIVATE_KEY_FILE);
    let key_pem = match store
        .current_key_pem()
        .filter(|k| KeyPair::from_pem(k).is_ok())
    {
        Some(k) => k,
        None => match std::fs::read_to_string(&priv_key_path)
            .ok()
            .filter(|k| KeyPair::from_pem(k).is_ok())
        {
            Some(k) => k,
            None => {
                let k = KeyPair::generate()?.serialize_pem();
                std::fs::create_dir_all(cert_dir)?;
                use std::io::Write;
                use std::os::unix::fs::OpenOptionsExt;
                std::fs::OpenOptions::new()
                    .create(true)
                    .truncate(true)
                    .write(true)
                    .mode(0o600)
                    .open(&priv_key_path)?
                    .write_all(k.as_bytes())?;
                k
            }
        },
    };
    let key = KeyPair::from_pem(&key_pem)
        .map_err(|e| anyhow!("invalid private key for certificate request: {e}"))?;

    if let Err(e) = wait_for_server(&client, Duration::from_secs(60)).await {
        tracing::info!("Error waiting for apiserver to come up: {e}");
    }

    let usages = usages_for_ecdsa();
    let csr_pem = node_csr_pem(&key, node_name)?;
    let name = digested_name(
        &key.public_key_der(),
        &format!("system:node:{node_name}"),
        &["system:nodes"],
        &usages,
    );
    let (req_name, req_uid) = request_certificate(&client, &csr_pem, &name, usages, &key).await?;
    tracing::debug!("Waiting for client certificate to be issued");
    let cert =
        wait_for_certificate(&client, &req_name, &req_uid, Duration::from_secs(3600)).await?;
    store.update(&cert, &key_pem)?;
    if let Err(e) = std::fs::remove_file(&priv_key_path) {
        if e.kind() != std::io::ErrorKind::NotFound {
            tracing::debug!(
                "Failed cleaning up private key file {}: {e}",
                priv_key_path.display()
            );
        }
    }
    write_kubeconfig_from_bootstrapping(&bootstrap, kubeconfig_path, &store.current_path())
}

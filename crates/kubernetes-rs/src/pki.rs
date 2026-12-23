//! The PKI the all-in-one generates for itself when it is given none: the
//! `certs` and `kubeconfig` phases of `kubeadm init`
//! (cmd/kubeadm/app/phases/certs/certlist.go,
//! phases/kubeconfig/kubeconfig.go). Files and names are kubeadm's.
//!
//! What exists is kept, as kubeadm keeps it. Unlike kubeadm there is no
//! `certs renew` command here, so an expired leaf certificate is issued again
//! at start.

use anyhow::{anyhow, bail, Context, Result};
use rcgen::{
    BasicConstraints, Certificate, CertificateParams, DistinguishedName, DnType,
    ExtendedKeyUsagePurpose, IsCa, KeyPair, KeyUsagePurpose, SanType,
};
use rsa::pkcs8::{EncodePrivateKey, EncodePublicKey, LineEnding};
use std::io::Write;
use std::net::IpAddr;
use std::path::{Path, PathBuf};

/// `CertificateValidityPeriod` and `CACertificateValidityPeriod`
/// (cmd/kubeadm/app/constants/constants.go).
const LEAF_VALIDITY: time::Duration = time::Duration::days(365);
const CA_VALIDITY: time::Duration = time::Duration::days(3650);
/// `CertificateBackdate`: valid a little before now, for clock skew.
const BACKDATE: time::Duration = time::Duration::minutes(5);

/// Where the generated files are.
pub struct Pki {
    pub dir: PathBuf,
}

impl Pki {
    pub fn path(&self, name: &str) -> String {
        self.dir.join(name).to_string_lossy().into_owned()
    }
}

/// What the certificates depend on.
pub struct PkiOptions {
    /// DNS names of the api-server's serving certificate.
    pub dns_names: Vec<String>,
    /// IP addresses of the api-server's serving certificate.
    pub ips: Vec<IpAddr>,
    /// `server` of `admin.conf`.
    pub server: String,
}

struct Ca {
    issuer: Certificate,
    key: KeyPair,
    pem: String,
}

/// Create what is missing under `dir`.
pub fn ensure(dir: &Path, options: &PkiOptions) -> Result<Pki> {
    create_dir(dir)?;
    let ca = ensure_ca(dir, "ca", "kubernetes")?;
    ensure_leaf(
        dir,
        "apiserver",
        &ca,
        "kube-apiserver",
        None,
        ExtendedKeyUsagePurpose::ServerAuth,
        &options.dns_names,
        &options.ips,
    )?;
    // `KubeadmCertKubeletClient`: no organization. `admin_rbac` binds the
    // user to `system:kubelet-api-admin`.
    ensure_leaf(
        dir,
        "apiserver-kubelet-client",
        &ca,
        "kube-apiserver-kubelet-client",
        None,
        ExtendedKeyUsagePurpose::ClientAuth,
        &[],
        &[],
    )?;
    let front_proxy_ca = ensure_ca(dir, "front-proxy-ca", "front-proxy-ca")?;
    ensure_leaf(
        dir,
        "front-proxy-client",
        &front_proxy_ca,
        "front-proxy-client",
        None,
        ExtendedKeyUsagePurpose::ClientAuth,
        &[],
        &[],
    )?;
    ensure_service_account_key(dir)?;
    // `getKubeConfigSpecsBase`: admin.conf is authorized by the
    // `kubeadm:cluster-admins` binding (`admin_rbac`); super-admin.conf
    // bypasses RBAC and creates it.
    write_kubeconfig(
        dir,
        &ca,
        &options.server,
        "admin",
        "kubernetes-admin",
        "kubeadm:cluster-admins",
    )?;
    write_kubeconfig(
        dir,
        &ca,
        &options.server,
        "super-admin",
        "kubernetes-super-admin",
        "system:masters",
    )?;
    Ok(Pki {
        dir: dir.to_path_buf(),
    })
}

fn create_dir(dir: &Path) -> Result<()> {
    use std::os::unix::fs::DirBuilderExt;
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)
        .with_context(|| format!("creating certificate directory {}", dir.display()))
}

/// Write through a temporary file, readable by the owner only.
fn write_private(path: &Path, content: &str) -> Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(".tmp");
    let tmp = PathBuf::from(tmp);
    let _ = std::fs::remove_file(&tmp);
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&tmp)
        .with_context(|| format!("creating {}", tmp.display()))?;
    file.write_all(content.as_bytes())?;
    file.sync_all()?;
    std::fs::rename(&tmp, path).with_context(|| format!("writing {}", path.display()))
}

/// RSA 2048, kubeadm's default `EncryptionAlgorithm`.
fn new_key() -> Result<(rsa::RsaPrivateKey, KeyPair, String)> {
    let key = rsa::RsaPrivateKey::new(&mut rsa::rand_core::OsRng, 2048)?;
    let pem = key.to_pkcs8_pem(LineEnding::LF)?.to_string();
    let pair = KeyPair::from_pem(&pem)?;
    Ok((key, pair, pem))
}

fn params(common_name: &str, validity: time::Duration) -> CertificateParams {
    let now = time::OffsetDateTime::now_utc();
    let mut params = CertificateParams::default();
    let mut dn = DistinguishedName::new();
    dn.push(DnType::CommonName, common_name);
    params.distinguished_name = dn;
    params.not_before = now - BACKDATE;
    params.not_after = now + validity;
    params
}

fn expired(pem: &str) -> Result<bool> {
    let (_, pem) = x509_parser::pem::parse_x509_pem(pem.as_bytes())
        .map_err(|e| anyhow!("not a PEM certificate: {e}"))?;
    let cert = pem.parse_x509().map_err(|e| anyhow!("{e}"))?;
    Ok(!cert.validity().is_valid())
}

/// `<name>.crt` and `<name>.key`, when both are there.
fn load_pair(dir: &Path, name: &str) -> Result<Option<(String, String)>> {
    let cert = dir.join(format!("{name}.crt"));
    let key = dir.join(format!("{name}.key"));
    if !cert.exists() || !key.exists() {
        return Ok(None);
    }
    let read =
        |p: &Path| std::fs::read_to_string(p).with_context(|| format!("reading {}", p.display()));
    Ok(Some((read(&cert)?, read(&key)?)))
}

fn ensure_ca(dir: &Path, name: &str, common_name: &str) -> Result<Ca> {
    if let Some((pem, key_pem)) = load_pair(dir, name)? {
        if expired(&pem).with_context(|| format!("{name}.crt"))? {
            bail!("the certificate authority {name}.crt has expired");
        }
        let key = KeyPair::from_pem(&key_pem).with_context(|| format!("{name}.key"))?;
        let issuer = CertificateParams::from_ca_cert_pem(&pem)
            .with_context(|| format!("{name}.crt"))?
            .self_signed(&key)?;
        return Ok(Ca { issuer, key, pem });
    }
    let (_, key, key_pem) = new_key()?;
    let mut params = params(common_name, CA_VALIDITY);
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params.key_usages = vec![
        KeyUsagePurpose::KeyEncipherment,
        KeyUsagePurpose::DigitalSignature,
        KeyUsagePurpose::KeyCertSign,
    ];
    let issuer = params.self_signed(&key)?;
    let pem = issuer.pem();
    write_private(&dir.join(format!("{name}.key")), &key_pem)?;
    write_private(&dir.join(format!("{name}.crt")), &pem)?;
    Ok(Ca { issuer, key, pem })
}

/// A new certificate signed by `ca`, and its key.
fn issue(
    ca: &Ca,
    common_name: &str,
    organization: Option<&str>,
    usage: ExtendedKeyUsagePurpose,
    dns_names: &[String],
    ips: &[IpAddr],
) -> Result<(String, String)> {
    let (_, key, key_pem) = new_key()?;
    let mut params = params(common_name, LEAF_VALIDITY);
    if let Some(o) = organization {
        params.distinguished_name.push(DnType::OrganizationName, o);
    }
    params.is_ca = IsCa::ExplicitNoCa;
    params.use_authority_key_identifier_extension = true;
    params.key_usages = vec![
        KeyUsagePurpose::KeyEncipherment,
        KeyUsagePurpose::DigitalSignature,
    ];
    params.extended_key_usages = vec![usage];
    for name in dns_names {
        params
            .subject_alt_names
            .push(SanType::DnsName(name.as_str().try_into()?));
    }
    params
        .subject_alt_names
        .extend(ips.iter().map(|ip| SanType::IpAddress(*ip)));
    let cert = params.signed_by(&key, &ca.issuer, &ca.key)?;
    Ok((cert.pem(), key_pem))
}

#[allow(clippy::too_many_arguments)]
fn ensure_leaf(
    dir: &Path,
    name: &str,
    ca: &Ca,
    common_name: &str,
    organization: Option<&str>,
    usage: ExtendedKeyUsagePurpose,
    dns_names: &[String],
    ips: &[IpAddr],
) -> Result<()> {
    if let Some((pem, _)) = load_pair(dir, name)? {
        if !expired(&pem).with_context(|| format!("{name}.crt"))? {
            return Ok(());
        }
        tracing::warn!("{name}.crt has expired, issuing it again");
    }
    let (cert, key) = issue(ca, common_name, organization, usage, dns_names, ips)?;
    write_private(&dir.join(format!("{name}.key")), &key)?;
    write_private(&dir.join(format!("{name}.crt")), &cert)
}

/// `sa.key` / `sa.pub` (certs phase `sa`).
fn ensure_service_account_key(dir: &Path) -> Result<()> {
    if dir.join("sa.key").exists() && dir.join("sa.pub").exists() {
        return Ok(());
    }
    let (key, _, pem) = new_key()?;
    let public = key.to_public_key().to_public_key_pem(LineEnding::LF)?;
    write_private(&dir.join("sa.key"), &pem)?;
    write_private(&dir.join("sa.pub"), &public)
}

/// `<name>.conf`: a kubeconfig for `user` in group `organization`. Kept while
/// its certificate is valid.
fn write_kubeconfig(
    dir: &Path,
    ca: &Ca,
    server: &str,
    name: &str,
    user: &str,
    organization: &str,
) -> Result<()> {
    use base64::Engine;
    let path = dir.join(format!("{name}.conf"));
    let cached = load_pair(dir, name)?;
    let valid = match &cached {
        Some((pem, _)) => !expired(pem).with_context(|| format!("{name}.crt"))?,
        None => false,
    };
    if valid && path.exists() {
        return Ok(());
    }
    let (cert, key) = match cached {
        Some(pair) if valid => pair,
        _ => {
            let (cert, key) = issue(
                ca,
                user,
                Some(organization),
                ExtendedKeyUsagePurpose::ClientAuth,
                &[],
                &[],
            )?;
            write_private(&dir.join(format!("{name}.key")), &key)?;
            write_private(&dir.join(format!("{name}.crt")), &cert)?;
            (cert, key)
        }
    };
    let b64 = |s: &str| base64::engine::general_purpose::STANDARD.encode(s);
    write_private(
        &path,
        &format!(
            "apiVersion: v1
kind: Config
current-context: {user}@kubernetes
clusters:
- name: kubernetes
  cluster:
    server: {server}
    certificate-authority-data: {}
users:
- name: {user}
  user:
    client-certificate-data: {}
    client-key-data: {}
contexts:
- name: {user}@kubernetes
  context:
    cluster: kubernetes
    user: {user}
",
            b64(&ca.pem),
            b64(&cert),
            b64(&key)
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn options() -> PkiOptions {
        PkiOptions {
            dns_names: vec!["localhost".into(), "kubernetes.default.svc".into()],
            ips: vec!["127.0.0.1".parse().unwrap(), "10.96.0.1".parse().unwrap()],
            server: "https://127.0.0.1:6443".into(),
        }
    }

    /// `openssl verify`: `leaf` chains to `ca`.
    fn verifies(dir: &Path, ca: &str, leaf: &str) -> bool {
        let parse = |name: &str| {
            let text = std::fs::read(dir.join(name)).unwrap();
            x509_parser::pem::parse_x509_pem(&text).unwrap().1.contents
        };
        let (ca, leaf) = (parse(ca), parse(leaf));
        let ca = x509_parser::parse_x509_certificate(&ca).unwrap().1;
        let leaf = x509_parser::parse_x509_certificate(&leaf).unwrap().1;
        leaf.issuer() == ca.subject() && leaf.verify_signature(Some(ca.public_key())).is_ok()
    }

    #[test]
    fn generates_once_and_signs_with_the_right_authority() {
        let tmp = std::env::temp_dir().join(format!("kubernetes-rs-pki-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp);
        ensure(&tmp, &options()).unwrap();
        assert!(verifies(&tmp, "ca.crt", "apiserver.crt"));
        assert!(verifies(&tmp, "ca.crt", "admin.crt"));
        // `getKubeConfigSpecsBase` and `KubeadmCertKubeletClient`.
        let subject = |name: &str| {
            let text = std::fs::read(tmp.join(name)).unwrap();
            let der = x509_parser::pem::parse_x509_pem(&text).unwrap().1.contents;
            let cert = x509_parser::parse_x509_certificate(&der).unwrap().1;
            cert.subject().to_string()
        };
        assert_eq!(
            subject("admin.crt"),
            "CN=kubernetes-admin, O=kubeadm:cluster-admins"
        );
        assert_eq!(
            subject("super-admin.crt"),
            "CN=kubernetes-super-admin, O=system:masters"
        );
        assert_eq!(
            subject("apiserver-kubelet-client.crt"),
            "CN=kube-apiserver-kubelet-client"
        );
        assert!(tmp.join("super-admin.conf").exists());
        assert!(verifies(
            &tmp,
            "front-proxy-ca.crt",
            "front-proxy-client.crt"
        ));
        assert!(!verifies(&tmp, "ca.crt", "front-proxy-client.crt"));
        let read = |n: &str| std::fs::read_to_string(tmp.join(n)).unwrap();
        let first: Vec<String> = ["ca.crt", "apiserver.crt", "sa.key", "admin.conf"]
            .into_iter()
            .map(read)
            .collect();
        // A second start keeps everything, and signs with the CA it loads.
        std::fs::remove_file(tmp.join("apiserver.crt")).unwrap();
        ensure(&tmp, &options()).unwrap();
        assert_eq!(read("ca.crt"), first[0]);
        assert_ne!(read("apiserver.crt"), first[1]);
        assert!(verifies(&tmp, "ca.crt", "apiserver.crt"));
        assert_eq!(read("sa.key"), first[2]);
        assert_eq!(read("admin.conf"), first[3]);
        use std::os::unix::fs::PermissionsExt;
        for name in ["ca.key", "sa.key", "admin.conf"] {
            let mode = std::fs::metadata(tmp.join(name))
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o600, "{name}");
        }
        std::fs::remove_dir_all(&tmp).unwrap();
    }
}

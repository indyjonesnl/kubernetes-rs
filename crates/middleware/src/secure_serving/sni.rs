//! SNI certificates: `--tls-sni-cert-key` (`cliflag.NamedCertKey`,
//! `dynamiccertificates.BuildNamedCertificates`).
//!
//! Upstream sources (release-1.35):
//! * `staging/src/k8s.io/component-base/cli/flag/namedcertkey_flag.go`
//!   (`NamedCertKey.String`, `NamedCertKey.Set`)
//! * `staging/src/k8s.io/apiserver/pkg/server/dynamiccertificates/named_certificates.go`
//!   (`BuildNamedCertificates`, `getCertificateNames`)
//! * `staging/src/k8s.io/apiserver/pkg/server/dynamiccertificates/tlsconfig.go`
//!   (`syncCerts`: the serving certificate is replaced by the first entry, all
//!   SNI certificates are appended, and the first one becomes the default when
//!   there is no serving certificate)
//! * `staging/src/k8s.io/apiserver/pkg/server/dynamiccertificates/dynamic_serving_content.go`
//!   (`NewDynamicServingContentFromFiles`, `loadCertKeyPair`)
//!
//! Like upstream, the extracted names come from the CN (when it is not an IP
//! and is a valid domain or `"*"` or a wildcard domain) plus the SAN DNS names
//! (IP SANs are deliberately ignored: SNI must not pass IPs). Explicit names
//! supplied on the flag replace the extracted names of that certificate.

use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::ResolvesServerCert;
use rustls::sign::CertifiedKey;
use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Arc;
use x509_parser::prelude::{GeneralName, X509Certificate};

/// `cliflag.NamedCertKey` (namedcertkey_flag.go): a pair of x509 certificate
/// and private key file paths, optionally suffixed with a list of domain
/// patterns. For multiple key/certificate pairs, the flag is repeated.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamedCertKey {
    /// The explicit names this certificate serves (`nil` when the flag did
    /// not supply any; the names of the certificate are then extracted).
    pub names: Vec<String>,
    pub cert_file: String,
    pub key_file: String,
}

impl NamedCertKey {
    /// `NamedCertKey.String()`: `cert,key` plus `":" + names` when names are set.
    pub fn string(&self) -> String {
        let mut s = format!("{},{}", self.cert_file, self.key_file);
        if !self.names.is_empty() {
            s.push(':');
            s.push_str(&self.names.join(","));
        }
        s
    }

    /// `dynamiccertificates.DynamicCertKeyPairContent.Name()`: the name the
    /// certificate is reported under in logs and events.
    pub fn name(&self) -> String {
        format!("sni-serving-cert::{}::{}", self.cert_file, self.key_file)
    }

    /// The certificate chain and private key currently on offer, read from
    /// the named files. The PEM parse errors are the same as the serving
    /// certificate's.
    pub fn load(&self) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), String> {
        if self.cert_file.is_empty() || self.key_file.is_empty() {
            return Err("missing filename for serving cert".to_string());
        }
        let cert_pem =
            std::fs::read(&self.cert_file).map_err(|e| format!("open {}: {e}", self.cert_file))?;
        let key_pem =
            std::fs::read(&self.key_file).map_err(|e| format!("open {}: {e}", self.key_file))?;
        if cert_pem.is_empty() || key_pem.is_empty() {
            return Err(format!(
                "missing content for serving cert {:?}",
                self.name()
            ));
        }
        let certs = rustls_pemfile::certs(&mut &cert_pem[..])
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| format!("unable to parse the serving certificate: {e}"))?;
        if certs.is_empty() {
            return Err("the serving certificate holds no certificate".to_string());
        }
        let key = rustls_pemfile::private_key(&mut &key_pem[..])
            .map_err(|e| format!("unable to parse the serving key: {e}"))?
            .ok_or_else(|| "the serving key holds no private key".to_string())?;
        Ok((certs, key))
    }
}

/// `cliflag.NamedCertKey.Set` (namedcertkey_flag.go): parse `"cert,key:name,name"`.
///
/// The key/certificate part is split on the first `:`; the names part is split
/// on `,`. Empty segments of the names list are kept, like upstream.
pub fn parse_named_cert_key(value: &str) -> Result<NamedCertKey, String> {
    let cs: Vec<&str> = value.splitn(2, ':').collect();
    let (keycert, names) = if cs.len() == 2 {
        let names = cs[1].trim();
        if names.is_empty() {
            return Err("empty names list is not allowed".to_string());
        }
        (cs[0].trim(), Some(names))
    } else {
        (cs[0].trim(), None)
    };
    let parts: Vec<&str> = keycert.split(',').collect();
    if parts.len() != 2 {
        return Err("expected comma separated certificate and key file paths".to_string());
    }
    let mut parsed = NamedCertKey {
        names: Vec::new(),
        cert_file: parts[0].trim().to_string(),
        key_file: parts[1].trim().to_string(),
    };
    if let Some(names) = names {
        parsed.names = names.split(',').map(|n| n.trim().to_string()).collect();
    }
    Ok(parsed)
}

/// `netutils.ParseIPSloppy` (k8s.io/utils/net/parse.go): Go's `net.ParseIP`
/// with the leading-zero rejection removed. Approximated here: anything Go's
/// `ParseIP` accepts is accepted; additionally, IPv4 octets with leading zeros
/// are accepted and parsed as decimal.
pub fn parse_ip_sloppy(s: &str) -> Option<IpAddr> {
    if let Ok(ip) = s.parse::<IpAddr>() {
        return Some(ip);
    }
    let parts: Vec<&str> = s.split('.').collect();
    if parts.len() != 4 {
        return None;
    }
    let mut octets = [0u8; 4];
    for (i, part) in parts.iter().enumerate() {
        if part.is_empty() || !part.chars().all(|c| c.is_ascii_digit()) {
            return None;
        }
        let n: u16 = part.parse().ok()?;
        if n > 255 {
            return None;
        }
        octets[i] = n as u8;
    }
    Some(IpAddr::from(octets))
}

/// `getCertificateNames` (named_certificates.go): the explicit names of the
/// certificate are NOT used here; those are the flag's explicit names.
pub fn certificate_names(cert: &X509Certificate) -> Vec<String> {
    let mut names = Vec::new();
    let cn = cert
        .subject()
        .iter_common_name()
        .last()
        .and_then(|a| a.as_str().ok())
        .unwrap_or("");
    let cn_is_ip = parse_ip_sloppy(cn).is_some();
    let cn_is_valid_domain = cn == "*"
        || kubernetes_rs_common::validation::metav1::is_dns1123_subdomain(
            cn.strip_prefix("*.").unwrap_or(cn),
        )
        .is_empty();
    if !cn_is_ip && cn_is_valid_domain {
        names.push(cn.to_string());
    }
    if let Ok(Some(ext)) = cert.subject_alternative_name() {
        for gn in &ext.value.general_names {
            if let GeneralName::DNSName(name) = gn {
                names.push(name.to_string());
            }
        }
    }
    names
}

tokio::task_local! {
    /// The local (destination) IP of the connection whose TLS handshake is
    /// running. rustls' `ClientHello` does not expose it, so the accept path
    /// scopes it around the handshake for [`NamedCertResolver`]
    /// (`GetConfigForClient` reads `clientHello.Conn.LocalAddr()`).
    pub static CONNECTION_LOCAL_IP: IpAddr;
}

/// `tls.Config` name-match semantics (Go tls.go `getCertificate`): exact
/// match on the lowercased server name, then a wildcard on the first label
/// only, otherwise the default.
pub fn select_cert_index(map: &HashMap<String, usize>, default: usize, server_name: &str) -> usize {
    let name = server_name.to_ascii_lowercase();
    if name.is_empty() {
        return default;
    }
    if let Some(&idx) = map.get(&name) {
        return idx;
    }
    let mut labels: Vec<&str> = name.split('.').collect();
    if !labels.is_empty() {
        labels[0] = "*";
        let wildcard = labels.join(".");
        if let Some(&idx) = map.get(&wildcard) {
            return idx;
        }
    }
    default
}

/// The certificate selection table behind the TLS config, mirroring the
/// `NameToCertificate` map Go builds (plus the default certificate).
///
/// The first entry of `certs` is the default (serving certificate, or the
/// first *named* SNI certificate when there is no serving certificate).
/// SNI certificates that yield no names are not installed (`syncCerts`).
#[derive(Debug)]
pub struct NamedCertResolver {
    /// The serving certificate (if any) followed by every SNI certificate.
    pub certs: Vec<Arc<CertifiedKey>>,
    /// Explicit + extracted names → index into `certs`. Iteration order of
    /// this map is deliberately not relied on; the names themselves are the
    /// lookup keys.
    pub by_name: HashMap<String, usize>,
    /// The index of the default certificate in `certs`.
    pub default: usize,
}

impl NamedCertResolver {
    /// `BuildNamedCertificates` (named_certificates.go): iterate the SNI certs
    /// in reverse so that earlier certs take precedence in the names map, and
    /// let explicit names trump extracted names (both within one certificate
    /// and across certificates).
    pub fn build(
        default_cert: Option<Arc<CertifiedKey>>,
        sni_certs: &[(NamedCertKey, Arc<CertifiedKey>)],
    ) -> Result<Self, String> {
        let mut all: Vec<Arc<CertifiedKey>> = Vec::new();
        if let Some(c) = default_cert {
            all.push(c);
        }
        let sni_base = all.len();
        for (_, c) in sni_certs {
            all.push(c.clone());
        }

        let mut name_to_cert: HashMap<String, usize> = HashMap::new();
        let mut by_name_explicit: HashMap<String, usize> = HashMap::new();
        for (i, (nck, certified)) in sni_certs.iter().enumerate().rev() {
            let idx = sni_base + i;
            let cert_der = &certified.cert[0];
            let (_, x509_cert) = x509_parser::parse_x509_certificate(cert_der.as_ref())
                .map_err(|e| format!("invalid SNI cert keypair [{i}/{:?}]: {e}", nck.name()))?;
            if !nck.names.is_empty() {
                for name in &nck.names {
                    by_name_explicit.insert(name.clone(), idx);
                }
            } else {
                for name in certificate_names(&x509_cert) {
                    name_to_cert.insert(name, idx);
                }
            }
        }
        // Explicit names win over extracted ones (named_certificates.go:53-56).
        for (name, idx) in by_name_explicit {
            name_to_cert.insert(name, idx);
        }

        // `syncCerts` (tlsconfig.go) appends only the certificates present in
        // the resulting `NameToCertificate` map to `tls.Config.Certificates`:
        // an SNI certificate that contributes no name (e.g. IP-only CN/SANs and
        // no explicit names) is never installed, so it cannot become the
        // default. Keep the serving certificate (if any) first, then the named
        // SNI certificates in flag order, and remap the name indices.
        let mut certs: Vec<Arc<CertifiedKey>> = all[..sni_base].to_vec();
        let mut remap: HashMap<usize, usize> = HashMap::new();
        let mut named: Vec<usize> = name_to_cert.values().copied().collect();
        named.sort_unstable();
        named.dedup();
        for old_idx in named {
            remap.insert(old_idx, certs.len());
            certs.push(all[old_idx].clone());
        }
        for idx in name_to_cert.values_mut() {
            *idx = remap[idx];
        }

        Ok(Self {
            certs,
            by_name: name_to_cert,
            default: 0,
        })
    }
}

impl ResolvesServerCert for NamedCertResolver {
    fn resolve(&self, client_hello: rustls::server::ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        let name = client_hello.server_name().unwrap_or("");
        // `GetConfigForClient` (tlsconfig.go:102-119): when the client sent no
        // SNI, choose a certificate by the IP it connected to, if that IP is
        // specifically mapped by name (`NameToCertificate[host]`, exact match).
        if name.is_empty() {
            if let Ok(Some(idx)) = CONNECTION_LOCAL_IP
                .try_with(|ip| self.by_name.get(&ip.to_canonical().to_string()).copied())
            {
                return self.certs.get(idx).cloned();
            }
        }
        let idx = select_cert_index(&self.by_name, self.default, name);
        self.certs.get(idx).cloned()
    }
}

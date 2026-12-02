//! Unit tests moved from `src/secure_serving/sni.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use rustls::pki_types::{CertificateDer, PrivateKeyDer};
    pub use rustls::server::ResolvesServerCert;
    pub use rustls::sign::CertifiedKey;
    pub use std::collections::HashMap;
    pub use std::net::IpAddr;
    pub use std::sync::Arc;
    pub use x509_parser::prelude::{GeneralName, X509Certificate};
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_middleware::secure_serving::options::SecureServingOptions;
    use kubernetes_rs_middleware::secure_serving::sni::*;

    // ---- parse_named_cert_key (namedcertkey_flag.go Set)

    #[test]
    fn parser_no_names() {
        let p = parse_named_cert_key("example.crt,example.key").unwrap();
        assert!(p.names.is_empty());
        assert_eq!(p.cert_file, "example.crt");
        assert_eq!(p.key_file, "example.key");
    }

    #[test]
    fn parser_with_names() {
        let p = parse_named_cert_key("foo.crt,foo.key:*.foo.com,foo.com").unwrap();
        assert_eq!(p.cert_file, "foo.crt");
        assert_eq!(p.key_file, "foo.key");
        assert_eq!(p.names, vec!["*.foo.com", "foo.com"]);
    }

    #[test]
    fn parser_trims_whitespace() {
        let p = parse_named_cert_key("  a.crt , b.key : *.a.com , b.com ").unwrap();
        assert_eq!(p.cert_file, "a.crt");
        assert_eq!(p.key_file, "b.key");
        assert_eq!(p.names, vec!["*.a.com", "b.com"]);
    }

    #[test]
    fn parser_rejects_empty_names_list() {
        assert_eq!(
            parse_named_cert_key("foo.crt,foo.key:").unwrap_err(),
            "empty names list is not allowed"
        );
        assert_eq!(
            parse_named_cert_key(":").unwrap_err(),
            "empty names list is not allowed"
        );
    }

    #[test]
    fn parser_rejects_unbalanced_keycert() {
        // the key/certificate part must be exactly two comma-separated paths
        assert_eq!(
            parse_named_cert_key("a.crt,b.key,c.d").unwrap_err(),
            "expected comma separated certificate and key file paths"
        );
        assert_eq!(
            parse_named_cert_key("a.crt").unwrap_err(),
            "expected comma separated certificate and key file paths"
        );
    }

    #[test]
    fn parser_keeps_empty_name_segments() {
        // upstream keeps empty segments verbatim (strings.Split on ",")
        let p = parse_named_cert_key("a.crt,b.key:*.a.com,,b.com").unwrap();
        assert_eq!(p.names, vec!["*.a.com", "", "b.com"]);
    }

    // ---- String / Name

    #[test]
    fn string_and_name() {
        let p = parse_named_cert_key("example.crt,example.key").unwrap();
        assert_eq!(p.string(), "example.crt,example.key");
        assert_eq!(p.name(), "sni-serving-cert::example.crt::example.key");

        let p = parse_named_cert_key("foo.crt,foo.key:*.foo.com,foo.com").unwrap();
        assert_eq!(p.string(), "foo.crt,foo.key:*.foo.com,foo.com");
        assert_eq!(p.name(), "sni-serving-cert::foo.crt::foo.key");
    }

    // ---- parse_ip_sloppy (utils/net parse.go)

    #[test]
    fn parse_ip_sloppy_accepts_ipv4_and_leading_zeros() {
        assert_eq!(parse_ip_sloppy("1.2.3.4"), Some("1.2.3.4".parse().unwrap()));
        // leading zeros are tolerated and parsed as DECIMAL (not octal)
        assert_eq!(
            parse_ip_sloppy("010.1.2.3"),
            Some("10.1.2.3".parse().unwrap())
        );
        assert_eq!(parse_ip_sloppy("::1"), Some("::1".parse().unwrap()));
        assert_eq!(
            parse_ip_sloppy("2001:db8::1"),
            Some("2001:db8::1".parse().unwrap())
        );
    }

    #[test]
    fn parse_ip_sloppy_rejects_garbage() {
        assert_eq!(parse_ip_sloppy("256.1.2.3"), None);
        assert_eq!(parse_ip_sloppy("1.2.3.256"), None);
        assert_eq!(parse_ip_sloppy("1.2.3"), None);
        assert_eq!(parse_ip_sloppy("1.2.3.4.5"), None);
        assert_eq!(parse_ip_sloppy(""), None);
        assert_eq!(parse_ip_sloppy("a.b.c.d"), None);
    }

    // ---- certificate_names (named_certificates.go getCertificateNames)

    fn cert_der(cn: &str, sans: Vec<&str>) -> Vec<u8> {
        let mut p =
            rcgen::CertificateParams::new(sans.iter().map(|s| s.to_string()).collect::<Vec<_>>())
                .unwrap();
        p.distinguished_name = rcgen::DistinguishedName::new();
        if !cn.is_empty() {
            p.distinguished_name.push(rcgen::DnType::CommonName, cn);
        }
        let key = rcgen::KeyPair::generate().unwrap();
        p.self_signed(&key).unwrap().der().to_vec()
    }

    fn x509_from_der(der: &[u8]) -> X509Certificate<'_> {
        let (_, cert) = x509_parser::parse_x509_certificate(der).unwrap();
        cert
    }

    #[test]
    fn certificate_names_includes_valid_cn_and_sans() {
        let der = cert_der("example.com", vec!["bar.com"]);
        let x509 = x509_from_der(&der);
        let names = certificate_names(&x509);
        assert!(names.contains(&"example.com".to_string()), "{names:?}");
        assert!(names.contains(&"bar.com".to_string()), "{names:?}");
    }

    #[test]
    fn certificate_names_includes_star_cn_and_wildcard_cn() {
        let der = cert_der("*", vec![]);
        let x509 = x509_from_der(&der);
        assert!(certificate_names(&x509).contains(&"*".to_string()));

        let der = cert_der("*.example.com", vec![]);
        let x509 = x509_from_der(&der);
        assert!(certificate_names(&x509).contains(&"*.example.com".to_string()));
    }

    #[test]
    fn certificate_names_excludes_ip_cn() {
        let der = cert_der("1.2.3.4", vec![]);
        let x509 = x509_from_der(&der);
        assert!(certificate_names(&x509).is_empty());

        // leading-zero IP is still an IP: ParseIPSloppy must catch it
        let der = cert_der("010.1.2.3", vec![]);
        let x509 = x509_from_der(&der);
        assert!(certificate_names(&x509).is_empty());
    }

    #[test]
    fn certificate_names_includes_valid_domain_like_ip_string() {
        // "256.1.2.3" is not an IP (octet out of range) so the CN is valid
        let der = cert_der("256.1.2.3", vec![]);
        let x509 = x509_from_der(&der);
        assert!(certificate_names(&x509).contains(&"256.1.2.3".to_string()));
    }

    #[test]
    fn certificate_names_excludes_empty_and_invalid_cn() {
        let der = cert_der("", vec![]);
        let x509 = x509_from_der(&der);
        assert!(certificate_names(&x509).is_empty());

        let der = cert_der("not_valid_domain!", vec![]);
        let x509 = x509_from_der(&der);
        assert!(certificate_names(&x509).is_empty());
    }

    #[test]
    fn certificate_names_skips_ip_sans() {
        let der = cert_der("example.com", vec!["192.168.1.1"]);
        let x509 = x509_from_der(&der);
        let names = certificate_names(&x509);
        assert!(names.contains(&"example.com".to_string()), "{names:?}");
        assert!(!names.contains(&"192.168.1.1".to_string()), "{names:?}");
    }

    // ---- select_cert_index (Go tls.Config getCertificate)

    #[test]
    fn select_cert_index_exact_match_after_lowercasing() {
        let mut map = HashMap::new();
        map.insert("foo.com".to_string(), 1);
        assert_eq!(select_cert_index(&map, 0, "FOO.COM"), 1);
        assert_eq!(select_cert_index(&map, 0, "foo.com"), 1);
    }

    #[test]
    fn select_cert_index_wildcard_first_label_only() {
        let mut map = HashMap::new();
        map.insert("*.example.com".to_string(), 2);
        assert_eq!(select_cert_index(&map, 0, "foo.example.com"), 2);
        // wildcard only replaces the FIRST label: no match deeper
        assert_eq!(select_cert_index(&map, 0, "a.b.example.com"), 0);
        // a bare hostname cannot wildcard-match
        assert_eq!(select_cert_index(&map, 0, "example.com"), 0);
    }

    #[test]
    fn select_cert_index_falls_back_to_default() {
        let mut map = HashMap::new();
        map.insert("other.com".to_string(), 1);
        assert_eq!(select_cert_index(&map, 0, "unknown.com"), 0);
        assert_eq!(select_cert_index(&map, 0, ""), 0);
    }

    // ---- NamedCertKey::load (dynamic_serving_content.go loadCertKeyPair)

    fn write_pem_pair(dir: &tempfile::TempDir, cn: &str, sans: Vec<&str>) -> NamedCertKey {
        let mut p =
            rcgen::CertificateParams::new(sans.iter().map(|s| s.to_string()).collect::<Vec<_>>())
                .unwrap();
        p.distinguished_name = rcgen::DistinguishedName::new();
        if !cn.is_empty() {
            p.distinguished_name.push(rcgen::DnType::CommonName, cn);
        }
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = p.self_signed(&key).unwrap();
        let cert_file = dir.path().join(format!("cert-{cn}.pem"));
        let key_file = dir.path().join(format!("key-{cn}.pem"));
        std::fs::write(&cert_file, cert.pem()).unwrap();
        std::fs::write(&key_file, key.serialize_pem()).unwrap();
        NamedCertKey {
            names: vec![],
            cert_file: cert_file.to_string_lossy().into_owned(),
            key_file: key_file.to_string_lossy().into_owned(),
        }
    }

    #[test]
    fn load_reads_valid_files() {
        let dir = tempfile::tempdir().unwrap();
        let nck = write_pem_pair(&dir, "example.com", vec![]);
        let (certs, key) = nck.load().unwrap();
        assert_eq!(certs.len(), 1);
        assert!(!key.secret_der().is_empty());
    }

    #[test]
    fn load_missing_file_errors_with_path() {
        let dir = tempfile::tempdir().unwrap();
        let nck = NamedCertKey {
            names: vec![],
            cert_file: dir
                .path()
                .join("nonexistent.pem")
                .to_string_lossy()
                .into_owned(),
            key_file: dir
                .path()
                .join("also-nonexistent.pem")
                .to_string_lossy()
                .into_owned(),
        };
        let err = nck.load().unwrap_err();
        assert!(err.contains("open "), "{err}");
        assert!(err.contains("nonexistent.pem"), "{err}");
    }

    #[test]
    fn load_empty_files_errors_with_name() {
        let dir = tempfile::tempdir().unwrap();
        let cert_file = dir.path().join("cert.pem");
        let key_file = dir.path().join("key.pem");
        std::fs::write(&cert_file, "").unwrap();
        std::fs::write(&key_file, "").unwrap();
        let nck = NamedCertKey {
            names: vec![],
            cert_file: cert_file.to_string_lossy().into_owned(),
            key_file: key_file.to_string_lossy().into_owned(),
        };
        let err = nck.load().unwrap_err();
        assert_eq!(
            err,
            format!("missing content for serving cert {:?}", nck.name())
        );
    }

    #[test]
    fn load_missing_filenames_errors_with_missing_filename() {
        let nck = NamedCertKey {
            names: vec![],
            cert_file: String::new(),
            key_file: String::new(),
        };
        let err = nck.load().unwrap_err();
        assert_eq!(err, "missing filename for serving cert");
    }

    /// `loadCertKeyPair` -> `tls.X509KeyPair`: a key that does not belong to
    /// the certificate fails `ApplyTo`, not later at serve time.
    #[test]
    fn apply_to_rejects_mismatched_sni_cert_and_key() {
        let dir = tempfile::tempdir().unwrap();
        let a = write_pem_pair(&dir, "a.com", vec![]);
        let b = write_pem_pair(&dir, "b.com", vec![]);
        let mismatched = NamedCertKey {
            names: vec![],
            cert_file: a.cert_file.clone(),
            key_file: b.key_file.clone(),
        };
        let mut o = SecureServingOptions::new();
        o.bind_address = "127.0.0.1".parse().unwrap();
        o.bind_port = 0;
        o.listener = Some(std::net::TcpListener::bind("127.0.0.1:0").unwrap());
        o.sni_cert_keys = vec![mismatched];
        let err = o.apply_to().err().unwrap();
        assert!(
            err.starts_with("failed to load SNI cert and key: tls:"),
            "{err}"
        );
    }

    // ---- NamedCertResolver::build (BuildNamedCertificates)

    fn certified_key(nck: &NamedCertKey) -> Arc<CertifiedKey> {
        let (certs, key) = nck.load().unwrap();
        Arc::new(
            CertifiedKey::from_der(certs, key, &rustls::crypto::aws_lc_rs::default_provider())
                .unwrap(),
        )
    }

    #[test]
    fn build_serves_serving_cert_as_default_and_extracts_sni_names() {
        let dir = tempfile::tempdir().unwrap();
        let serving_nck = write_pem_pair(&dir, "serving.com", vec![]);
        let sni1 = write_pem_pair(&dir, "sni1.com", vec![]);
        let sni2 = write_pem_pair(&dir, "sni2.com", vec![]);
        let serving = certified_key(&serving_nck);
        let sni1_cert = certified_key(&sni1);
        let sni2_cert = certified_key(&sni2);
        let resolver =
            NamedCertResolver::build(Some(serving), &[(sni1, sni1_cert), (sni2, sni2_cert)])
                .unwrap();
        assert_eq!(resolver.default, 0);
        assert_eq!(resolver.certs.len(), 3);
        assert_eq!(*resolver.by_name.get("sni1.com").unwrap(), 1);
        assert_eq!(*resolver.by_name.get("sni2.com").unwrap(), 2);
        // the serving certificate is the default but is never named-indexed
        assert!(!resolver.by_name.contains_key("serving.com"));
    }

    /// `TestBuiltNamedCertificates` "ignore IPs" + `syncCerts`: an SNI cert
    /// whose CN and SANs are IPs yields no names, so it is not installed and
    /// cannot become the default when there is no serving certificate.
    #[test]
    fn build_does_not_install_unnamed_sni_cert_as_default() {
        let dir = tempfile::tempdir().unwrap();
        let ip_only = write_pem_pair(&dir, "1.2.3.4", vec!["1.2.3.4"]);
        let ip_cert = certified_key(&ip_only);
        let resolver = NamedCertResolver::build(None, &[(ip_only, ip_cert)]).unwrap();
        assert!(resolver.certs.is_empty());
        assert!(resolver.by_name.is_empty());
    }

    /// An unnamed SNI cert is skipped while named ones keep working; indices
    /// are remapped onto the compacted list.
    #[test]
    fn build_skips_unnamed_sni_cert_and_remaps_indices() {
        let dir = tempfile::tempdir().unwrap();
        let serving_nck = write_pem_pair(&dir, "serving.com", vec![]);
        let ip_only = write_pem_pair(&dir, "5.6.7.8", vec!["5.6.7.8"]);
        let named = write_pem_pair(&dir, "named.com", vec![]);
        let serving = certified_key(&serving_nck);
        let ip_cert = certified_key(&ip_only);
        let named_cert = certified_key(&named);
        let resolver = NamedCertResolver::build(
            Some(serving),
            &[(ip_only, ip_cert), (named, named_cert.clone())],
        )
        .unwrap();
        assert_eq!(resolver.certs.len(), 2);
        let idx = *resolver.by_name.get("named.com").unwrap();
        assert_eq!(idx, 1);
        assert!(Arc::ptr_eq(&resolver.certs[idx], &named_cert));
    }

    #[test]
    fn build_uses_first_sni_cert_as_default_without_serving_cert() {
        let dir = tempfile::tempdir().unwrap();
        let sni1 = write_pem_pair(&dir, "sni1.com", vec![]);
        let sni2 = write_pem_pair(&dir, "sni2.com", vec![]);
        let sni1_cert = certified_key(&sni1);
        let sni2_cert = certified_key(&sni2);
        let resolver =
            NamedCertResolver::build(None, &[(sni1, sni1_cert), (sni2, sni2_cert)]).unwrap();
        assert_eq!(resolver.default, 0);
        assert_eq!(resolver.certs.len(), 2);
        assert_eq!(*resolver.by_name.get("sni1.com").unwrap(), 0);
        assert_eq!(*resolver.by_name.get("sni2.com").unwrap(), 1);
    }

    #[test]
    fn build_explicit_names_replace_extracted_and_trump_extracted() {
        let dir = tempfile::tempdir().unwrap();
        // explicit names: the cert's own extracted CN is never indexed
        let explicit_nck = write_pem_pair(&dir, "explicit.com", vec![]);
        let explicit_nck = NamedCertKey {
            names: vec!["api.com".to_string()],
            ..explicit_nck
        };
        let explicit_cert = certified_key(&explicit_nck);
        // no explicit names: the CN becomes a name
        let extracted_nck = write_pem_pair(&dir, "api.com", vec![]);
        let extracted_cert = certified_key(&extracted_nck);
        let resolver = NamedCertResolver::build(
            None,
            &[
                (explicit_nck, explicit_cert),
                (extracted_nck, extracted_cert),
            ],
        )
        .unwrap();
        // explicit name wins over the extracted one across certificates
        assert_eq!(*resolver.by_name.get("api.com").unwrap(), 0);
        // the explicit cert's extracted CN is NOT indexed
        assert!(!resolver.by_name.contains_key("explicit.com"));
    }

    #[test]
    fn build_first_cert_wins_for_duplicate_names() {
        let dir = tempfile::tempdir().unwrap();
        let first = write_pem_pair(&dir, "dup.com", vec![]);
        let second = write_pem_pair(&dir, "dup.com", vec![]);
        let first_cert = certified_key(&first);
        let second_cert = certified_key(&second);
        let resolver =
            NamedCertResolver::build(None, &[(first, first_cert), (second, second_cert)]).unwrap();
        // iterating in reverse so the earlier cert takes precedence
        assert_eq!(*resolver.by_name.get("dup.com").unwrap(), 0);
    }
}

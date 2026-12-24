//! Unit tests moved from `src/controllers/cert_authority.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use anyhow::{anyhow, Context, Result};
    pub use chrono::Datelike;
    pub use kubernetes_rs_common::resources::KeyUsage;
    pub use rcgen::{
        Certificate, CertificateParams, CertificateSigningRequestParams, ExtendedKeyUsagePurpose,
        IsCa, KeyPair, KeyUsagePurpose,
    };
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_controller_certs::cert_authority::*;
    use rcgen::{BasicConstraints, CertificateParams, DnType, KeyPair};
    use x509_parser::prelude::*;
    // Disambiguate from `x509_parser::prelude::KeyUsage` (a different type that
    // the glob above also brings into scope).
    use kubernetes_rs_common::resources::KeyUsage;

    /// Generate a self-signed CA, returning `(cert_pem, key_pem)`.
    fn make_ca() -> (String, String) {
        let mut params = CertificateParams::new(Vec::new()).unwrap();
        params
            .distinguished_name
            .push(DnType::CommonName, "kubernetes-rs-test-ca");
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let key = KeyPair::generate().unwrap();
        let cert = params.self_signed(&key).unwrap();
        (cert.pem(), key.serialize_pem())
    }

    /// Generate a PKCS#10 CSR PEM for the given subject common name.
    fn make_csr(common_name: &str) -> String {
        let mut params = CertificateParams::new(Vec::new()).unwrap();
        params
            .distinguished_name
            .push(DnType::CommonName, common_name);
        let key = KeyPair::generate().unwrap();
        params.serialize_request(&key).unwrap().pem().unwrap()
    }

    fn parse<'a>(pem: &'a ::pem::Pem) -> X509Certificate<'a> {
        X509Certificate::from_der(pem.contents()).unwrap().1
    }

    #[test]
    fn sign_issues_cert_that_chains_to_the_ca() {
        let (ca_cert_pem, ca_key_pem) = make_ca();
        let ca = CertificateAuthority::from_pem(&ca_cert_pem, &ca_key_pem).unwrap();
        let csr = make_csr("system:node:node-1");

        let issued = ca
            .sign(
                &csr,
                &[KeyUsage::DigitalSignature, KeyUsage::ClientAuth],
                None,
            )
            .expect("signing an approved CSR must succeed");

        let issued_pem = ::pem::parse(&issued).expect("issued cert must be valid PEM");
        let ca_pem = ::pem::parse(&ca_cert_pem).unwrap();
        let leaf = parse(&issued_pem);
        let ca_x = parse(&ca_pem);

        // The leaf carries the requested subject.
        assert!(
            leaf.subject().to_string().contains("system:node:node-1"),
            "leaf subject must come from the CSR; got {}",
            leaf.subject()
        );
        // The leaf's issuer is the CA's subject — and its signature verifies
        // against the CA public key, i.e. it chains to the on-disk CA.
        assert_eq!(
            leaf.issuer().to_string(),
            ca_x.subject().to_string(),
            "leaf issuer DN must equal CA subject DN"
        );
        leaf.verify_signature(Some(ca_x.public_key()))
            .expect("issued leaf must be signed by the CA key");
    }

    /// `--cluster-signing-duration` is the cap and the default lifetime
    /// (signer.go `duration`).
    #[test]
    fn cluster_signing_duration_caps_lifetime() {
        let (ca_cert_pem, ca_key_pem) = make_ca();
        let ca = CertificateAuthority::from_pem(&ca_cert_pem, &ca_key_pem)
            .unwrap()
            .with_cert_ttl(std::time::Duration::from_secs(24 * 3600));
        let csr = make_csr("system:node:node-1");
        let usages = [KeyUsage::DigitalSignature, KeyUsage::ClientAuth];
        for (requested, want) in [
            (None, 24 * 3600),
            (Some(90 * 24 * 3600), 24 * 3600),
            (Some(3600), 3600),
        ] {
            let issued = ca.sign(&csr, &usages, requested).unwrap();
            let pem = ::pem::parse(&issued).unwrap();
            let leaf = parse(&pem);
            let v = leaf.validity();
            // PermissiveSigningPolicy: NotBefore is backdated 5m; NotAfter
            // only for lifetimes of 8h or more (policies.go:68-96).
            let span = v.not_after.timestamp() - v.not_before.timestamp();
            let extra = if want < 8 * 3600 { 300 } else { 0 };
            assert_eq!(span, want + extra, "requested {requested:?}");
        }
    }

    #[test]
    fn sign_applies_usages_from_spec_not_csr() {
        let (ca_cert_pem, ca_key_pem) = make_ca();
        let ca = CertificateAuthority::from_pem(&ca_cert_pem, &ca_key_pem).unwrap();
        let csr = make_csr("serving.example.com");

        let issued = ca
            .sign(
                &csr,
                &[
                    KeyUsage::DigitalSignature,
                    KeyUsage::KeyEncipherment,
                    KeyUsage::ServerAuth,
                ],
                Some(3600),
            )
            .unwrap();

        let issued_pem = ::pem::parse(&issued).unwrap();
        let leaf = parse(&issued_pem);

        let eku = leaf
            .extended_key_usage()
            .unwrap()
            .expect("issued cert must carry extended key usage")
            .value;
        assert!(
            eku.server_auth,
            "server auth EKU must be set from spec.usages"
        );
        assert!(
            !eku.client_auth,
            "client auth must NOT be set (not requested)"
        );

        let ku = leaf
            .key_usage()
            .unwrap()
            .expect("issued cert must carry key usage")
            .value;
        assert!(ku.digital_signature(), "digital signature KU must be set");
        assert!(ku.key_encipherment(), "key encipherment KU must be set");
    }

    #[test]
    fn sign_rejects_a_malformed_request() {
        let (ca_cert_pem, ca_key_pem) = make_ca();
        let ca = CertificateAuthority::from_pem(&ca_cert_pem, &ca_key_pem).unwrap();
        let err = ca.sign(
            "-----BEGIN CERTIFICATE REQUEST-----\nnot-a-csr\n-----END CERTIFICATE REQUEST-----\n",
            &[KeyUsage::ClientAuth],
            None,
        );
        assert!(err.is_err(), "a malformed CSR must be rejected, not signed");
    }

    const CA_END: i64 = 10_000_000;

    // Ports of authority/policies_test.go TestPermissiveSigningPolicy cases.
    #[test]
    fn signing_policy_long_lived_backdates_both_ends() {
        let now = 1_000_000;
        let (nb, na) = signing_policy_window(now, 24 * 3600, CA_END).unwrap();
        assert_eq!(nb, now - 300);
        assert_eq!(na, now + 24 * 3600 - 300);
    }

    #[test]
    fn signing_policy_short_lived_does_not_backdate_end() {
        let now = 1_000_000;
        let (nb, na) = signing_policy_window(now, 3600, CA_END).unwrap();
        assert_eq!(nb, now - 300);
        assert_eq!(na, now + 3600);
    }

    #[test]
    fn signing_policy_short_threshold_boundary() {
        let now = 1_000_000;
        let (_, na) = signing_policy_window(now, SHORT_SECS, CA_END).unwrap();
        assert_eq!(na, now + SHORT_SECS - 300);
    }

    #[test]
    fn signing_policy_caps_not_after_to_signer() {
        let now = 1_000_000;
        let (_, na) = signing_policy_window(now, 365 * 86400, now + 3600).unwrap();
        assert_eq!(na, now + 3600);
    }

    #[test]
    fn signing_policy_rejects_expired_signer() {
        let now = 1_000_000;
        // NotBefore (now-5m) is at or after the signer's NotAfter.
        let e = signing_policy_window(now, 3600, now - 1000).unwrap_err();
        assert!(e.to_string().contains("the signer has expired"), "{e}");
        // NotBefore is before NotAfter but now is not.
        let e = signing_policy_window(now, 3600, now - 1).unwrap_err();
        assert!(e.to_string().contains("refusing to sign"), "{e}");
        let e = signing_policy_window(now, 3600, now).unwrap_err();
        assert!(e.to_string().contains("refusing to sign"), "{e}");
    }

    // Port of signer_test.go duration cases.
    #[test]
    fn signing_policy_duration_clamps() {
        let ttl = 365 * 86400;
        assert_eq!(signing_duration(None, ttl), ttl);
        assert_eq!(signing_duration(Some(3600), ttl), 3600);
        assert_eq!(signing_duration(Some(i32::MAX), ttl), ttl);
        assert_eq!(signing_duration(Some(1), ttl), 600);
        assert_eq!(signing_duration(Some(-5), ttl), 600);
        assert_eq!(signing_duration(Some(600), ttl), 600);
    }

    #[test]
    fn signing_policy_sign_end_to_end_caps_at_ca_not_after() {
        let ca_key = KeyPair::generate().unwrap();
        let mut p = CertificateParams::new(vec![]).unwrap();
        p.is_ca = IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        p.not_before = unix_to_dt(chrono::Utc::now().timestamp() - 3600).unwrap();
        let ca_end = chrono::Utc::now().timestamp() + 2 * 86400;
        p.not_after = unix_to_dt(ca_end).unwrap();
        let ca_cert = p.self_signed(&ca_key).unwrap();
        let ca = CertificateAuthority::from_pem(&ca_cert.pem(), &ca_key.serialize_pem()).unwrap();

        let leaf_key = KeyPair::generate().unwrap();
        let csr = CertificateParams::new(vec!["x".into()])
            .unwrap()
            .serialize_request(&leaf_key)
            .unwrap()
            .pem()
            .unwrap();
        let pem = ca.sign(&csr, &[KeyUsage::ServerAuth], None).unwrap();
        let der = ::pem::parse(pem).unwrap();
        let (_, cert) = X509Certificate::from_der(der.contents()).unwrap();
        let v = cert.validity();
        assert_eq!(v.not_after.timestamp(), ca_end);
        assert!(v.not_before.timestamp() <= chrono::Utc::now().timestamp() - 290);
    }

    // Port of upstream TestKeyUsagesFromStrings
    // (pkg/controller/certificates/authority/policies_test.go:28-93).
    fn ku(v: &[&str]) -> Vec<KeyUsage> {
        v.iter()
            .map(|s| serde_json::from_value(serde_json::json!(s)).unwrap())
            .collect()
    }

    #[test]
    fn map_usages_signing_is_digital_signature() {
        let (k, e) = map_usages(&ku(&["signing"])).unwrap();
        assert_eq!(k, vec![KeyUsagePurpose::DigitalSignature]);
        assert!(e.is_empty());
    }

    #[test]
    fn map_usages_client_auth_dedups() {
        let (k, e) = map_usages(&ku(&["client auth", "client auth"])).unwrap();
        assert!(k.is_empty());
        assert_eq!(e, vec![ExtendedKeyUsagePurpose::ClientAuth]);
    }

    #[test]
    fn map_usages_cert_sign_encipher_only() {
        let (k, e) = map_usages(&ku(&["cert sign", "encipher only"])).unwrap();
        assert_eq!(
            k,
            vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::EncipherOnly]
        );
        assert!(e.is_empty());
    }

    #[test]
    fn map_usages_ocsp_smime_sorted_like_go() {
        let (k, e) = map_usages(&ku(&[
            "ocsp signing",
            "crl sign",
            "s/mime",
            "content commitment",
        ]))
        .unwrap();
        assert_eq!(
            k,
            vec![KeyUsagePurpose::CrlSign, KeyUsagePurpose::ContentCommitment]
        );
        // ExtKeyUsageEmailProtection (4) sorts before ExtKeyUsageOCSPSigning (9).
        assert_eq!(
            e,
            vec![
                ExtendedKeyUsagePurpose::EmailProtection,
                ExtendedKeyUsagePurpose::OcspSigning
            ]
        );
    }

    #[test]
    fn map_usages_ipsec_and_sgc_are_mapped_not_dropped() {
        let (_, e) = map_usages(&ku(&[
            "netscape sgc",
            "microsoft sgc",
            "ipsec user",
            "ipsec tunnel",
            "ipsec end system",
        ]))
        .unwrap();
        assert_eq!(e.len(), 5);
    }

    #[test]
    fn map_usages_unsupported_string_errors() {
        let err = map_usages(&ku(&["unsupported string", "server auth", "other"])).unwrap_err();
        assert_eq!(
            err.to_string(),
            r#"unrecognized usage values: ["unsupported string", "other"]"#
        );
    }

    #[test]
    fn sign_fails_on_unrecognized_usage_and_emits_ocsp_eku() {
        let (ca_cert_pem, ca_key_pem) = make_ca();
        let ca = CertificateAuthority::from_pem(&ca_cert_pem, &ca_key_pem).unwrap();
        let csr = make_csr("x");
        assert!(ca.sign(&csr, &ku(&["bogus"]), None).is_err());
        let issued = ca.sign(&csr, &ku(&["ocsp signing"]), None).unwrap();
        let der = ::pem::parse(&issued).unwrap();
        let leaf = parse(&der);
        let eku = leaf.extended_key_usage().unwrap().unwrap().value;
        assert!(eku.ocsp_signing);
    }

    // ---- CA reload: ca_provider.go `currentCA` / dynamic_serving_content.go ----

    fn write_ca(dir: &std::path::Path, cert: &str, key: &str) {
        std::fs::write(dir.join("ca.crt"), cert).unwrap();
        std::fs::write(dir.join("ca.key"), key).unwrap();
    }

    fn files_ca(dir: &std::path::Path) -> anyhow::Result<CertificateAuthority> {
        CertificateAuthority::from_files(
            dir.join("ca.crt").to_str().unwrap(),
            dir.join("ca.key").to_str().unwrap(),
        )
    }

    /// The issuer CN of the leaf the CA signs now.
    fn issuer_cn(ca: &CertificateAuthority) -> anyhow::Result<String> {
        let leaf = ca.sign(&make_csr("leaf"), &[KeyUsage::ClientAuth], None)?;
        let pem = ::pem::parse(leaf).unwrap();
        let cert = parse(&pem);
        let cn = cert
            .issuer()
            .iter_common_name()
            .next()
            .unwrap()
            .as_str()
            .unwrap()
            .to_string();
        Ok(cn)
    }

    fn make_named_ca(cn: &str) -> (String, String) {
        let mut params = CertificateParams::new(Vec::new()).unwrap();
        params.distinguished_name.push(DnType::CommonName, cn);
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let key = KeyPair::generate().unwrap();
        (params.self_signed(&key).unwrap().pem(), key.serialize_pem())
    }

    #[test]
    fn rotated_ca_files_are_used_for_the_next_signature() {
        let dir = tempfile::tempdir().unwrap();
        let (c1, k1) = make_named_ca("ca-one");
        write_ca(dir.path(), &c1, &k1);
        let ca = files_ca(dir.path()).unwrap();
        assert_eq!(issuer_cn(&ca).unwrap(), "ca-one");

        let (c2, k2) = make_named_ca("ca-two");
        write_ca(dir.path(), &c2, &k2);
        ca.reload_from_files().unwrap();
        assert_eq!(issuer_cn(&ca).unwrap(), "ca-two");
    }

    #[test]
    fn failed_reload_keeps_the_old_ca() {
        let dir = tempfile::tempdir().unwrap();
        let (c1, k1) = make_named_ca("ca-one");
        write_ca(dir.path(), &c1, &k1);
        let ca = files_ca(dir.path()).unwrap();

        // New certificate, old key: `tls.X509KeyPair` rejects the pair.
        let (c2, _k2) = make_named_ca("ca-two");
        write_ca(dir.path(), &c2, &k1);
        let err = ca.reload_from_files().unwrap_err();
        assert!(format!("{err:#}").contains("does not match"), "{err:#}");
        assert_eq!(issuer_cn(&ca).unwrap(), "ca-one");

        // Garbage and empty files keep the old CA too.
        write_ca(dir.path(), "not pem", "not pem");
        assert!(ca.reload_from_files().is_err());
        write_ca(dir.path(), "", "");
        assert!(ca.reload_from_files().is_err());
        assert_eq!(issuer_cn(&ca).unwrap(), "ca-one");

        // The matching pair arrives: picked up.
        let (c3, k3) = make_named_ca("ca-three");
        write_ca(dir.path(), &c3, &k3);
        ca.reload_from_files().unwrap();
        assert_eq!(issuer_cn(&ca).unwrap(), "ca-three");
    }

    #[test]
    fn ca_file_must_hold_exactly_one_certificate() {
        let dir = tempfile::tempdir().unwrap();
        let (c1, k1) = make_named_ca("ca-one");
        let (c2, _) = make_named_ca("ca-two");
        write_ca(dir.path(), &format!("{c1}{c2}"), &k1);
        let err = files_ca(dir.path()).err().unwrap();
        assert!(
            format!("{err:#}").contains("expected 1 certificate, found 2"),
            "{err:#}"
        );

        // A reload to two certificates: the pair loads (first cert matches the
        // key) but `currentCA` fails to parse it, so signing errors until the
        // file is fixed; the old CA is not lost.
        write_ca(dir.path(), &c1, &k1);
        let ca = files_ca(dir.path()).unwrap();
        write_ca(dir.path(), &format!("{c1}{c2}"), &k1);
        ca.reload_from_files().unwrap();
        let err = issuer_cn(&ca).unwrap_err();
        assert!(
            format!("{err:#}").contains("expected 1 certificate, found 2"),
            "{err:#}"
        );
        write_ca(dir.path(), &c1, &k1);
        ca.reload_from_files().unwrap();
        assert_eq!(issuer_cn(&ca).unwrap(), "ca-one");
    }

    #[test]
    fn empty_ca_file_names_are_rejected() {
        assert!(CertificateAuthority::from_files("", "").is_err());
    }

    #[tokio::test]
    async fn reloader_task_picks_up_rotated_files() {
        let dir = tempfile::tempdir().unwrap();
        let (c1, k1) = make_named_ca("ca-one");
        write_ca(dir.path(), &c1, &k1);
        let ca = files_ca(dir.path()).unwrap();
        let task = ca.run_reloader().unwrap();
        // Let the watch be established before rotating.
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;

        // Cert first, key second: the intermediate mismatch is skipped and
        // the key's event completes the rotation.
        let (c2, k2) = make_named_ca("ca-two");
        std::fs::write(dir.path().join("ca.crt"), &c2).unwrap();
        std::fs::write(dir.path().join("ca.key"), &k2).unwrap();
        let mut got = String::new();
        for _ in 0..100 {
            got = issuer_cn(&ca).unwrap();
            if got == "ca-two" {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        task.abort();
        assert_eq!(got, "ca-two");
    }

    // ---- CA key formats (`keyutil.ParsePrivateKeyPEM` accepts PKCS1, SEC1, PKCS8)
    // and the leaf's Authority Key Identifier ----

    fn fixture(name: &str) -> String {
        std::fs::read_to_string(format!(
            "{}/tests/it/testdata/ca_formats/{name}",
            env!("CARGO_MANIFEST_DIR")
        ))
        .unwrap()
    }

    #[test]
    fn ca_keys_in_pkcs1_sec1_and_pkcs8_load_and_sign() {
        let mut failures: Vec<String> = Vec::new();
        for (cert, key, cn) in [
            ("rsa.crt", "rsa1.key", "rsa-ca"), // PKCS#1 RSA PRIVATE KEY
            ("rsa.crt", "rsa8.key", "rsa-ca"), // PKCS#8
            ("ec.crt", "ec1.key", "ec-ca"),    // SEC1 EC PRIVATE KEY
        ] {
            let ca = match CertificateAuthority::from_pem(&fixture(cert), &fixture(key)) {
                Ok(ca) => ca,
                Err(e) => {
                    failures.push(format!("{cert}/{key}: {e:#}"));
                    continue;
                }
            };
            assert_eq!(issuer_cn(&ca).unwrap(), cn, "{cert}/{key}");
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// `ParsePrivateKeyPEM` reads on past a key block it cannot parse.
    #[test]
    fn a_malformed_key_block_before_the_key_is_passed_over() {
        for (cert, key) in [("rsa.crt", "rsa1.key"), ("ec.crt", "ec1.key")] {
            for tag in ["PRIVATE KEY", "RSA PRIVATE KEY", "EC PRIVATE KEY"] {
                let bad = format!("-----BEGIN {tag}-----\nAAAA\n-----END {tag}-----\n");
                let both = bad + &fixture(key);
                CertificateAuthority::from_pem(&fixture(cert), &both)
                    .unwrap_or_else(|e| panic!("{tag} before {key}: {e:#}"));
            }
        }
    }

    /// A secret volume rotates by swapping the `..data` symlink to a new
    /// timestamped directory and removing the old one (kubelet `AtomicWriter`,
    /// pkg/volume/util/atomic_writer.go).
    #[tokio::test]
    async fn reloader_follows_a_projected_volume_rotation() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let publish = |stamp: &str, cn: &str| {
            let (cert, key) = make_named_ca(cn);
            std::fs::create_dir(root.join(stamp)).unwrap();
            write_ca(&root.join(stamp), &cert, &key);
            symlink(stamp, root.join("..data_tmp")).unwrap();
            std::fs::rename(root.join("..data_tmp"), root.join("..data")).unwrap();
        };
        publish("..2026_12_14_000001", "ca-one");
        for name in ["ca.crt", "ca.key"] {
            symlink(format!("..data/{name}"), root.join(name)).unwrap();
        }
        let ca = files_ca(root).unwrap();
        let task = ca.run_reloader().unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert_eq!(issuer_cn(&ca).unwrap(), "ca-one");

        // Twice: the second swap needs the watch re-added after the first.
        for (old, new, cn) in [
            ("..2026_12_14_000001", "..2026_12_14_000002", "ca-two"),
            ("..2026_12_14_000002", "..2026_12_14_000003", "ca-three"),
        ] {
            publish(new, cn);
            std::fs::remove_dir_all(root.join(old)).unwrap();
            let mut got = String::new();
            for _ in 0..100 {
                got = issuer_cn(&ca).unwrap();
                if got == cn {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
            assert_eq!(got, cn);
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        }
        task.abort();
    }

    /// The same for CA certificates made outside this codebase (openssl), which
    /// carry their own Subject Key Identifier.
    #[test]
    fn leaf_authority_key_identifier_matches_an_external_cas_subject_key_identifier() {
        for (cert, key) in [("rsa.crt", "rsa1.key"), ("ec.crt", "ec1.key")] {
            assert_aki_is_ski(&fixture(cert), &fixture(key));
        }
    }

    #[test]
    fn leaf_authority_key_identifier_is_the_cas_subject_key_identifier() {
        // x509.CreateCertificate sets the leaf's AuthorityKeyId to the parent's
        // SubjectKeyId (when the parent has one).
        let (cert_pem, key_pem) = make_ca();
        assert_aki_is_ski(&cert_pem, &key_pem);
    }

    fn assert_aki_is_ski(cert_pem: &str, key_pem: &str) {
        let ca = CertificateAuthority::from_pem(cert_pem, key_pem).unwrap();
        let leaf = ca
            .sign(&make_csr("leaf"), &[KeyUsage::ClientAuth], None)
            .unwrap();
        let ca_der = ::pem::parse(cert_pem).unwrap();
        let leaf_der = ::pem::parse(leaf).unwrap();
        let ca_x = parse(&ca_der);
        let leaf_x = parse(&leaf_der);
        let ski = ca_x
            .iter_extensions()
            .find_map(|e| match e.parsed_extension() {
                ParsedExtension::SubjectKeyIdentifier(k) => Some(k.0.to_vec()),
                _ => None,
            });
        let aki = leaf_x
            .iter_extensions()
            .find_map(|e| match e.parsed_extension() {
                ParsedExtension::AuthorityKeyIdentifier(k) => {
                    k.key_identifier.as_ref().map(|k| k.0.to_vec())
                }
                _ => None,
            });
        assert!(ski.is_some(), "the fixture CA carries an SKI");
        assert_eq!(aki, ski);
    }
}

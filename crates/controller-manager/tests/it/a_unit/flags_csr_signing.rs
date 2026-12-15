//! Cases for `CSRSigningControllerOptions.Validate` (csrsigningcontroller.go:78-120).

use clap::Parser;
use kubernetes_rs_controller_manager::flags_csr_signing::CsrSigningFlags;

#[derive(Parser)]
struct Wrap {
    #[command(flatten)]
    f: CsrSigningFlags,
}

fn parse(a: &[&str]) -> CsrSigningFlags {
    let mut v = vec!["cm"];
    v.extend(a);
    Wrap::try_parse_from(v).unwrap().f
}

#[test]
fn no_flags_is_valid() {
    let f = parse(&[]);
    assert!(f.validate(None, None).is_empty());
    assert!(f.given().is_empty());
}

#[test]
fn cert_and_key_must_come_together() {
    let e = parse(&["--cluster-signing-kubelet-serving-cert-file=/c"]).validate(None, None);
    assert_eq!(
        e,
        vec!["\"cluster-signing-kubelet-serving\": cannot specify cert without key"]
    );
    let e = parse(&["--cluster-signing-legacy-unknown-key-file=/k"]).validate(None, None);
    assert_eq!(
        e,
        vec!["\"cluster-signing-legacy-unknown\": cannot specify key without cert"]
    );
    let ok = parse(&[
        "--cluster-signing-kube-apiserver-client-cert-file=/c",
        "--cluster-signing-kube-apiserver-client-key-file=/k",
    ]);
    assert!(ok.validate(None, None).is_empty());
    assert_eq!(
        ok.given(),
        vec![
            "--cluster-signing-kube-apiserver-client-cert-file",
            "--cluster-signing-kube-apiserver-client-key-file"
        ]
    );
}

#[test]
fn single_ca_conflicts_with_specific_files() {
    let f = parse(&[
        "--cluster-signing-kubelet-client-cert-file=/c",
        "--cluster-signing-kubelet-client-key-file=/k",
    ]);
    let e = f.validate(Some("/ca"), None);
    assert!(e[0].starts_with("cannot specify --cluster-signing-{cert,key}-file and other"));
    assert!(f.validate(None, None).is_empty());
}

/// certificates.go anySpecificFilesSet + get*SignerFiles: signers without files
/// are skipped once any per-signer file is set.
#[test]
fn signer_files_lists_only_configured_signers() {
    assert!(!parse(&[]).any_specific_files_set());
    assert!(parse(&[]).signer_files().is_empty());
    let f = parse(&[
        "--cluster-signing-kubelet-client-cert-file=/c",
        "--cluster-signing-kubelet-client-key-file=/k",
    ]);
    assert!(f.any_specific_files_set());
    assert_eq!(
        f.signer_files(),
        vec![(
            "kubernetes.io/kube-apiserver-client-kubelet",
            "/c".to_string(),
            "/k".to_string()
        )]
    );
}

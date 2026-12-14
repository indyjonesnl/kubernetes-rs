//! Per-signer `--cluster-signing-*-{cert,key}-file` flags (CM#1 #4854).
//!
//! Ported from `cmd/kube-controller-manager/app/options/csrsigningcontroller.go`
//! (`AddFlags` :36-47, `Validate` :78-120, `csrSigningFilesValid`). The
//! signing controller applies them via `signer_files` (certificates.go
//! `get*SignerFiles`): when any per-signer file is set the shared CA is used for
//! no signer, and a signer without its own files is skipped.

use clap::Args;

#[derive(Args, Debug, Clone, Default, PartialEq)]
pub struct CsrSigningFlags {
    /// `--cluster-signing-kubelet-serving-cert-file`.
    #[arg(long = "cluster-signing-kubelet-serving-cert-file")]
    pub kubelet_serving_cert_file: Option<String>,

    /// `--cluster-signing-kubelet-serving-key-file`.
    #[arg(long = "cluster-signing-kubelet-serving-key-file")]
    pub kubelet_serving_key_file: Option<String>,

    /// `--cluster-signing-kubelet-client-cert-file`.
    #[arg(long = "cluster-signing-kubelet-client-cert-file")]
    pub kubelet_client_cert_file: Option<String>,

    /// `--cluster-signing-kubelet-client-key-file`.
    #[arg(long = "cluster-signing-kubelet-client-key-file")]
    pub kubelet_client_key_file: Option<String>,

    /// `--cluster-signing-kube-apiserver-client-cert-file`.
    #[arg(long = "cluster-signing-kube-apiserver-client-cert-file")]
    pub kube_apiserver_client_cert_file: Option<String>,

    /// `--cluster-signing-kube-apiserver-client-key-file`.
    #[arg(long = "cluster-signing-kube-apiserver-client-key-file")]
    pub kube_apiserver_client_key_file: Option<String>,

    /// `--cluster-signing-legacy-unknown-cert-file`.
    #[arg(long = "cluster-signing-legacy-unknown-cert-file")]
    pub legacy_unknown_cert_file: Option<String>,

    /// `--cluster-signing-legacy-unknown-key-file`.
    #[arg(long = "cluster-signing-legacy-unknown-key-file")]
    pub legacy_unknown_key_file: Option<String>,
}

fn set(v: &Option<String>) -> bool {
    v.as_deref().is_some_and(|s| !s.is_empty())
}

impl CsrSigningFlags {
    fn pairs(&self) -> [(&'static str, &Option<String>, &Option<String>); 4] {
        [
            (
                "kubelet-serving",
                &self.kubelet_serving_cert_file,
                &self.kubelet_serving_key_file,
            ),
            (
                "kubelet-client",
                &self.kubelet_client_cert_file,
                &self.kubelet_client_key_file,
            ),
            (
                "kube-apiserver-client",
                &self.kube_apiserver_client_cert_file,
                &self.kube_apiserver_client_key_file,
            ),
            (
                "legacy-unknown",
                &self.legacy_unknown_cert_file,
                &self.legacy_unknown_key_file,
            ),
        ]
    }

    /// `Validate()`: each signer needs both or neither file, and the
    /// single-CA flags cannot be combined with any per-signer file. The
    /// quoted names reproduce upstream's (including its mislabelled
    /// kubelet-client / kube-apiserver entries, csrsigningcontroller.go:84-89).
    pub fn validate(&self, cluster_cert: Option<&str>, cluster_key: Option<&str>) -> Vec<String> {
        let mut errs = Vec::new();
        let labels = [
            "cluster-signing-kubelet-serving",
            "cluster-signing-kube-apiserver-client",
            "cluster-signing-kube-apiserver",
            "cluster-signing-legacy-unknown",
        ];
        for ((_, cert, key), label) in self.pairs().into_iter().zip(labels) {
            match (set(cert), set(key)) {
                (false, true) => errs.push(format!("\"{label}\": cannot specify key without cert")),
                (true, false) => errs.push(format!("\"{label}\": cannot specify cert without key")),
                _ => {}
            }
        }
        let single = cluster_cert.is_some_and(|s| !s.is_empty())
            || cluster_key.is_some_and(|s| !s.is_empty());
        let any_specific = self.pairs().into_iter().any(|(_, c, k)| set(c) || set(k));
        if single && any_specific {
            errs.push(
                "cannot specify --cluster-signing-{cert,key}-file and other --cluster-signing-*-file flags at the same time"
                    .to_string(),
            );
        }
        errs
    }

    /// `anySpecificFilesSet` (certificates.go:148-153): any per-signer cert or key set.
    pub fn any_specific_files_set(&self) -> bool {
        self.pairs().into_iter().any(|(_, c, k)| set(c) || set(k))
    }

    /// The per-signer (signerName, certFile, keyFile) triples with at least one
    /// file set, i.e. the signers whose controller upstream starts when
    /// `anySpecificFilesSet` (`get*SignerFiles`, certificates.go:155-185). Order
    /// follows certificates.go:67-125. Signers with neither file are skipped.
    pub fn signer_files(&self) -> Vec<(&'static str, String, String)> {
        use crate::controllers::csr_signer_verify::{
            KUBELET_SERVING_SIGNER_NAME, KUBE_APISERVER_CLIENT_KUBELET_SIGNER_NAME,
            KUBE_APISERVER_CLIENT_SIGNER_NAME, LEGACY_UNKNOWN_SIGNER_NAME,
        };
        let names = [
            KUBELET_SERVING_SIGNER_NAME,
            KUBE_APISERVER_CLIENT_KUBELET_SIGNER_NAME,
            KUBE_APISERVER_CLIENT_SIGNER_NAME,
            LEGACY_UNKNOWN_SIGNER_NAME,
        ];
        self.pairs()
            .into_iter()
            .zip(names)
            .filter(|((_, c, k), _)| set(c) || set(k))
            .map(|((_, c, k), name)| {
                (
                    name,
                    c.clone().unwrap_or_default(),
                    k.clone().unwrap_or_default(),
                )
            })
            .collect()
    }

    /// Per-signer flags that were set (now honoured: see `signer_files`).
    pub fn given(&self) -> Vec<&'static str> {
        let mut out = Vec::new();
        if set(&self.kubelet_serving_cert_file) {
            out.push("--cluster-signing-kubelet-serving-cert-file");
        }
        if set(&self.kubelet_serving_key_file) {
            out.push("--cluster-signing-kubelet-serving-key-file");
        }
        if set(&self.kubelet_client_cert_file) {
            out.push("--cluster-signing-kubelet-client-cert-file");
        }
        if set(&self.kubelet_client_key_file) {
            out.push("--cluster-signing-kubelet-client-key-file");
        }
        if set(&self.kube_apiserver_client_cert_file) {
            out.push("--cluster-signing-kube-apiserver-client-cert-file");
        }
        if set(&self.kube_apiserver_client_key_file) {
            out.push("--cluster-signing-kube-apiserver-client-key-file");
        }
        if set(&self.legacy_unknown_cert_file) {
            out.push("--cluster-signing-legacy-unknown-cert-file");
        }
        if set(&self.legacy_unknown_key_file) {
            out.push("--cluster-signing-legacy-unknown-key-file");
        }
        out
    }
}

//! `validateProjectionSources`' `clusterTrustBundle` and `podCertificate`
//! checks (`pkg/apis/core/validation/validation.go:1233-1325`, release-1.35).

use kubernetes_rs_common::resources::pod::Pod;
use kubernetes_rs_validation::pod::validate_pod_create;
use serde_json::{json, Value};

fn errs(source: Value) -> Vec<String> {
    let pod: Pod = serde_json::from_value(json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": "p", "namespace": "default"},
        "spec": {
            "containers": [{"name": "c", "image": "nginx",
                            "imagePullPolicy": "Always",
                            "terminationMessagePolicy": "File"}],
            "restartPolicy": "Always",
            "dnsPolicy": "ClusterFirst",
            "volumes": [{"name": "v", "projected": {"sources": [source]}}]
        }
    }))
    .expect("must decode");
    validate_pod_create(&pod, false)
        .iter()
        .map(|e| e.to_string())
        .filter(|e| e.starts_with("spec.volumes"))
        .collect()
}

const PATH: &str = "spec.volumes[0].projected.sources[0]";

fn has(errors: &[String], field: &str, detail: &str) -> bool {
    errors
        .iter()
        .any(|e| e.starts_with(&format!("{PATH}.{field}: ")) && e.contains(detail))
}

#[test]
fn cluster_trust_bundle_names_follow_the_signer_prefix() {
    for name in ["Bad_Name", "example.com:signer:Bad_Name"] {
        let e = errs(json!({"clusterTrustBundle": {"name": name, "path": "ca"}}));
        assert!(
            has(
                &e,
                "clusterTrustBundle.name",
                "not a valid clustertrustbundlename: "
            ),
            "{name}: {e:?}"
        );
    }
    for name in ["plain-name", "example.com:signer:abc"] {
        let e = errs(json!({"clusterTrustBundle": {"name": name, "path": "ca"}}));
        assert!(e.is_empty(), "{name}: {e:?}");
    }
}

#[test]
fn cluster_trust_bundle_signer_name_and_selector_are_validated() {
    let e = errs(json!({"clusterTrustBundle": {
        "signerName": "no-slash",
        "labelSelector": {"matchLabels": {"a": "not a value"}},
        "path": "ca"
    }}));
    assert!(has(&e, "clusterTrustBundle.signerName", ""), "{e:?}");
    assert!(
        has(&e, "clusterTrustBundle.labelSelector.matchLabels", ""),
        "{e:?}"
    );
}

#[test]
fn pod_certificate_signer_name_and_annotations_are_validated() {
    let e = errs(json!({"podCertificate": {
        "signerName": "no-slash",
        "keyType": "ED25519",
        "userAnnotations": {"unprefixed": "x"},
        "credentialBundlePath": "c"
    }}));
    assert!(has(&e, "podCertificate.signerName", ""), "{e:?}");
    assert!(
        has(&e, "podCertificate.userAnnotations", "domain-prefixed"),
        "{e:?}"
    );
}

#[test]
fn pod_certificate_max_expiration_has_a_signer_dependent_bound() {
    for (signer, bound) in [("example.com/s", 7862400), ("kubernetes.io/s", 86400)] {
        let source = |max: i64| {
            json!({"podCertificate": {
                "signerName": signer,
                "keyType": "ED25519",
                "maxExpirationSeconds": max,
                "credentialBundlePath": "c"
            }})
        };
        let e = errs(source(bound + 1));
        assert!(
            has(
                &e,
                "podCertificate.maxExpirationSeconds",
                &format!("if provided, maxExpirationSeconds must be <= {bound}")
            ),
            "{signer}: {e:?}"
        );
        let e = errs(source(bound));
        assert!(e.is_empty(), "{signer}: {e:?}");
    }
}

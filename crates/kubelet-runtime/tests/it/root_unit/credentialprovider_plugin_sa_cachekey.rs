//! Ported from `pkg/credentialprovider/plugin/plugin_test.go`:
//! `TestGenerateServiceAccountCacheKey_Deterministic`,
//! `TestGenerateServiceAccountCacheKey`, `TestGenerateCacheKey`,
//! `TestRequiredAnnotationNotFoundErr`, and the key construction of
//! `Test_CacheKeyGeneration` (without the provider wiring).

use kubernetes_rs_kubelet_runtime::credentialprovider_plugin::*;
use std::collections::BTreeMap;

/// One table-driven case: (name, annotations, expected key suffix, expected bytes).
type CacheKeyCase<'a> = (&'a str, BTreeMap<String, String>, &'a str, Vec<u8>);

fn ann(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

#[test]
fn service_account_cache_key_deterministic() {
    let annotations1 = ann(&[
        ("domain.io/identity-id", "1234567890"),
        ("domain.io/role", "admin"),
    ]);
    let annotations2 = ann(&[
        ("domain.io/identity-id", "0987654321"),
        ("domain.io/role", "viewer"),
    ]);
    let mut cases = Vec::new();
    for uid in [
        "633a81d0-0f58-4a43-9e84-113145201b72",
        "1408a4e6-e40b-4bbf-9019-4d86bfea73ae",
    ] {
        for ns in ["default", "kube-system"] {
            for name in ["service-account1", "service-account2"] {
                for a in [&annotations1, &annotations2] {
                    cases.push((ns, name, uid, a.clone()));
                }
            }
        }
    }
    let key = |c: &(&str, &str, &str, BTreeMap<String, String>)| {
        generate_service_account_cache_key(&CacheKeyParams {
            namespace: c.0.into(),
            service_account_name: c.1.into(),
            service_account_uid: c.2.into(),
            sa_annotations: c.3.clone(),
            ..Default::default()
        })
        .unwrap()
    };
    for a in &cases {
        for b in &cases {
            let (k1, k2) = (key(a), key(b));
            assert_eq!(k1 == k2, a == b);
            let c1 = generate_cache_key(b"registry.io/image", &k1).unwrap();
            let c2 = generate_cache_key(b"registry.io/image", &k2).unwrap();
            assert_eq!(c1 == c2, a == b);
        }
    }
}

#[test]
fn service_account_cache_key() {
    let hash = "sha256:f7a41acb9633520e657fe58dedcd9e6a784e2d97e4c646492b45c61e28595c70";
    let head = b"\x00\tnamespace\x00\x0fservice-account\x00\x13service-account-uid";
    let a1 = b"\x00\x16domain.io/annotation-1\x00\x06value1";
    let a2 = b"\x00\x16domain.io/annotation-2\x00\x06value2";
    let cat = |parts: &[&[u8]]| parts.concat();
    let two = ann(&[
        ("domain.io/annotation-2", "value2"),
        ("domain.io/annotation-1", "value1"),
    ]);
    let cases: Vec<CacheKeyCase> = vec![
        (
            "no annotations",
            ann(&[]),
            "",
            cat(&[head, b"\x00\x00\x00\x00"]),
        ),
        (
            "single annotation",
            ann(&[("domain.io/annotation-1", "value1")]),
            "",
            cat(&[head, b"\x00\x00\x00\x01", a1]),
        ),
        (
            "multiple annotations",
            ann(&[
                ("domain.io/annotation-1", "value1"),
                ("domain.io/annotation-2", "value2"),
            ]),
            "",
            cat(&[head, b"\x00\x00\x00\x02", a1, a2]),
        ),
        (
            "annotations with different order should be sorted",
            two.clone(),
            "",
            cat(&[head, b"\x00\x00\x00\x02", a1, a2]),
        ),
        (
            "token hash included",
            two,
            "Token",
            cat(&[
                head,
                b"\x00\x00\x00\x02",
                a1,
                a2,
                b"\x00\x05token\x00G",
                hash.as_bytes(),
            ]),
        ),
    ];
    for (name, annotations, cache_type, want) in cases {
        let got = generate_service_account_cache_key(&CacheKeyParams {
            namespace: "namespace".into(),
            service_account_name: "service-account".into(),
            service_account_uid: "service-account-uid".into(),
            sa_annotations: annotations,
            pod_name: "pod-name".into(),
            pod_uid: "pod-uid".into(),
            sa_token_hash: hash.into(),
            cache_type: cache_type.into(),
        })
        .unwrap();
        assert_eq!(got, want, "{name}");
    }
}

#[test]
fn cache_key() {
    let got = generate_cache_key(b"registry.io/image", b"").unwrap();
    assert_eq!(got, b"\x00\x11registry.io/image\x00\x00");
    let sa = b"\x00\tnamespace\x00\x0fservice-account\x00\x13service-account-uid\x00\x00\x00\x02\x00\x16domain.io/annotation-1\x00\x06value1\x00\x16domain.io/annotation-2\x00\x06value2";
    let got = generate_cache_key(b"registry.io/image", sa).unwrap();
    let mut want = b"\x00\x11registry.io/image\x00u".to_vec();
    want.extend_from_slice(sa);
    assert_eq!(got, want);
}

#[test]
fn key_at_u16_max_is_ok_and_over_reports_actual_length() {
    // cryptobyte: 65535 fits a 2-byte prefix; 65536 and 65537 do not
    // (vendor/golang.org/x/crypto/cryptobyte/builder.go:283).
    let ok = "a".repeat(65535);
    assert!(CacheKeyBuilder::new().add_string(&ok).build().is_ok());
    assert!(generate_cache_key(ok.as_bytes(), b"").is_ok());
    for n in [65536usize, 65537] {
        let long = "a".repeat(n);
        let want = format!("cryptobyte: pending child length {n} exceeds 2-byte length prefix");
        assert_eq!(
            CacheKeyBuilder::new()
                .add_string(&long)
                .build()
                .unwrap_err(),
            want
        );
        assert_eq!(generate_cache_key(long.as_bytes(), b"").unwrap_err(), want);
        let a = ann(&[("k", long.as_str())]);
        assert_eq!(
            CacheKeyBuilder::new()
                .add_annotations(&a)
                .build()
                .unwrap_err(),
            want
        );
    }
}

#[test]
fn single_flight_key_includes_annotations_and_token_hash() {
    let a = ann(&[("k", "v")]);
    let k = generate_single_flight_key("img", "h", &a).unwrap();
    assert_eq!(k, b"\x00\x03img\x00\x01h\x00\x00\x00\x01\x00\x01k\x00\x01v");
}

#[test]
fn hash_if_not_empty() {
    assert_eq!(get_hash_if_not_empty(""), "");
    assert_eq!(
        get_hash_if_not_empty("token"),
        "sha256:3c469e9d6c5875d37a43f353d4f88e61fcf812c66eee3457465a40b0da4153e0"
    );
}

#[test]
fn required_annotation_not_found_err() {
    let e = anyhow::Error::new(RequiredAnnotationNotFound("something".into()));
    assert!(is_required_annotation_not_found_error(&e));
    assert!(!is_required_annotation_not_found_error(&anyhow::anyhow!(
        "some other error"
    )));
    assert_eq!(e.to_string(), "required annotation something not found");
}

#[test]
fn collect_annotations_required_and_optional() {
    let sa = ann(&[("a/req", "1"), ("a/opt", "2"), ("a/other", "3")]);
    let got = collect_service_account_annotations(
        &sa,
        &["a/req".to_string()],
        &["a/opt".to_string(), "a/missing".to_string()],
    )
    .unwrap();
    assert_eq!(got, ann(&[("a/req", "1"), ("a/opt", "2")]));

    let err = collect_service_account_annotations(&sa, &["a/nope".to_string()], &[]).unwrap_err();
    assert_eq!(err, RequiredAnnotationNotFound("a/nope".into()));
}

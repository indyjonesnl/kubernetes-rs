//! Ports of the upstream tests for `k8s.io/apiserver/pkg/storage/value`:
//! - `transformer_test.go` (`TestPrefixFrom`, `TestPrefixTo`,
//!   `TestPrefixFromMetrics`, `TestPrefixToMetrics`, `TestLogTransformErr`)
//! - `metrics_test.go` (`TestTotals`, the non-gRPC cases)
//! - `encrypt/aes/aes_test.go` (`TestGCMDataStable`, `TestGCMUnsafeNonceOverflow`,
//!   `TestGCMUnsafeCompatibility`, `TestGCMLegacyDataCompatibility`,
//!   `TestGCMUnsafeNonceGen`, `TestGCMNonce`, `TestGCMKeyRotation`, and
//!   `TestExtendedNonceGCMLegacyDataCompatibility` (`new_hkdf_extended_nonce_gcm_transformer`))
//! - `encrypt/identity` behaviour.

use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};

use kubernetes_rs_common::storage_value::aes::{
    new_cipher, new_gcm_transformer, new_gcm_transformer_with_unique_key_unsafe,
    new_gcm_transformer_with_unique_key_unsafe_gen, NonceGenerator, GCM_NONCE_SIZE,
};
use kubernetes_rs_common::storage_value::aes_extended_nonce::new_hkdf_extended_nonce_gcm_transformer;
use kubernetes_rs_common::storage_value::identity::new_encrypt_check_transformer;
use kubernetes_rs_common::storage_value::request_info::{with_request_info, RequestInfo};
use kubernetes_rs_common::storage_value::{
    new_prefix_transformers, Context, DefaultContext, Error, PrefixTransformer, Read, Transformer,
    Write,
};

/// `testTransformer` from transformer_test.go.
#[derive(Default)]
struct TestTransformer {
    from: Vec<u8>,
    to: Vec<u8>,
    err: Option<Error>,
    stale: bool,
    received_from: Arc<Mutex<Vec<u8>>>,
    received_to: Arc<Mutex<Vec<u8>>>,
}

impl Read for TestTransformer {
    fn transform_from_storage(
        &self,
        data: &[u8],
        _ctx: &dyn Context,
    ) -> Result<(Vec<u8>, bool), Error> {
        *self.received_from.lock().unwrap() = data.to_vec();
        match &self.err {
            Some(e) => Err(e.clone()),
            None => Ok((self.from.clone(), self.stale)),
        }
    }
}

impl Write for TestTransformer {
    fn transform_to_storage(&self, data: &[u8], _ctx: &dyn Context) -> Result<Vec<u8>, Error> {
        *self.received_to.lock().unwrap() = data.to_vec();
        match &self.err {
            Some(e) => Err(e.clone()),
            None => Ok(self.to.clone()),
        }
    }
}

fn dctx(s: &str) -> DefaultContext {
    DefaultContext::new(s.as_bytes())
}

#[test]
#[serial_test::parallel(storage_value_metrics)]
fn test_prefix_from() {
    let test_err = Error::new("test error");
    let transform_err = Error::new("transform error");
    let mk = |prefix: &str, t: TestTransformer| {
        let recv = t.received_from.clone();
        (
            PrefixTransformer {
                prefix: prefix.as_bytes().to_vec(),
                transformer: Box::new(t),
            },
            recv,
        )
    };
    let (t0, r0) = mk(
        "first:",
        TestTransformer {
            from: b"value1".to_vec(),
            ..Default::default()
        },
    );
    let (t1, r1) = mk(
        "second:",
        TestTransformer {
            from: b"value2".to_vec(),
            ..Default::default()
        },
    );
    let (t2, r2) = mk(
        "fails:",
        TestTransformer {
            err: Some(transform_err.clone()),
            ..Default::default()
        },
    );
    let (t3, r3) = mk(
        "stale:",
        TestTransformer {
            from: b"value3".to_vec(),
            stale: true,
            ..Default::default()
        },
    );
    let recv = [r0, r1, r2, r3];
    let p = new_prefix_transformers(Some(test_err.clone()), vec![t0, t1, t2, t3]);

    type Case<'a> = (&'a [u8], Option<&'a [u8]>, bool, Option<Error>, i32);
    let cases: Vec<Case> = vec![
        (b"first:value", Some(b"value1"), false, None, 0),
        (b"second:value", Some(b"value2"), true, None, 1),
        (b"third:value", None, false, Some(test_err.clone()), -1),
        (b"fails:value", None, false, Some(transform_err.clone()), 2),
        (b"stale:value", Some(b"value3"), true, None, 3),
    ];
    for (i, (input, expect, stale, err, matched)) in cases.into_iter().enumerate() {
        let got = p.transform_from_storage(input, &DefaultContext::default());
        match (got, err) {
            (Ok((out, s)), None) => {
                assert_eq!(Some(out.as_slice()), expect, "case {i}");
                assert_eq!(s, stale, "case {i}");
            }
            (Err(e), Some(want)) => assert_eq!(e, want, "case {i}"),
            (other, want) => panic!("case {i}: unexpected {other:?} want err {want:?}"),
        }
        if matched != -1 {
            assert_eq!(
                recv[matched as usize].lock().unwrap().as_slice(),
                b"value",
                "case {i}: unexpected value received by transformer"
            );
        }
    }
}

#[test]
#[serial_test::parallel(storage_value_metrics)]
fn test_prefix_to() {
    let test_err = Error::new("test error");
    let transform_err = Error::new("test error");
    type ToCase<'a> = (&'a str, TestTransformer, Option<&'a [u8]>, Option<Error>);
    let cases: Vec<ToCase> = vec![
        (
            "first:",
            TestTransformer {
                to: b"value1".to_vec(),
                ..Default::default()
            },
            Some(b"first:value1"),
            None,
        ),
        (
            "second:",
            TestTransformer {
                to: b"value2".to_vec(),
                ..Default::default()
            },
            Some(b"second:value2"),
            None,
        ),
        (
            "fails:",
            TestTransformer {
                err: Some(transform_err.clone()),
                ..Default::default()
            },
            None,
            Some(transform_err.clone()),
        ),
    ];
    for (i, (prefix, t, expect, err)) in cases.into_iter().enumerate() {
        let recv = t.received_to.clone();
        let p = new_prefix_transformers(
            Some(test_err.clone()),
            vec![PrefixTransformer {
                prefix: prefix.as_bytes().to_vec(),
                transformer: Box::new(t),
            }],
        );
        let got = p.transform_to_storage(b"value", &DefaultContext::default());
        match (got, err) {
            (Ok(out), None) => assert_eq!(Some(out.as_slice()), expect, "case {i}"),
            (Err(e), Some(want)) => assert_eq!(e, want, "case {i}"),
            (other, want) => panic!("case {i}: unexpected {other:?} want {want:?}"),
        }
        assert_eq!(recv.lock().unwrap().as_slice(), b"value", "case {i}");
    }
}

#[test]
#[serial_test::parallel(storage_value_metrics)]
fn test_prefix_default_error() {
    let p = new_prefix_transformers(None, vec![]);
    let e = p
        .transform_from_storage(b"x", &DefaultContext::default())
        .unwrap_err();
    assert_eq!(
        e.to_string(),
        "the provided value does not match any of the supported transformers"
    );
}

/// Upstream's identity-prefix comment: an identity transformer ahead of an
/// encryption transformer must not stop the later transformer being tried.
#[test]
#[serial_test::parallel(storage_value_metrics)]
fn test_prefix_identity_error_does_not_short_circuit() {
    let key = b"abcdefghijklmnopabcdefghijklmnop";
    let gcm = new_gcm_transformer(&new_cipher(key).unwrap()).unwrap();
    let ctx = dctx("authenticated_data");
    let enc = new_prefix_transformers(
        None,
        vec![PrefixTransformer {
            prefix: b"k8s:enc:aesgcm:v1:key1:".to_vec(),
            transformer: gcm,
        }],
    );
    let stored = enc.transform_to_storage(b"secret", &ctx).unwrap();
    assert!(stored.starts_with(b"k8s:enc:aesgcm:v1:key1:"));

    let gcm2 = new_gcm_transformer(&new_cipher(key).unwrap()).unwrap();
    let migrating = new_prefix_transformers(
        None,
        vec![
            PrefixTransformer {
                prefix: vec![],
                transformer: new_encrypt_check_transformer(),
            },
            PrefixTransformer {
                prefix: b"k8s:enc:aesgcm:v1:key1:".to_vec(),
                transformer: gcm2,
            },
        ],
    );
    let (out, stale) = migrating.transform_from_storage(&stored, &ctx).unwrap();
    assert_eq!(out, b"secret");
    // matched the second transformer => stale
    assert!(stale);
}

#[test]
fn test_identity_transformer() {
    let t = new_encrypt_check_transformer();
    let ctx = DefaultContext::default();
    assert_eq!(
        t.transform_to_storage(b"{\"a\":1}", &ctx).unwrap(),
        b"{\"a\":1}"
    );
    assert_eq!(
        t.transform_from_storage(b"{\"a\":1}", &ctx).unwrap(),
        (b"{\"a\":1}".to_vec(), false)
    );
    let e = t
        .transform_from_storage(b"k8s:enc:aescbc:v1:k:xyz", &ctx)
        .unwrap_err();
    assert_eq!(
        e.to_string(),
        "identity transformer tried to read encrypted data"
    );
}

#[test]
fn test_gcm_data_stable() {
    // IMPORTANT: if this must change, all previously encrypted data is broken.
    assert_eq!(GCM_NONCE_SIZE, 12);
    let block = new_cipher(b"0123456789abcdef").unwrap();
    let t = new_gcm_transformer(&block).unwrap();
    let out = t.transform_to_storage(b"hello", &dctx("ctx")).unwrap();
    // nonce(12) + plaintext + tag(16)
    assert_eq!(out.len(), 12 + 5 + 16);
    let (_, key) = new_gcm_transformer_with_unique_key_unsafe().unwrap();
    assert_eq!(key.len(), 32);
}

#[test]
fn test_new_cipher_key_sizes() {
    for n in [16usize, 24, 32] {
        let block = new_cipher(&vec![7u8; n]).unwrap();
        let t = new_gcm_transformer(&block).unwrap();
        let c = dctx("a");
        let out = t.transform_to_storage(b"v", &c).unwrap();
        assert_eq!(t.transform_from_storage(&out, &c).unwrap().0, b"v");
    }
    let e = new_cipher(b"short").err().unwrap();
    assert_eq!(e.to_string(), "crypto/aes: invalid key size 5");
}

#[test]
fn test_gcm_short_data_and_tamper() {
    let t = new_gcm_transformer(&new_cipher(b"0123456789abcdef").unwrap()).unwrap();
    let e = t.transform_from_storage(b"tiny", &dctx("a")).unwrap_err();
    assert_eq!(
        e.to_string(),
        "the stored data was shorter than the required size"
    );
    let mut out = t.transform_to_storage(b"value", &dctx("a")).unwrap();
    let last = out.len() - 1;
    out[last] ^= 1;
    let e = t.transform_from_storage(&out, &dctx("a")).unwrap_err();
    assert_eq!(e.to_string(), "cipher: message authentication failed");
}

#[test]
fn test_gcm_unsafe_nonce_overflow() {
    let fatal_msgs: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(vec![]));
    let sink = fatal_msgs.clone();
    let nonce_gen = NonceGenerator {
        nonce: AtomicU64::new(0),
        zero: 0,
        fatal: Box::new(move |m| sink.lock().unwrap().push(m.to_string())),
    };
    // The generator is moved into the transformer; share the counter by
    // reading it back through a second handle is not possible, so observe it
    // through the encoded nonce instead (little-endian counter in bytes 4..12).
    let block = new_cipher(b"abcdefghijklmnop").unwrap();
    let t = new_gcm_transformer_with_unique_key_unsafe_gen(&block, nonce_gen).unwrap();
    let ctx = dctx("authenticated_data");
    let counter = |out: &[u8]| u64::from_le_bytes(out[4..12].try_into().unwrap());

    assert_eq!(
        counter(&t.transform_to_storage(b"firstvalue", &ctx).unwrap()),
        1
    );
    assert_eq!(
        counter(&t.transform_to_storage(b"firstvalue", &ctx).unwrap()),
        2
    );
    assert!(fatal_msgs.lock().unwrap().is_empty());
}

#[test]
fn test_gcm_unsafe_nonce_overflow_wraps() {
    let fatal_msgs: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(vec![]));
    let sink = fatal_msgs.clone();
    let nonce_gen = NonceGenerator {
        // pretend lots of encryptions occurred: math.MaxUint64 - 1
        nonce: AtomicU64::new(u64::MAX - 1),
        zero: 0,
        fatal: Box::new(move |m| sink.lock().unwrap().push(m.to_string())),
    };
    let block = new_cipher(b"abcdefghijklmnop").unwrap();
    let t = new_gcm_transformer_with_unique_key_unsafe_gen(&block, nonce_gen).unwrap();
    let ctx = dctx("authenticated_data");
    let counter = |out: &[u8]| u64::from_le_bytes(out[4..12].try_into().unwrap());

    assert_eq!(
        counter(&t.transform_to_storage(b"firstvalue", &ctx).unwrap()),
        u64::MAX
    );
    assert!(
        fatal_msgs.lock().unwrap().is_empty(),
        "fatal should not have been called yet"
    );
    t.transform_to_storage(b"firstvalue", &ctx).unwrap();
    let msgs = fatal_msgs.lock().unwrap();
    assert_eq!(msgs.len(), 1, "fatal should have been once");
    assert_eq!(
        msgs[0],
        "aes-gcm detected nonce overflow - cryptographic wear out has occurred"
    );
}

/// TestGCMUnsafeCompatibility: encryptions from the unique-key transformer can
/// be decrypted via the plain GCM transformer.
#[test]
fn test_gcm_unsafe_compatibility() {
    let (encrypt, key) = new_gcm_transformer_with_unique_key_unsafe().unwrap();
    let decrypt = new_gcm_transformer(&new_cipher(&key).unwrap()).unwrap();
    let ctx = dctx("authenticated_data");
    let plaintext = b"firstvalue";
    let ciphertext = encrypt.transform_to_storage(plaintext, &ctx).unwrap();
    assert_ne!(plaintext.as_slice(), ciphertext.as_slice());
    let (again, _) = decrypt.transform_from_storage(&ciphertext, &ctx).unwrap();
    assert_eq!(plaintext.as_slice(), again.as_slice());
}

/// TestGCMLegacyDataCompatibility: recorded output from NewGCMTransformer at
/// upstream commit 3b1fc60d8010dd8b53e97ba80e4710dbb430beee.
#[test]
fn test_gcm_legacy_data_compatibility() {
    let decrypt = new_gcm_transformer(&new_cipher(b"snorlax_awesomes").unwrap()).unwrap();
    const LEGACY: [u8; 47] = [
        0x9f, 0x27, 0xc8, 0xfc, 0xea, 0x8a, 0x58, 0xc4, 0x67, 0xd8, 0xe4, 0x37, 0xdb, 0xf2, 0xd8,
        0x59, 0x55, 0xf9, 0xb4, 0xbd, 0x91, 0x2f, 0x4e, 0xf9, 0x67, 0xd7, 0x88, 0xa0, 0xcb, 0x07,
        0x79, 0x7d, 0xac, 0x0a, 0x3f, 0x0a, 0x08, 0x45, 0x60, 0x5c, 0xa8, 0x5a, 0xc8, 0x56, 0x2b,
        0x4a, 0xe1,
    ];
    let (again, _) = decrypt
        .transform_from_storage(&LEGACY, &dctx("bamboo"))
        .unwrap();
    assert_eq!(again, b"pandas are the best");
}

/// TestGCMUnsafeNonceGen: counter uniqueness under concurrency.
#[test]
fn test_gcm_unsafe_nonce_gen() {
    let nonce_gen = NonceGenerator {
        nonce: AtomicU64::new(0),
        zero: 0,
        fatal: Box::new(|m| panic!("{m}")),
    };
    let block = new_cipher(b"abcdefghijklmnop").unwrap();
    let t: Arc<dyn Transformer> =
        Arc::from(new_gcm_transformer_with_unique_key_unsafe_gen(&block, nonce_gen).unwrap());
    const COUNT: usize = 1_000;
    let counters = Arc::new(Mutex::new(vec![0u64; COUNT]));
    let mut handles = vec![];
    for i in 0..COUNT {
        let t = t.clone();
        let counters = counters.clone();
        handles.push(std::thread::spawn(move || {
            let ctx = dctx("authenticated_data");
            let plaintext = vec![(i % 8) as u8; COUNT];
            let out = t.transform_to_storage(&plaintext, &ctx).unwrap();
            let nonce = &out[..12];
            assert_ne!(&nonce[..4], &[0u8; 4], "got all zeros for random nonce");
            let c = u64::from_le_bytes(nonce[4..].try_into().unwrap());
            counters.lock().unwrap()[(c - 1) as usize] += 1;
            let (again, _) = t.transform_from_storage(&out, &ctx).unwrap();
            assert_eq!(plaintext, again);
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    assert!(counters.lock().unwrap().iter().all(|&c| c == 1));
}

type TransformerFunc = fn(&[u8]) -> Box<dyn Transformer>;

fn gcm_plain(key: &[u8]) -> Box<dyn Transformer> {
    new_gcm_transformer(&new_cipher(key).unwrap()).unwrap()
}

fn gcm_extended(key: &[u8]) -> Box<dyn Transformer> {
    new_hkdf_extended_nonce_gcm_transformer(key).unwrap()
}

fn gcm_unsafe(key: &[u8]) -> Box<dyn Transformer> {
    let nonce_gen = NonceGenerator {
        nonce: AtomicU64::new(0),
        zero: 0,
        fatal: Box::new(|m| panic!("{m}")),
    };
    new_gcm_transformer_with_unique_key_unsafe_gen(&new_cipher(key).unwrap(), nonce_gen).unwrap()
}

#[test]
fn test_gcm_nonce() {
    let key = b"abcdefghijklmnopabcdefghijklmnop";
    for (name, f, unsafe_counter) in [
        ("gcm", gcm_plain as TransformerFunc, false),
        ("gcm unsafe", gcm_unsafe as TransformerFunc, true),
    ] {
        let t = f(key);
        let ctx = dctx("authenticated_data");
        const COUNT: usize = 1_000;
        for i in 0..COUNT {
            let out = t
                .transform_to_storage(&vec![(i % 8) as u8; COUNT], &ctx)
                .unwrap();
            let nonce = &out[..12];
            assert_ne!(
                &nonce[..4],
                &[0u8; 4],
                "{name}: all zeros for first four bytes"
            );
            if unsafe_counter {
                let counter = u64::from_le_bytes(nonce[4..].try_into().unwrap());
                assert_eq!(counter, (i + 1) as u64, "{name}: counter nonce is invalid");
            } else {
                assert_ne!(nonce, &[0u8; 12], "{name}: got all zeros for nonce");
            }
        }
    }
}

#[test]
#[serial_test::parallel(storage_value_metrics)]
fn test_gcm_key_rotation() {
    for (name, f) in [
        ("gcm", gcm_plain as TransformerFunc),
        ("gcm unsafe", gcm_unsafe as TransformerFunc),
        ("gcm extended", gcm_extended as TransformerFunc),
    ] {
        let key1 = b"abcdefghijklmnopabcdefghijklmnop";
        let key2 = b"0123456789abcdef0123456789abcdef";
        let test_err = Error::new("test error");
        let ctx = dctx("authenticated_data");
        let pt = |prefix: &str, key: &[u8]| PrefixTransformer {
            prefix: prefix.as_bytes().to_vec(),
            transformer: f(key),
        };

        let p = new_prefix_transformers(
            Some(test_err.clone()),
            vec![pt("first:", key1), pt("second:", key2)],
        );
        let out = p.transform_to_storage(b"firstvalue", &ctx).unwrap();
        assert!(out.starts_with(b"first:"), "{name}: unexpected prefix");
        let (from, stale) = p.transform_from_storage(&out, &ctx).unwrap();
        assert!(!stale && from == b"firstvalue", "{name}");

        // verify changing the context fails storage
        assert!(
            p.transform_from_storage(&out, &dctx("incorrect_context"))
                .is_err(),
            "{name}: expected unauthenticated data"
        );

        // reverse the order, use the second key
        let p = new_prefix_transformers(
            Some(test_err),
            vec![pt("second:", key2), pt("first:", key1)],
        );
        let (from, stale) = p.transform_from_storage(&out, &ctx).unwrap();
        assert!(stale && from == b"firstvalue", "{name}");
    }
}

#[test]
#[serial_test::parallel(storage_value_metrics)]
fn test_prefix_aggregates_multiple_errors() {
    // Two transformers sharing a prefix, both failing: errors.Reduce(NewAggregate)
    // yields "[a, b]" for distinct messages and the bare message when equal.
    let mk = |msg: &str| PrefixTransformer {
        prefix: b"k8s:enc:aescbc:v1:".to_vec(),
        transformer: Box::new(TestTransformer {
            err: Some(Error::new(msg)),
            ..Default::default()
        }),
    };
    let p = new_prefix_transformers(None, vec![mk("a"), mk("b")]);
    let e = p
        .transform_from_storage(b"k8s:enc:aescbc:v1:x", &DefaultContext::default())
        .unwrap_err();
    assert_eq!(e.to_string(), "[a, b]");
    let p = new_prefix_transformers(None, vec![mk("a"), mk("a")]);
    let e = p
        .transform_from_storage(b"k8s:enc:aescbc:v1:x", &DefaultContext::default())
        .unwrap_err();
    assert_eq!(e.to_string(), "a");
}

/// `TestExtendedNonceGCMLegacyDataCompatibility`: recorded output from
/// `NewHKDFExtendedNonceGCMTransformerWithUniqueSeed` from
/// `kubernetes/kubernetes#118828`. The legacy ciphertext carries the raw
/// bytes below; the seed is its raw 32-byte key.
#[test]
fn test_extended_nonce_gcm_legacy_data_compatibility() {
    let seed = [
        0x5d, 0x40, 0x32, 0x3a, 0x82, 0x0f, 0xf9, 0x55, 0x61, 0x67, 0x5e, 0x3b, 0x95, 0xe8, 0x18,
        0x67, 0xc5, 0xfd, 0xd5, 0x61, 0xd3, 0x5a, 0x88, 0xa2, 0xd0, 0x8b, 0x08, 0xaa, 0x9d, 0x4f,
        0xcf, 0x5c,
    ];
    const LEGACY: [u8; 79] = [
        0x24, 0x42, 0x75, 0x9e, 0x33, 0x94, 0x5f, 0xba, 0xd7, 0x09, 0xdb, 0x57, 0x7a, 0x0f, 0x03,
        0x7f, 0xd8, 0xa7, 0x09, 0xfc, 0x76, 0x97, 0x9b, 0x89, 0x42, 0x20, 0x9d, 0xeb, 0xce, 0xcb,
        0x9d, 0x57, 0xef, 0xe3, 0xd6, 0xff, 0x6a, 0x1e, 0xf6, 0xee, 0x9a, 0x50, 0x03, 0xb9, 0x83,
        0x3b, 0x30, 0x43, 0xce, 0xc1, 0xe4, 0x7b, 0x35, 0x17, 0x5b, 0x15, 0x11, 0x07, 0xa8, 0xd2,
        0x41, 0x6b, 0x0e, 0x29, 0x6b, 0xbf, 0x66, 0xb5, 0xd1, 0x02, 0xfc, 0xef, 0xdf, 0x9a, 0x78,
        0xf2, 0x93, 0xd2, 0x71,
    ];
    let decrypt = new_hkdf_extended_nonce_gcm_transformer(&seed).unwrap();
    let (again, _) = decrypt
        .transform_from_storage(&LEGACY, &dctx("bamboo"))
        .unwrap();
    assert_eq!(again, b"pandas are the best");
}

/// Round-trip through the extended-nonce transformer: result is longer than
/// the input by the info prefix + nonce + tag, and decrypts back. The read
/// path hits the transformer cache populated by the write.
#[test]
fn test_extended_nonce_gcm_round_trip() {
    let seed = [0x42u8; 32];
    let t = new_hkdf_extended_nonce_gcm_transformer(&seed).unwrap();
    let ctx = dctx("authenticated-data");
    // upstream TestRoundTrip lengths
    for len in [
        0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 128, 1024,
    ] {
        let mut data = vec![0u8; len];
        for (i, b) in data.iter_mut().enumerate() {
            *b = (i % 7) as u8;
        }
        let sealed = t.transform_to_storage(&data, &ctx).unwrap();
        // info (32) + nonce (12) + tag (16) + plaintext; 32+12+16 = 60 minimum
        assert!(
            sealed.len() >= 60,
            "sealed data too short: {}",
            sealed.len()
        );
        let (plain, stale) = t.transform_from_storage(&sealed, &ctx).unwrap();
        assert_eq!(plain, data);
        assert!(!stale);
    }
}

/// `TestGCMNonce` ("gcm extended nonce"): over 1000 writes the info prefix,
/// the random first four nonce bytes and the nonce remainder are never all
/// zeros.
#[test]
fn test_extended_nonce_gcm_nonce() {
    let key = b"abcdefghijklmnopabcdefghijklmnop";
    let t = new_hkdf_extended_nonce_gcm_transformer(key).unwrap();
    let ctx = dctx("authenticated_data");
    const COUNT: usize = 1_000;
    const INFO_LEN: usize = 32;
    for i in 0..COUNT {
        let data = vec![(i % 8) as u8; COUNT];
        let out = t.transform_to_storage(&data, &ctx).unwrap();
        let info = &out[..INFO_LEN];
        let nonce = &out[INFO_LEN..12 + INFO_LEN];
        assert!(info.iter().any(|b| *b != 0), "got all zeros for info");
        assert!(
            nonce[..4].iter().any(|b| *b != 0),
            "got all zeros for first four bytes"
        );
        assert!(
            nonce[4..].iter().any(|b| *b != 0),
            "got all zeros for nonce"
        );
    }
}

/// Distinct ciphertexts on the same dataCtx: reads must not reuse a stale
/// transformer from the cache.
#[test]
fn test_extended_nonce_gcm_cache_thrash() {
    let seed = [0x42u8; 32];
    let t = new_hkdf_extended_nonce_gcm_transformer(&seed).unwrap();
    let ctx = dctx("thrash");
    let sealed_a = t.transform_to_storage(b"alpha", &ctx).unwrap();
    let sealed_b = t.transform_to_storage(b"beta", &ctx).unwrap();
    let (plain_b, _) = t.transform_from_storage(&sealed_b, &ctx).unwrap();
    assert_eq!(plain_b, b"beta");
    // read A after B cached its transformer: info mismatch -> fresh derivation
    let (plain_a, _) = t.transform_from_storage(&sealed_a, &ctx).unwrap();
    assert_eq!(plain_a, b"alpha");
}

/// Seeds shorter than the 32-byte minimum are rejected.
#[test]
fn test_extended_nonce_gcm_seed_too_short() {
    let seed = [0u8; 31];
    let err = match new_hkdf_extended_nonce_gcm_transformer(&seed) {
        Ok(_) => panic!("expected seed length error"),
        Err(e) => e,
    };
    assert_eq!(
        err.message(),
        "invalid seed length 31 used for key generation"
    );
}

/// Stored data shorter than the 32-byte info prefix is rejected before any
/// KDF work.
#[test]
fn test_extended_nonce_gcm_short_data() {
    let seed = [0x42u8; 32];
    let t = new_hkdf_extended_nonce_gcm_transformer(&seed).unwrap();
    let ctx = dctx("short");
    let err = t.transform_from_storage(&[0u8; 31], &ctx).unwrap_err();
    assert_eq!(
        err.message(),
        "the stored data was shorter than the required size"
    );
}

/// The samples of the metric family `name` whose `label` is `value`, as
/// (sorted `k=v` labels, counter value or histogram sample count).
fn samples(name: &str, label: &str, value: &str) -> Vec<(String, u64)> {
    let mut out: Vec<(String, u64)> = prometheus::default_registry()
        .gather()
        .iter()
        .filter(|f| f.name() == name)
        .flat_map(|f| f.get_metric())
        .filter(|m| {
            m.get_label()
                .iter()
                .any(|l| l.name() == label && l.value() == value)
        })
        .map(|m| {
            let labels: Vec<String> = m
                .get_label()
                .iter()
                .map(|l| format!("{}={}", l.name(), l.value()))
                .collect();
            let n = m.get_counter().value() as u64 + m.get_histogram().sample_count();
            (labels.join(","), n)
        })
        .collect();
    out.sort();
    out
}

/// `TestTotals` (metrics_test.go): both directions are counted with the
/// resource, the prefix and the status; only successes are timed.
#[tokio::test]
#[serial_test::parallel(storage_value_metrics)]
async fn test_totals() {
    for (prefix, err, status) in [
        ("k8s:enc:ok:v1:", None, "OK"),
        (
            "k8s:enc:bad:v1:",
            Some(Error::new("test error")),
            "unknown-non-grpc",
        ),
    ] {
        let failed = err.is_some();
        let resource: &'static str = if failed { "bad.example.com" } else { "secrets" };
        let t = new_prefix_transformers(
            None,
            vec![PrefixTransformer {
                prefix: prefix.as_bytes().to_vec(),
                transformer: Box::new(TestTransformer {
                    from: b"value".to_vec(),
                    err,
                    ..Default::default()
                }),
            }],
        );
        let (group, name) = match resource.split_once('.') {
            Some((name, group)) => (group, name),
            None => ("", resource),
        };
        with_request_info(request(group, name), async {
            let ctx = dctx("");
            assert_eq!(t.transform_to_storage(b"value", &ctx).is_err(), failed);
            let stored = format!("{prefix}value");
            assert_eq!(
                t.transform_from_storage(stored.as_bytes(), &ctx).is_err(),
                failed
            );
        })
        .await;

        let expected: Vec<(String, u64)> = ["from_storage", "to_storage"]
            .iter()
            .map(|op| {
                let labels = format!(
                    "resource={resource},status={status},transformation_type={op},transformer_prefix={prefix}"
                );
                (labels, 1)
            })
            .collect();
        let total = "apiserver_storage_transformation_operations_total";
        assert_eq!(samples(total, "resource", resource), expected);
        let timed = samples(
            "apiserver_storage_transformation_duration_seconds",
            "transformer_prefix",
            prefix,
        );
        assert_eq!(timed.len(), if failed { 0 } else { 2 });
    }
}

/// `TestTotals`'s data key half: both families exist once a key is generated,
/// with or without a transformer, and the key is timed, not counted as a
/// failure.
#[test]
fn test_data_key_generation_metrics() {
    let generate = || kubernetes_rs_common::storage_value::aes::generate_key(32).unwrap();
    generate();
    let family = |name: &str| {
        prometheus::default_registry()
            .gather()
            .into_iter()
            .find(|f| f.name() == name)
            .unwrap_or_else(|| panic!("{name} is not registered"))
    };
    let generated = || {
        family("apiserver_storage_data_key_generation_duration_seconds").get_metric()[0]
            .get_histogram()
            .sample_count()
    };
    let failures = || {
        family("apiserver_storage_data_key_generation_failures_total").get_metric()[0]
            .get_counter()
            .value()
    };
    let (before, failed_before) = (generated(), failures());
    generate();
    assert!(generated() > before);
    assert_eq!(failures(), failed_before);
}

const TOTAL: &str = "apiserver_storage_transformation_operations_total";

fn request(api_group: &str, resource: &str) -> RequestInfo {
    RequestInfo {
        api_group: api_group.to_string(),
        resource: resource.to_string(),
        ..Default::default()
    }
}

fn prefixed(prefix: &str, err: Option<&str>) -> PrefixTransformer {
    PrefixTransformer {
        prefix: prefix.as_bytes().to_vec(),
        transformer: Box::new(TestTransformer {
            from: b"value1".to_vec(),
            err: err.map(Error::new),
            ..Default::default()
        }),
    }
}

/// Every `op` sample of the operations counter.
///
/// The counter is process-global, so a test that asserts on it is
/// `#[serial_test::serial(storage_value_metrics)]` and every other test that
/// records a transformation is `parallel` under the same key.
fn totals(op: &str) -> Vec<(String, u64)> {
    samples(TOTAL, "transformation_type", op)
}

/// The single counter sample incremented since `before`, by exactly one.
/// Upstream resets `transformerOperationsTotal` instead; `reset_registered`
/// would reset every other test's metrics too.
fn one_total(op: &str, before: &[(String, u64)]) -> String {
    let added: Vec<(String, u64)> = totals(op)
        .into_iter()
        .filter_map(|(labels, n)| {
            let old = before.iter().find(|b| b.0 == labels).map_or(0, |b| b.1);
            (n != old).then(|| (labels, n - old))
        })
        .collect();
    assert_eq!(added.len(), 1, "{added:?}");
    assert_eq!(added[0].1, 1, "{added:?}");
    added[0].0.clone()
}

/// `TestPrefixFromMetrics` (transformer_test.go:115).
#[tokio::test]
#[serial_test::serial(storage_value_metrics)]
async fn test_prefix_from_metrics() {
    let test_err = || Some(Error::new("test error"));
    for (desc, input, first, second, status, prefix) in [
        ("identity prefix", "value", None, None, "OK", "identity"),
        (
            "other prefix (ok)",
            "other:value",
            Some("test error"),
            None,
            "OK",
            "other:",
        ),
        (
            "other prefix (error)",
            "other:value",
            Some("test error"),
            Some("test error"),
            "unknown-non-grpc",
            "other:",
        ),
        (
            "unknown prefix",
            "foo:value",
            Some("test error"),
            None,
            "unknown-non-grpc",
            "unknown",
        ),
    ] {
        let t = new_prefix_transformers(
            test_err(),
            vec![prefixed("", first), prefixed("other:", second)],
        );
        let before = totals("from_storage");
        with_request_info(request("", "test"), async {
            let result = t.transform_from_storage(input.as_bytes(), &dctx(""));
            assert_eq!(result.is_err(), status != "OK", "{desc}");
        })
        .await;
        assert_eq!(
            one_total("from_storage", &before),
            format!("resource=test,status={status},transformation_type=from_storage,transformer_prefix={prefix}"),
            "{desc}"
        );
    }
}

/// `TestPrefixToMetrics` (transformer_test.go:206).
#[tokio::test]
#[serial_test::serial(storage_value_metrics)]
async fn test_prefix_to_metrics() {
    for (desc, info, err, resource, status) in [
        ("ok", Some(request("", "test")), None, "test", "OK"),
        ("missing request context", None, None, "", "OK"),
        (
            "request context with api group",
            Some(request("testGroup", "test")),
            None,
            "test.testGroup",
            "OK",
        ),
        (
            "error",
            Some(request("", "test")),
            Some("test error"),
            "test",
            "unknown-non-grpc",
        ),
    ] {
        let t = new_prefix_transformers(
            Some(Error::new("test error")),
            vec![prefixed("other:", err)],
        );
        let before = totals("to_storage");
        let run = async {
            let result = t.transform_to_storage(b"value", &dctx(""));
            assert_eq!(result.is_err(), status != "OK", "{desc}");
        };
        match info {
            Some(info) => with_request_info(info, run).await,
            None => run.await,
        }
        assert_eq!(
            one_total("to_storage", &before),
            format!("resource={resource},status={status},transformation_type=to_storage,transformer_prefix=other:"),
            "{desc}"
        );
    }
}

#[derive(Clone, Default)]
struct LogBuffer(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for LogBuffer {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// What a failed write logs, one `LEVEL message fields` line per record.
async fn failed_write_log(level: tracing::Level, info: Option<RequestInfo>) -> String {
    let buffer = LogBuffer::default();
    let writer = buffer.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(level)
        .with_ansi(false)
        .without_time()
        .with_target(false)
        .with_writer(move || writer.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let t = new_prefix_transformers(None, vec![prefixed("other:", Some("encryption failed"))]);
    let run = async {
        assert!(t.transform_to_storage(b"value", &dctx("")).is_err());
    };
    match info {
        Some(info) => with_request_info(info, run).await,
        None => run.await,
    }
    let log = buffer.0.lock().unwrap().clone();
    String::from_utf8(log).unwrap()
}

/// `TestLogTransformErr` (transformer_test.go:299), at `-v=6`.
#[tokio::test]
// Serial, not parallel: another test hitting the same log callsite with no
// subscriber while this one installs its own can leave the record uncaptured.
#[serial_test::serial(storage_value_metrics)]
async fn test_log_transform_err() {
    let info = RequestInfo {
        api_group: "awesome.bears.com".to_string(),
        api_version: "v1".to_string(),
        resource: "pandas".to_string(),
        subresource: "status".to_string(),
        namespace: "kube-system".to_string(),
        name: "panda".to_string(),
        verb: "update".to_string(),
    };
    assert_eq!(
        failed_write_log(tracing::Level::TRACE, Some(info.clone())).await,
        " INFO failed to encrypt data err=encryption failed group=\"awesome.bears.com\" version=\"v1\" resource=\"pandas\" subresource=\"status\" verb=\"update\" namespace=\"kube-system\" name=\"panda\"\n"
    );

    let log = failed_write_log(tracing::Level::TRACE, None).await;
    assert!(log.contains("no request info on context"), "{log}");
    assert!(
        log.ends_with(" INFO failed to encrypt data err=encryption failed group=\"\" version=\"\" resource=\"\" subresource=\"\" verb=\"\" namespace=\"\" name=\"\"\n"),
        "{log}"
    );

    // Below `-v=6` it is `klog.ErrorS`, without the request attributes.
    assert_eq!(
        failed_write_log(tracing::Level::INFO, Some(info)).await,
        "ERROR failed to encrypt data err=encryption failed\n"
    );
}

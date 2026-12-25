//! Ports of `envelope/kmsv2/envelope_test.go` and `cache_test.go`.

use super::*;
use kubernetes_rs_common::storage_value::DefaultContext;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Mutex;

/// `testEnvelopeService`: "encrypts" a DEK with base64.
#[derive(Default)]
struct FakeService {
    disabled: std::sync::atomic::AtomicBool,
    key_version: Mutex<String>,
    annotations: Mutex<Option<HashMap<String, Vec<u8>>>>,
    ciphertext: Mutex<Option<Vec<u8>>>,
    decrypt_calls: AtomicUsize,
}

impl FakeService {
    fn new() -> Arc<Self> {
        let service = Self::default();
        *service.key_version.lock().unwrap() = "1".to_string();
        Arc::new(service)
    }

    fn check_enabled(&self) -> Result<(), Error> {
        if self.disabled.load(Ordering::SeqCst) {
            return Err(Error::new("Envelope service was disabled"));
        }
        Ok(())
    }

    fn disable(&self) {
        self.disabled.store(true, Ordering::SeqCst);
    }
}

impl Service for FakeService {
    fn decrypt(&self, uid: &str, request: &DecryptRequest) -> Result<Vec<u8>, Error> {
        self.decrypt_calls.fetch_add(1, Ordering::SeqCst);
        self.check_enabled()?;
        assert!(!uid.is_empty() && !request.key_id.is_empty());
        use base64::Engine;
        base64::engine::general_purpose::STANDARD
            .decode(&request.ciphertext)
            .map_err(|e| Error::new(e.to_string()))
    }

    fn encrypt(&self, uid: &str, plaintext: &[u8]) -> Result<super::super::EncryptResponse, Error> {
        self.check_enabled()?;
        assert!(!uid.is_empty());
        use base64::Engine;
        let annotations = self.annotations.lock().unwrap().clone().unwrap_or_else(|| {
            HashMap::from([(
                "local-kek.kms.kubernetes.io".to_string(),
                b"encrypted-local-kek".to_vec(),
            )])
        });
        let ciphertext = self.ciphertext.lock().unwrap().clone().unwrap_or_else(|| {
            base64::engine::general_purpose::STANDARD
                .encode(plaintext)
                .into_bytes()
        });
        Ok(super::super::EncryptResponse {
            ciphertext,
            key_id: self.key_version.lock().unwrap().clone(),
            annotations,
        })
    }

    fn status(&self) -> Result<super::super::StatusResponse, Error> {
        unreachable!("the transformer does not poll Status")
    }
}

/// `testStateFunc`'s state.
fn new_state(service: &FakeService, use_seed: bool) -> State {
    let (transformer, object, cache_key) =
        generate_transformer("panda", service, use_seed).unwrap();
    State {
        transformer,
        encrypted_object_key_id: object.key_id.clone(),
        encrypted_object_encrypted_dek_source: object.encrypted_dek_source.clone(),
        encrypted_object_annotations: object.annotations.clone(),
        encrypted_object_encrypted_dek_source_type: object.encrypted_dek_source_type(),
        uid: "panda".to_string(),
        expiration_timestamp: SystemTime::now() + Duration::from_secs(3600),
        cache_key,
    }
}

type SharedState = Arc<Mutex<Result<State, Error>>>;

/// A transformer over a state the test can change.
fn transformer_over(
    service: &Arc<FakeService>,
    provider: &str,
    state: State,
) -> (Box<dyn Transformer>, SharedState) {
    let shared = Arc::new(Mutex::new(Ok(state)));
    let read = shared.clone();
    let transformer = new_envelope_transformer(
        service.clone(),
        provider,
        Arc::new(move || read.lock().unwrap().clone()),
        "testAPIServerID",
    );
    (transformer, shared)
}

fn ctx() -> DefaultContext {
    DefaultContext::new(*b"0123456789")
}

const TEXT: &[u8] = b"abcdefghijklmnopqrstuvwxyz";

/// `TestEnvelopeCaching`
#[test]
fn envelope_caching() {
    for use_seed in [false, true] {
        // (cache TTL in seconds, plugin fails, expected error, decrypt calls)
        for (ttl, fail, error, calls) in [
            (300, true, None, 0),
            (
                1,
                true,
                Some("failed to decrypt DEK, error: Envelope service was disabled"),
                10,
            ),
            (1, false, None, 1),
        ] {
            let service = FakeService::new();
            let state = new_state(&service, use_seed);
            let base = Instant::now();
            let offset = Arc::new(AtomicU64::new(0));
            let clock_offset = offset.clone();
            let fixed = state.clone();
            let transformer = with_clock(
                service.clone(),
                "providerName",
                Arc::new(move || Ok(fixed.clone())),
                "testAPIServerID",
                Duration::from_secs(ttl),
                Box::new(move || base + Duration::from_secs(clock_offset.load(Ordering::SeqCst))),
            );
            let stored = transformer.transform_to_storage(TEXT, &ctx()).unwrap();
            assert_eq!(
                transformer
                    .transform_from_storage(&stored, &ctx())
                    .unwrap()
                    .0,
                TEXT
            );

            offset.store(120, Ordering::SeqCst);
            // a write of another key collects expired entries
            let other = state.transformer.clone();
            transformer.cache.set(b"some-other-unrelated-key", other);
            if fail {
                service.disable();
            }
            for _ in 0..10 {
                let result = transformer.transform_from_storage(&stored, &ctx());
                match error {
                    Some(want) => assert_eq!(result.unwrap_err().message(), want),
                    None => assert_eq!(result.unwrap().0, TEXT),
                }
            }
            assert_eq!(service.decrypt_calls.load(Ordering::SeqCst), calls);
        }
    }
}

/// `TestEnvelopeTransformerStaleness`
#[test]
fn envelope_transformer_staleness() {
    use EncryptedDekSourceType::{AesGcmKey, HkdfSha256XnonceAesGcmSeed as Seed};
    for (write_seed, read_type, key_id, stale) in [
        (false, AesGcmKey, "1", false),
        (true, Seed, "1", false),
        (true, AesGcmKey, "1", true),
        (false, Seed, "1", true),
        (false, AesGcmKey, "2", true),
    ] {
        let service = FakeService::new();
        let state = new_state(&service, write_seed);
        let (transformer, shared) = transformer_over(&service, "providerName", state);
        let stored = transformer.transform_to_storage(TEXT, &ctx()).unwrap();
        if let Ok(state) = shared.lock().unwrap().as_mut() {
            state.encrypted_object_key_id = key_id.to_string();
            state.encrypted_object_encrypted_dek_source_type = read_type;
        }
        let (out, got) = transformer.transform_from_storage(&stored, &ctx()).unwrap();
        assert_eq!(
            (out.as_slice(), got),
            (TEXT, stale),
            "{write_seed} {key_id}"
        );
    }
}

/// `TestEnvelopeTransformerStateFunc`
#[test]
fn envelope_transformer_state_func() {
    for use_seed in [false, true] {
        let service = FakeService::new();
        let good = new_state(&service, use_seed);
        let (transformer, shared) = transformer_over(&service, "providerName", good.clone());
        let stored = transformer.transform_to_storage(TEXT, &ctx()).unwrap();

        *shared.lock().unwrap() = Err(Error::new("some state error"));
        let write = transformer.transform_to_storage(TEXT, &ctx()).unwrap_err();
        assert_eq!(write.message(), "some state error");
        let read = transformer
            .transform_from_storage(&stored, &ctx())
            .unwrap_err();
        assert_eq!(read.message(), "some state error");

        // plugin down, state valid: everything works
        *shared.lock().unwrap() = Ok(good.clone());
        service.disable();
        let data = transformer.transform_to_storage(TEXT, &ctx()).unwrap();
        transformer.transform_from_storage(&data, &ctx()).unwrap();

        // plugin down, state expired: only reads of known DEKs work
        *shared.lock().unwrap() = Ok(State {
            expiration_timestamp: SystemTime::now() - Duration::from_secs(3600),
            ..good
        });
        let write = transformer.transform_to_storage(TEXT, &ctx()).unwrap_err();
        assert!(
            write.message().contains(
                "encryptedDEKSource with keyID hash \"sha256:6b86b273ff34fce19d6b804eff5a3f5747ada4eaa22f1d49c01e52ddb7875b4b\" expired at"
            ),
            "{write}"
        );
        transformer.transform_from_storage(&stored, &ctx()).unwrap();

        let mut other = EncryptedObject::decode(stored.as_slice()).unwrap();
        other.encrypted_dek_source.push(1);
        let read = transformer
            .transform_from_storage(&other.encode_to_vec(), &ctx())
            .unwrap_err();
        assert_eq!(
            read.message(),
            "failed to decrypt DEK, error: Envelope service was disabled"
        );
    }
}

/// `TestTransformToStorageError`
#[test]
fn transform_to_storage_rejects_bad_annotations() {
    for annotations in [
        vec![("http://foo.example.com", 3)],
        vec![("simple", 32 * 1024)],
        vec![("simple", 31 * 1024), ("simple2", 1024)],
    ] {
        let service = FakeService::new();
        let mut state = new_state(&service, false);
        state.encrypted_object_annotations = annotations
            .into_iter()
            .map(|(k, len)| (k.to_string(), vec![b'a'; len]))
            .collect();
        let (transformer, _) = transformer_over(&service, "providerName", state);
        let error = transformer.transform_to_storage(TEXT, &ctx()).unwrap_err();
        assert!(
            error
                .message()
                .starts_with("failed to validate annotations: "),
            "{error}"
        );
    }
}

/// `TestGenerateTransformer`
#[test]
fn generate_transformer_validates_the_plugin_response() {
    let error = |setup: fn(&FakeService)| {
        let service = FakeService::new();
        setup(&service);
        match generate_transformer("panda", service.as_ref(), true) {
            Ok(_) => String::new(),
            Err(e) => e.message().to_string(),
        }
    };
    assert_eq!(
        error(FakeService::disable),
        "failed to encrypt DEK, error: Envelope service was disabled"
    );
    assert_eq!(
        error(|s| s.key_version.lock().unwrap().clear()),
        "failed to validate key id: keyID is empty"
    );
    assert_eq!(
        error(|s| *s.ciphertext.lock().unwrap() = Some(Vec::new())),
        "failed to validate encrypted DEK source: encrypted DEK source is empty"
    );
    assert_eq!(
        error(|s| *s.annotations.lock().unwrap() =
            Some(HashMap::from([("invalid".to_string(), Vec::new())]))),
        "failed to validate annotations: annotations: Invalid value: \"invalid\": should be a domain with at least two segments separated by dots"
    );
    assert_eq!(error(|_| {}), "");
}

/// `TestValidateEncryptedObject`, `TestValidateKeyID`,
/// `TestValidateEncryptedDEKSource`
#[test]
fn validate_encrypted_object_messages() {
    let valid = EncryptedObject {
        key_id: "1".into(),
        encrypted_dek_source: vec![1],
        encrypted_data: vec![1],
        ..Default::default()
    };
    validate_encrypted_object(&valid).unwrap();
    for (change, want) in [
        (
            (|o| o.encrypted_data.clear()) as fn(&mut EncryptedObject),
            "encrypted data is empty",
        ),
        (
            |o| o.encrypted_dek_source_type = 2,
            "unknown encryptedDEKSourceType: 2",
        ),
        (
            |o| o.encrypted_dek_source = vec![0; 1025],
            "failed to validate encrypted DEK source: encrypted DEK source is 1025 bytes, which exceeds the max size of 1024",
        ),
        (
            |o| o.key_id = "a".repeat(1025),
            "failed to validate key id: keyID is 1025 bytes, which exceeds the max size of 1024",
        ),
    ] {
        let mut object = valid.clone();
        change(&mut object);
        assert_eq!(validate_encrypted_object(&object).unwrap_err().message(), want);
    }
    assert_eq!(validate_key_id("").unwrap_err().0, "empty");
    assert_eq!(
        validate_key_id(&"a".repeat(1025)).unwrap_err().0,
        "too_long"
    );
}

/// `TestGenerateCacheKey`: keys are equal exactly when the inputs are.
#[test]
fn cache_key_distinguishes_every_input() {
    let annotations = |pairs: &[(&str, u8)]| {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), vec![*v]))
            .collect::<HashMap<_, _>>()
    };
    let mut keys = std::collections::HashSet::new();
    for source_type in [
        EncryptedDekSourceType::AesGcmKey,
        EncryptedDekSourceType::HkdfSha256XnonceAesGcmSeed,
    ] {
        for source in [[1, 2, 3], [4, 5, 6]] {
            for key_id in ["id1", "id2"] {
                for a in [
                    annotations(&[("a", 4), ("b", 6)]),
                    annotations(&[("x", 9), ("y", 11)]),
                ] {
                    let key = generate_cache_key(source_type, &source, key_id, &a).unwrap();
                    assert_eq!(
                        key,
                        generate_cache_key(source_type, &source, key_id, &a.clone()).unwrap()
                    );
                    assert!(keys.insert(key));
                }
            }
        }
    }
    assert_eq!(keys.len(), 16);
}

/// `TestEnvelopeMetrics` and `TestEnvelopeMetricsCache`
#[test]
fn envelope_metrics() {
    let service = FakeService::new();
    let state = new_state(&service, false);
    let (transformer, _) = transformer_over(&service, "metricsProvider", state);
    let stored = transformer.transform_to_storage(TEXT, &ctx()).unwrap();
    transformer.transform_from_storage(&stored, &ctx()).unwrap();

    let text = prometheus::TextEncoder::new()
        .encode_to_string(&prometheus::default_registry().gather())
        .unwrap();
    for direction in ["from_storage", "to_storage"] {
        let line = format!(
            "apiserver_envelope_encryption_key_id_hash_total{{apiserver_id_hash=\"sha256:14f9d63e669337ac6bfda2e2162915ee6a6067743eddd4e5c374b572f951ff37\",key_id_hash=\"sha256:6b86b273ff34fce19d6b804eff5a3f5747ada4eaa22f1d49c01e52ddb7875b4b\",provider_name=\"metricsProvider\",transformation_type=\"{direction}\"}} 1"
        );
        assert!(text.contains(&line), "missing {line}\n{text}");
    }
    assert!(text.contains(
        "apiserver_envelope_encryption_dek_source_cache_size{provider_name=\"metricsProvider\"} 1"
    ));
}

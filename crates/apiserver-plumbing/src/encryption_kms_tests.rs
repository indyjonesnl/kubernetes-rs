//! Ports of `config_test.go` `TestKMSv2PluginCheck` /
//! `TestKMSv2ProviderHealthy` / `TestKMSv2RotateDEKOnKeyIDChange` cases and
//! `kmsHealthChecker`.
use super::*;
use crate::kmsv2::{DecryptRequest, EncryptResponse};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

/// A plugin whose status and encrypt key IDs the test sets. "Encryption" is
/// the identity.
struct Plugin {
    status: Mutex<Result<StatusResponse, String>>,
    encrypt_key_id: Mutex<String>,
    status_calls: AtomicUsize,
    encrypt_calls: AtomicUsize,
}

impl Plugin {
    fn healthy() -> Arc<Self> {
        Arc::new(Self {
            status: Mutex::new(Ok(status("ok", "v2", "key1"))),
            encrypt_key_id: Mutex::new("key1".into()),
            status_calls: AtomicUsize::new(0),
            encrypt_calls: AtomicUsize::new(0),
        })
    }

    fn set_status(&self, response: Result<StatusResponse, String>) {
        *self.status.lock().unwrap() = response;
    }

    fn rotate(&self, key_id: &str) {
        self.set_status(Ok(status("ok", "v2", key_id)));
        *self.encrypt_key_id.lock().unwrap() = key_id.into();
    }
}

fn status(healthz: &str, version: &str, key_id: &str) -> StatusResponse {
    StatusResponse {
        healthz: healthz.into(),
        version: version.into(),
        key_id: key_id.into(),
    }
}

impl Service for Plugin {
    fn decrypt(&self, _uid: &str, request: &DecryptRequest) -> Result<Vec<u8>, Error> {
        Ok(request.ciphertext.clone())
    }

    fn encrypt(&self, _uid: &str, plaintext: &[u8]) -> Result<EncryptResponse, Error> {
        self.encrypt_calls.fetch_add(1, Ordering::SeqCst);
        Ok(EncryptResponse {
            ciphertext: plaintext.to_vec(),
            key_id: self.encrypt_key_id.lock().unwrap().clone(),
            annotations: Default::default(),
        })
    }

    fn status(&self) -> Result<StatusResponse, Error> {
        self.status_calls.fetch_add(1, Ordering::SeqCst);
        self.status.lock().unwrap().clone().map_err(Error::new)
    }
}

/// Every check calls the plugin.
const UNCACHED: ProbeTimings = ProbeTimings {
    positive_interval: Duration::from_millis(5),
    negative_interval: Duration::from_millis(5),
    positive_ttl: Duration::ZERO,
    negative_ttl: Duration::ZERO,
};

fn probe(plugin: &Arc<Plugin>, timings: ProbeTimings) -> PluginProbe {
    PluginProbe::new("p", plugin.clone(), "id", timings)
}

#[test]
fn an_unchanged_key_id_keeps_the_dek_and_extends_it() {
    let plugin = Plugin::healthy();
    let probe = probe(&plugin, UNCACHED);
    assert_eq!(
        probe.current_state().err().unwrap().to_string(),
        "got unexpected nil transformer"
    );
    probe.check().unwrap();
    let first = probe.current_state().unwrap();
    std::thread::sleep(Duration::from_millis(2));
    probe.check().unwrap();
    let second = probe.current_state().unwrap();
    assert_eq!(plugin.encrypt_calls.load(Ordering::SeqCst), 1);
    assert_eq!(second.cache_key, first.cache_key);
    assert!(second.expiration_timestamp > first.expiration_timestamp);
    second.validate_encrypt_capability().unwrap();
}

#[test]
fn a_new_key_id_rotates_the_dek() {
    let plugin = Plugin::healthy();
    let probe = probe(&plugin, UNCACHED);
    probe.check().unwrap();
    let first = probe.current_state().unwrap();
    plugin.rotate("key2");
    probe.check().unwrap();
    let second = probe.current_state().unwrap();
    assert_eq!(second.encrypted_object_key_id, "key2");
    assert_ne!(second.cache_key, first.cache_key);
}

/// Status and Encrypt disagree: the old state stays.
#[test]
fn a_failed_rotation_keeps_the_current_state() {
    let plugin = Plugin::healthy();
    let probe = probe(&plugin, UNCACHED);
    probe.check().unwrap();
    plugin.set_status(Ok(status("ok", "v2", "key2")));
    let error = probe.check().unwrap_err();
    assert!(
        error.starts_with("kmsv2 Provider p is not healthy, error: failed to rotate DEK uid=\""),
        "{error}"
    );
    assert!(error.contains("errState=<nil>, errGen=<nil>"), "{error}");
    assert_eq!(
        probe.current_state().unwrap().encrypted_object_key_id,
        "key1"
    );
}

#[test]
fn unhealthy_status_responses() {
    let plugin = Plugin::healthy();
    let probe = probe(&plugin, UNCACHED);

    plugin.set_status(Err("boom".into()));
    assert_eq!(
        probe.check().unwrap_err(),
        "failed to perform status section of the healthz check for KMS Provider p, error: boom"
    );

    plugin.set_status(Ok(status("unhealthy", "v3", "")));
    assert_eq!(
        probe.check().unwrap_err(),
        "kmsv2 Provider p is not healthy, error: [got unexpected healthz status: unhealthy, expected KMSv2 API version v2, got v3, got invalid KMSv2 KeyID hash \"\": keyID is empty]"
    );

    plugin.set_status(Ok(status("ok", "v2", "key1")));
    probe.check().unwrap();
    plugin.set_status(Ok(status("ok", "v2beta1", "key1")));
    assert_eq!(
        probe.check().unwrap_err(),
        "kmsv2 Provider p is not healthy, error: KMSv2 API version should not change after the initial status response version v2, got v2beta1"
    );
}

#[test]
fn a_result_is_served_from_memory_for_its_ttl() {
    let plugin = Plugin::healthy();
    let probe = probe(&plugin, ProbeTimings::default());
    probe.check().unwrap();
    plugin.set_status(Err("boom".into()));
    probe.check().unwrap();
    assert_eq!(plugin.status_calls.load(Ordering::SeqCst), 1);
}

#[test]
fn the_health_checker_names_each_failing_provider() {
    let good = Plugin::healthy();
    let bad = Plugin::healthy();
    bad.set_status(Err("boom".into()));
    let probes: Vec<Arc<dyn HealthProbe>> = vec![
        Arc::new(probe(&good, UNCACHED)),
        Arc::new(probe(&bad, UNCACHED)),
    ];
    assert_eq!(
        check_providers(&probes).unwrap_err(),
        "kms-provider-1: failed to perform status section of the healthz check for KMS Provider p, error: boom"
    );
    assert_eq!(check_providers(&[]), Ok(()));
}

fn wait_until(what: &str, done: impl Fn() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < Duration::from_secs(5), "{what}");
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// A plugin that is down at startup is retried, a key change is picked up, and
/// dropping the loop ends the polls.
#[test]
fn the_poll_loop_recovers_rotates_and_stops() {
    let plugin = Plugin::healthy();
    plugin.set_status(Err("not up".into()));
    let probe = Arc::new(probe(&plugin, UNCACHED));
    let polls = prime_and_probe(probe.clone());
    assert!(probe.current_state().is_err());

    plugin.rotate("key1");
    wait_until("primed", || probe.current_state().is_ok());
    plugin.rotate("key2");
    wait_until("rotated", || {
        probe.current_state().unwrap().encrypted_object_key_id == "key2"
    });

    drop(polls);
    std::thread::sleep(Duration::from_millis(30));
    let calls = plugin.status_calls.load(Ordering::SeqCst);
    std::thread::sleep(Duration::from_millis(30));
    assert_eq!(plugin.status_calls.load(Ordering::SeqCst), calls);
}

/// `TestKMSPluginHealthzTTL`: a v1 probe encrypts and decrypts, and serves the
/// result from memory until its TTL.
#[test]
fn a_v1_probe_encrypts_and_decrypts_and_caches_the_result() {
    #[derive(Default)]
    struct V1 {
        calls: AtomicUsize,
        fail_decrypt: AtomicBool,
    }
    impl kmsv1::Service for V1 {
        fn encrypt(&self, data: &[u8]) -> Result<Vec<u8>, Error> {
            assert_eq!(data, b"ping");
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(b"cipher".to_vec())
        }
        fn decrypt(&self, data: &[u8]) -> Result<Vec<u8>, Error> {
            assert_eq!(data, b"cipher");
            if self.fail_decrypt.load(Ordering::SeqCst) {
                return Err(Error::new("boom"));
            }
            Ok(b"ping".to_vec())
        }
    }
    let service = Arc::new(V1::default());
    let cached = V1PluginProbe::new("p", service.clone(), ProbeTimings::default());
    assert_eq!(cached.check(), Ok(()));
    service.fail_decrypt.store(true, Ordering::SeqCst);
    assert_eq!(cached.check(), Ok(()));
    assert_eq!(service.calls.load(Ordering::SeqCst), 1);

    let fresh = V1PluginProbe::new("p", service.clone(), UNCACHED);
    assert_eq!(
        fresh.check(),
        Err("failed to perform decrypt section of the healthz check for KMS Provider p, error: boom".to_string())
    );
    let slow = V1PluginProbe::new("p", service.clone(), ProbeTimings::default());
    slow.check().unwrap_err();
    // the cached failure is the plain error
    assert_eq!(slow.check(), Err("boom".to_string()));
}

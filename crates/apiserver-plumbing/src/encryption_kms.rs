//! The KMS plugin probes of the encryption configuration: the v2 `Status`
//! poll that rotates the write DEK/seed, the v1 encrypt and decrypt probe, and
//! the health checks over them.
//!
//! Ports `staging/src/k8s.io/apiserver/pkg/server/options/encryptionconfig/config.go`
//! (`kmsPluginProbe.check` :329,
//! `kmsv2PluginProbe`, `check` :423, `rotateDEKOnKeyIDChange` :446,
//! `getCurrentState` :522, `isKMSv2ProviderHealthyAndMaybeRotateDEK` :554,
//! `primeAndProbeKMSv2` :831, `kmsHealthChecker` :191).
//!
//! Upstream stops a provider's poll and closes its connection by canceling the
//! context of its configuration, after a grace period for in-flight requests.
//! Here the transformer owns the [`ProbeLoop`], so both end when the last
//! request using the replaced transformer drops it.

use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime};

use kubernetes_rs_common::storage_value::Error;

use crate::encryption_config_metrics::get_hash;
use crate::kmsv1;
use crate::kmsv2::{
    self, generate_transformer, metrics, validate_encrypted_object, validate_key_id, Service,
    State, StatusResponse,
};

/// `kmsv2PluginHealthzPositiveInterval`.
const POSITIVE_INTERVAL: Duration = Duration::from_secs(60);
/// `kmsv2PluginHealthzNegativeInterval`.
const NEGATIVE_INTERVAL: Duration = Duration::from_secs(10);
/// `kmsv2PluginWriteDEKSourceMaxTTL`: how long writes coast on the current
/// DEK/seed while the plugin is unhealthy.
const WRITE_DEK_SOURCE_MAX_TTL: Duration = Duration::from_secs(3 * 60);
/// `kmsPluginHealthzNegativeTTL`.
const NEGATIVE_TTL: Duration = Duration::from_secs(3);
/// `kmsPluginHealthzPositiveTTL`.
const POSITIVE_TTL: Duration = Duration::from_secs(20);
/// `kmsReloadHealthCheckName`.
pub const KMS_PROVIDERS_CHECK: &str = "kms-providers";

/// `useSeed` (`GetKDF`): the `KMSv2KDF` gate is locked on.
const USE_SEED: bool = true;

/// How long a probe result is served from memory.
#[derive(Debug, Clone, Copy)]
pub struct ProbeTimings {
    pub positive_interval: Duration,
    pub negative_interval: Duration,
    pub positive_ttl: Duration,
    pub negative_ttl: Duration,
}

impl Default for ProbeTimings {
    fn default() -> Self {
        Self {
            positive_interval: POSITIVE_INTERVAL,
            negative_interval: NEGATIVE_INTERVAL,
            positive_ttl: POSITIVE_TTL,
            negative_ttl: NEGATIVE_TTL,
        }
    }
}

#[derive(Default)]
struct LastResponse {
    /// When it was received, and the failure.
    received: Option<(Instant, Result<(), String>)>,
    /// The API version of the first `Status` response.
    version: String,
}

/// `healthChecker`: the health of one KMS provider.
pub trait HealthProbe: Send + Sync {
    /// Blocks for the RPCs, unless a recent result is served from memory.
    fn check(&self) -> Result<(), String>;
}

/// When a v1 probe got its last result, and the failure.
type ProbeResult = Option<(Instant, Result<(), String>)>;

/// `kmsPluginProbe`: a KMS v1 plugin is healthy when it can encrypt and
/// decrypt.
pub struct V1PluginProbe {
    name: String,
    service: Arc<dyn kmsv1::Service>,
    last: Mutex<ProbeResult>,
    timings: ProbeTimings,
}

impl V1PluginProbe {
    pub fn new(name: &str, service: Arc<dyn kmsv1::Service>, timings: ProbeTimings) -> Self {
        Self {
            name: name.to_string(),
            service,
            last: Mutex::default(),
            timings,
        }
    }
}

impl HealthProbe for V1PluginProbe {
    fn check(&self) -> Result<(), String> {
        let mut last = self.last.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((received, result)) = &*last {
            let ttl = match result {
                Ok(()) => self.timings.positive_ttl,
                Err(_) => self.timings.negative_ttl,
            };
            if received.elapsed() < ttl {
                return result.clone();
            }
        }
        let result = match self.service.encrypt(b"ping") {
            Err(e) => Err(("encrypt", e)),
            Ok(cipher) => self
                .service
                .decrypt(&cipher)
                .map(drop)
                .map_err(|e| ("decrypt", e)),
        };
        // As in v2, the first caller gets the wrapped error, cached reads the
        // plain one.
        let cached = result.as_ref().map(|_| ()).map_err(|(_, e)| e.to_string());
        *last = Some((Instant::now(), cached));
        result.map_err(|(section, e)| {
            format!(
                "failed to perform {section} section of the healthz check for KMS Provider {}, error: {e}",
                self.name
            )
        })
    }
}

/// `kmsv2PluginProbe`.
pub struct PluginProbe {
    name: String,
    api_server_id: String,
    service: Arc<dyn Service>,
    state: RwLock<Option<State>>,
    last: Mutex<LastResponse>,
    timings: ProbeTimings,
}

impl PluginProbe {
    pub fn new(
        name: &str,
        service: Arc<dyn Service>,
        api_server_id: &str,
        timings: ProbeTimings,
    ) -> Self {
        metrics::register_metrics();
        Self {
            name: name.to_string(),
            api_server_id: api_server_id.to_string(),
            service,
            state: RwLock::new(None),
            last: Mutex::default(),
            timings,
        }
    }

    /// `isKMSv2ProviderHealthyAndMaybeRotateDEK`.
    fn healthy_and_maybe_rotate(
        &self,
        response: &StatusResponse,
        version: &mut String,
    ) -> Result<(), String> {
        let mut errs = Vec::new();
        if response.healthz != "ok" {
            errs.push(format!(
                "got unexpected healthz status: {}",
                response.healthz
            ));
        }
        if response.version != kmsv2::envelope::KMS_API_VERSION_V2
            && response.version != kmsv2::envelope::KMS_API_VERSION_V2BETA1
        {
            errs.push(format!(
                "expected KMSv2 API version v2, got {}",
                response.version
            ));
        } else {
            if version.is_empty() {
                version.clone_from(&response.version);
            }
            if *version != response.version {
                errs.push(format!(
                    "KMSv2 API version should not change after the initial status response version {version}, got {}",
                    response.version
                ));
            }
        }
        match validate_key_id(&response.key_id) {
            Err((code, e)) => {
                metrics::record_invalid_key_id_from_status(&self.name, code);
                errs.push(format!(
                    "got invalid KMSv2 KeyID hash {:?}: {e}",
                    get_hash(&response.key_id)
                ));
            }
            Ok(()) => {
                metrics::record_key_id_from_status(
                    &self.name,
                    &response.key_id,
                    &self.api_server_id,
                );
                let uid = uuid::Uuid::new_v4().to_string();
                errs.extend(self.rotate_on_key_id_change(&response.key_id, &uid).err());
            }
        }
        if errs.is_empty() {
            return Ok(());
        }
        Err(format!(
            "kmsv2 Provider {} is not healthy, error: {}",
            self.name,
            aggregate(errs)
        ))
    }

    /// `rotateDEKOnKeyIDChange`: the current state stays in use on any
    /// failure, until it expires.
    fn rotate_on_key_id_change(&self, status_key_id: &str, uid: &str) -> Result<(), String> {
        let state = self.current_state();
        // Started before the RPC: the TTL is an upper bound.
        let expiration = SystemTime::now() + WRITE_DEK_SOURCE_MAX_TTL;

        if let Ok(state) = &state {
            let uses_seed = state.encrypted_object_encrypted_dek_source_type
                == kmsv2::types::EncryptedDekSourceType::HkdfSha256XnonceAesGcmSeed;
            if state.encrypted_object_key_id == status_key_id && uses_seed == USE_SEED {
                let mut extended = state.clone();
                extended.expiration_timestamp = expiration;
                self.store(extended);
                return Ok(());
            }
        }

        let (error, encrypt_key_id) =
            match generate_transformer(uid, self.service.as_ref(), USE_SEED) {
                Ok((transformer, object, cache_key)) if object.key_id == status_key_id => {
                    let source_type = object.encrypted_dek_source_type();
                    self.store(State {
                        transformer,
                        encrypted_object_key_id: object.key_id,
                        encrypted_object_encrypted_dek_source: object.encrypted_dek_source,
                        encrypted_object_annotations: object.annotations,
                        encrypted_object_encrypted_dek_source_type: source_type,
                        uid: uid.to_string(),
                        expiration_timestamp: expiration,
                        cache_key,
                    });
                    return Ok(());
                }
                Ok((_, object, _)) => ("<nil>".to_string(), object.key_id),
                Err(e) => (e.to_string(), String::new()),
            };
        let (state_error, state_key_id, state_expiration) = match state {
            Ok(state) => (
                "<nil>".to_string(),
                state.encrypted_object_key_id,
                chrono::DateTime::<chrono::Utc>::from(state.expiration_timestamp)
                    .to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            ),
            Err(e) => (
                e.to_string(),
                String::new(),
                "0001-01-01T00:00:00Z".to_string(),
            ),
        };
        Err(format!(
            "failed to rotate DEK uid={uid:?}, useSeed={USE_SEED}, errState={state_error}, errGen={error}, statusKeyIDHash={:?}, encryptKeyIDHash={:?}, stateKeyIDHash={:?}, expirationTimestamp={state_expiration}",
            get_hash(status_key_id),
            get_hash(&encrypt_key_id),
            get_hash(&state_key_id),
        ))
    }

    fn store(&self, state: State) {
        *self.state.write().unwrap_or_else(|e| e.into_inner()) = Some(state);
    }

    /// `getCurrentState`: valid for reads indefinitely; writes also check
    /// [`State::validate_encrypt_capability`].
    pub fn current_state(&self) -> Result<State, Error> {
        let state = self.state.read().unwrap_or_else(|e| e.into_inner()).clone();
        let state = state.ok_or_else(|| Error::new("got unexpected nil transformer"))?;
        validate_encrypted_object(&kmsv2::types::EncryptedObject {
            key_id: state.encrypted_object_key_id.clone(),
            encrypted_dek_source: state.encrypted_object_encrypted_dek_source.clone(),
            annotations: state.encrypted_object_annotations.clone(),
            encrypted_dek_source_type: state.encrypted_object_encrypted_dek_source_type as i32,
            // any non-empty value to pass validation
            encrypted_data: vec![0],
        })
        .map_err(|e| e.wrap("got invalid EncryptedObject"))?;
        if state.cache_key.is_empty() {
            return Err(Error::new("got unexpected empty cacheKey"));
        }
        Ok(state)
    }
}

impl HealthProbe for PluginProbe {
    /// `check`: the health from the plugin's `Status`, rotating the DEK/seed
    /// when its key ID changed. Blocks for the RPCs.
    fn check(&self) -> Result<(), String> {
        let mut last = self.last.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((received, result)) = &last.received {
            let ttl = match result {
                Ok(()) => self.timings.positive_ttl,
                Err(_) => self.timings.negative_ttl,
            };
            if received.elapsed() < ttl {
                return result.clone();
            }
        }
        let (result, returned) = match self.service.status() {
            Ok(status) => {
                let result = self.healthy_and_maybe_rotate(&status, &mut last.version);
                (result.clone(), result)
            }
            // The first caller gets the wrapped error, cached reads the plain one.
            Err(e) => (
                Err(e.to_string()),
                Err(format!(
                    "failed to perform status section of the healthz check for KMS Provider {}, error: {e}",
                    self.name
                )),
            ),
        };
        last.received = Some((Instant::now(), result));
        returned
    }
}

/// The background polls of one provider; dropping it ends them.
pub struct ProbeLoop {
    _stop: mpsc::Sender<()>,
}

/// `primeAndProbeKMSv2`: one inline check so that a healthy plugin can serve
/// at once, then `Status` every minute, every ten seconds while it fails. An
/// unavailable plugin does not stop startup.
pub fn prime_and_probe(probe: Arc<PluginProbe>) -> ProbeLoop {
    let run_check = |probe: &PluginProbe| {
        probe.check().inspect_err(|e| {
            tracing::error!(name = %probe.name, "kms plugin failed health check probe: {e}");
        })
    };
    let primed = run_check(&probe).is_ok();
    let (stop, stopped) = mpsc::channel::<()>();
    let spawned = std::thread::Builder::new()
        .name("kms-probe".to_string())
        .spawn(move || {
            let wait = |interval| stopped.recv_timeout(interval) == Err(RecvTimeoutError::Timeout);
            let until_success = || loop {
                if !wait(probe.timings.negative_interval) {
                    return false;
                }
                if run_check(&probe).is_ok() {
                    return true;
                }
            };
            if !primed && !until_success() {
                return;
            }
            while wait(probe.timings.positive_interval) {
                if run_check(&probe).is_err() && !until_success() {
                    return;
                }
            }
        });
    if let Err(e) = spawned {
        // Writes fail once the DEK/seed expires.
        tracing::error!("failed to start the KMS plugin probe thread: {e}");
    }
    ProbeLoop { _stop: stop }
}

/// `utilerrors.Reduce(utilerrors.NewAggregate(errs))`.
fn aggregate(errs: Vec<String>) -> String {
    match errs.as_slice() {
        [one] => one.clone(),
        many => format!("[{}]", many.join(", ")),
    }
}

/// `kmsHealthChecker`: every provider of one configuration, probed serially.
pub fn check_providers(probes: &[Arc<dyn HealthProbe>]) -> Result<(), String> {
    let errs: Vec<String> = probes
        .iter()
        .enumerate()
        .filter_map(|(i, probe)| {
            let e = probe.check().err()?;
            Some(format!("kms-provider-{i}: {e}"))
        })
        .collect();
    if errs.is_empty() {
        Ok(())
    } else {
        Err(aggregate(errs))
    }
}

/// The health checks of the KMS providers of a configuration.
pub struct InstalledChecks {
    pub probes: Vec<Arc<dyn HealthProbe>>,
    /// One `kms-providers` check; otherwise a `kms-provider-{i}` per plugin.
    pub combined: bool,
}

static PROVIDERS: RwLock<Option<Arc<InstalledChecks>>> = RwLock::new(None);

/// Installs (or, on a reload, replaces) the providers behind the health checks
/// (`addHealthChecksWithoutLivez`, etcd.go). `combined` is upstream's
/// `reload || (v2Used && !v1Used)` (`LoadEncryptionConfig`, config.go:237).
pub fn install_health_check(probes: Vec<Arc<dyn HealthProbe>>, combined: bool) {
    *PROVIDERS.write().unwrap_or_else(|e| e.into_inner()) =
        Some(Arc::new(InstalledChecks { probes, combined }));
}

/// The installed KMS checks; `None` when there are none (no KMS plugin and no
/// automatic reload).
pub fn health_check() -> Option<Arc<InstalledChecks>> {
    PROVIDERS.read().unwrap_or_else(|e| e.into_inner()).clone()
}

#[cfg(test)]
#[path = "encryption_kms_tests.rs"]
mod tests;

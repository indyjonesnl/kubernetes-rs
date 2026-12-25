//! `envelope/kmsv2/envelope.go`: a KEK-DEK envelope transformer. The DEK (or
//! the seed it is derived from) is encrypted by the KMS plugin and stored next
//! to the data it encrypts.

use kubernetes_rs_common::storage_value::aes::{
    generate_key, new_cipher, new_gcm_transformer, new_gcm_transformer_with_unique_key_unsafe,
};
use kubernetes_rs_common::storage_value::aes_extended_nonce::{
    new_hkdf_extended_nonce_gcm_transformer, MIN_SEED_SIZE_EXTENDED_NONCE_GCM,
};
use kubernetes_rs_common::storage_value::{
    record_cache_miss, Context, Error, Read, Transformer, Write,
};
use kubernetes_rs_validation_base::field::Path;
use kubernetes_rs_validation_base::metav1::is_fully_qualified_domain_name;
use prost::Message;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use super::cache::{Clock, SimpleCache};
use super::types::{EncryptedDekSourceType, EncryptedObject};
use super::{metrics, DecryptRequest, Service};

/// `KMSAPIVersionv2`.
pub const KMS_API_VERSION_V2: &str = "v2";
/// `KMSAPIVersionv2beta1`.
pub const KMS_API_VERSION_V2BETA1: &str = "v2beta1";
/// `annotationsMaxSize`.
const ANNOTATIONS_MAX_SIZE: usize = 32 * 1024;
/// `KeyIDMaxSize`.
pub const KEY_ID_MAX_SIZE: usize = 1024;
/// `encryptedDEKSourceMaxSize`.
const ENCRYPTED_DEK_SOURCE_MAX_SIZE: usize = 1024;
/// `cacheTTL`.
const CACHE_TTL: Duration = Duration::from_secs(24 * 60 * 60);

/// `State`: the current write key, published by the key rotation loop.
#[derive(Clone)]
pub struct State {
    pub transformer: Arc<dyn Transformer>,
    pub encrypted_object_key_id: String,
    pub encrypted_object_encrypted_dek_source: Vec<u8>,
    pub encrypted_object_annotations: HashMap<String, Vec<u8>>,
    pub encrypted_object_encrypted_dek_source_type: EncryptedDekSourceType,
    pub uid: String,
    pub expiration_timestamp: SystemTime,
    /// The key of the DEK/seed in the transformer's cache.
    pub cache_key: Vec<u8>,
}

impl State {
    /// `ValidateEncryptCapability`.
    pub fn validate_encrypt_capability(&self) -> Result<(), Error> {
        let now = SystemTime::now();
        if now > self.expiration_timestamp {
            return Err(Error::new(format!(
                "encryptedDEKSource with keyID hash \"{}\" expired at {} (current time is {})",
                crate::encryption_config_metrics::get_hash(&self.encrypted_object_key_id),
                rfc3339(self.expiration_timestamp),
                rfc3339(now),
            )));
        }
        Ok(())
    }
}

fn rfc3339(t: SystemTime) -> String {
    chrono::DateTime::<chrono::Utc>::from(t).to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

/// `StateFunc`.
pub type StateFunc = Arc<dyn Fn() -> Result<State, Error> + Send + Sync>;

struct EnvelopeTransformer {
    envelope_service: Arc<dyn Service>,
    provider_name: String,
    state_func: StateFunc,
    /// Decrypted DEKs by their encrypted form.
    cache: SimpleCache,
    api_server_id: String,
}

/// `NewEnvelopeTransformer`.
pub fn new_envelope_transformer(
    envelope_service: Arc<dyn Service>,
    provider_name: &str,
    state_func: StateFunc,
    api_server_id: &str,
) -> Box<dyn Transformer> {
    Box::new(with_clock(
        envelope_service,
        provider_name,
        state_func,
        api_server_id,
        CACHE_TTL,
        Box::new(Instant::now),
    ))
}

/// `newEnvelopeTransformerWithClock`.
fn with_clock(
    envelope_service: Arc<dyn Service>,
    provider_name: &str,
    state_func: StateFunc,
    api_server_id: &str,
    cache_ttl: Duration,
    clock: Clock,
) -> EnvelopeTransformer {
    metrics::register_metrics();
    EnvelopeTransformer {
        envelope_service,
        provider_name: provider_name.to_string(),
        state_func,
        cache: SimpleCache::new(clock, cache_ttl, provider_name),
        api_server_id: api_server_id.to_string(),
    }
}

impl Read for EnvelopeTransformer {
    fn transform_from_storage(
        &self,
        data: &[u8],
        data_ctx: &dyn Context,
    ) -> Result<(Vec<u8>, bool), Error> {
        let object = decode(data)?;
        let source_type = object.encrypted_dek_source_type();
        let use_seed = source_type == EncryptedDekSourceType::HkdfSha256XnonceAesGcmSeed;

        // no need to check the state's encrypt capability on reads
        let state = (self.state_func)()?;

        let cache_key = generate_cache_key(
            source_type,
            &object.encrypted_dek_source,
            &object.key_id,
            &object.annotations,
        )?;

        let transformer = match self.cache.get(&cache_key) {
            Some(transformer) => transformer,
            None => {
                record_cache_miss();
                let uid = uuid::Uuid::new_v4().to_string();
                tracing::trace!(
                    %uid,
                    key = %String::from_utf8_lossy(data_ctx.authenticated_data()),
                    "decrypting content using envelope service"
                );
                let key = self
                    .envelope_service
                    .decrypt(
                        &uid,
                        &DecryptRequest {
                            ciphertext: object.encrypted_dek_source.clone(),
                            key_id: object.key_id.clone(),
                            annotations: object.annotations.clone(),
                        },
                    )
                    .map_err(|e| e.wrap("failed to decrypt DEK, error"))?;
                self.add_transformer_for_decryption(&cache_key, &key, use_seed)?
            }
        };
        metrics::record_key_id(
            metrics::FROM_STORAGE_LABEL,
            &self.provider_name,
            &object.key_id,
            &self.api_server_id,
        );

        let (out, stale) = transformer.transform_from_storage(&object.encrypted_data, data_ctx)?;
        // stale if the data was not written with the current write key
        let stale = stale
            || object.key_id != state.encrypted_object_key_id
            || source_type != state.encrypted_object_encrypted_dek_source_type;
        Ok((out, stale))
    }
}

impl Write for EnvelopeTransformer {
    fn transform_to_storage(&self, data: &[u8], data_ctx: &dyn Context) -> Result<Vec<u8>, Error> {
        let state = (self.state_func)()?;
        state.validate_encrypt_capability()?;

        // no cache miss each time the DEK rotates; this also collects garbage
        self.cache.set(&state.cache_key, state.transformer.clone());

        tracing::trace!(
            uid = %state.uid,
            key = %String::from_utf8_lossy(data_ctx.authenticated_data()),
            "encrypting content using DEK"
        );
        let encrypted_data = state.transformer.transform_to_storage(data, data_ctx)?;

        metrics::record_key_id(
            metrics::TO_STORAGE_LABEL,
            &self.provider_name,
            &state.encrypted_object_key_id,
            &self.api_server_id,
        );

        encode(&EncryptedObject {
            key_id: state.encrypted_object_key_id,
            encrypted_dek_source: state.encrypted_object_encrypted_dek_source,
            annotations: state.encrypted_object_annotations,
            encrypted_dek_source_type: state.encrypted_object_encrypted_dek_source_type as i32,
            encrypted_data,
        })
    }
}

impl EnvelopeTransformer {
    /// `addTransformerForDecryption`.
    fn add_transformer_for_decryption(
        &self,
        cache_key: &[u8],
        key: &[u8],
        use_seed: bool,
    ) -> Result<Arc<dyn Transformer>, Error> {
        let transformer: Arc<dyn Transformer> = Arc::from(if use_seed {
            // the key comes from the KMS plugin / storage, so it is safe here
            new_hkdf_extended_nonce_gcm_transformer(key)?
        } else {
            // only ever used to decrypt
            new_gcm_transformer(&new_cipher(key)?)?
        });
        self.cache.set(cache_key, transformer.clone());
        Ok(transformer)
    }
}

/// `doEncode`.
fn encode(object: &EncryptedObject) -> Result<Vec<u8>, Error> {
    validate_encrypted_object(object)?;
    Ok(object.encode_to_vec())
}

/// `doDecode`.
fn decode(data: &[u8]) -> Result<EncryptedObject, Error> {
    let object = EncryptedObject::decode(data).map_err(|e| Error::new(e.to_string()))?;
    validate_encrypted_object(&object)?;
    Ok(object)
}

/// A new write transformer, its envelope without data, and its cache key.
pub type Generated = (Arc<dyn Transformer>, EncryptedObject, Vec<u8>);

/// `GenerateTransformer`: a new write transformer, its DEK (or seed, with
/// `use_seed`) encrypted by the envelope service. Returns the transformer, the
/// envelope without its data, and the cache key.
pub fn generate_transformer(
    uid: &str,
    envelope_service: &dyn Service,
    use_seed: bool,
) -> Result<Generated, Error> {
    let (transformer, new_key) = if use_seed {
        let seed = generate_key(MIN_SEED_SIZE_EXTENDED_NONCE_GCM)?;
        (new_hkdf_extended_nonce_gcm_transformer(&seed)?, seed)
    } else {
        new_gcm_transformer_with_unique_key_unsafe()?
    };

    tracing::trace!(%uid, "encrypting content using envelope service");
    let response = envelope_service
        .encrypt(uid, &new_key)
        .map_err(|e| e.wrap("failed to encrypt DEK, error"))?;

    let source_type = if use_seed {
        EncryptedDekSourceType::HkdfSha256XnonceAesGcmSeed
    } else {
        EncryptedDekSourceType::AesGcmKey
    };
    let mut object = EncryptedObject {
        key_id: response.key_id,
        encrypted_dek_source: response.ciphertext,
        encrypted_data: vec![0], // any non-empty value to pass validation
        annotations: response.annotations,
        encrypted_dek_source_type: source_type as i32,
    };
    validate_encrypted_object(&object)?;
    let cache_key = generate_cache_key(
        source_type,
        &object.encrypted_dek_source,
        &object.key_id,
        &object.annotations,
    )?;
    object.encrypted_data = Vec::new(); // later users must set it
    Ok((Arc::from(transformer), object, cache_key))
}

/// `ValidateEncryptedObject`.
pub fn validate_encrypted_object(object: &EncryptedObject) -> Result<(), Error> {
    if EncryptedDekSourceType::try_from(object.encrypted_dek_source_type).is_err() {
        return Err(Error::new(format!(
            "unknown encryptedDEKSourceType: {}",
            object.encrypted_dek_source_type
        )));
    }
    if object.encrypted_data.is_empty() {
        return Err(Error::new("encrypted data is empty"));
    }
    validate_encrypted_dek_source(&object.encrypted_dek_source)
        .map_err(|e| e.wrap("failed to validate encrypted DEK source"))?;
    validate_key_id(&object.key_id).map_err(|(_, e)| e.wrap("failed to validate key id"))?;
    validate_annotations(&object.annotations).map_err(|e| e.wrap("failed to validate annotations"))
}

/// `validateEncryptedDEKSource`.
fn validate_encrypted_dek_source(source: &[u8]) -> Result<(), Error> {
    if source.is_empty() {
        return Err(Error::new("encrypted DEK source is empty"));
    }
    if source.len() > ENCRYPTED_DEK_SOURCE_MAX_SIZE {
        return Err(Error::new(format!(
            "encrypted DEK source is {} bytes, which exceeds the max size of {ENCRYPTED_DEK_SOURCE_MAX_SIZE}",
            source.len()
        )));
    }
    Ok(())
}

/// `validateAnnotations`: keys are fully qualified domain names, and keys and
/// values together stay below 32 kB.
fn validate_annotations(annotations: &HashMap<String, Vec<u8>>) -> Result<(), Error> {
    let mut errors: Vec<String> = Vec::new();
    let mut total = 0;
    let path = Path::new("annotations");
    for (key, value) in annotations {
        let field_errors = is_fully_qualified_domain_name(&path, key);
        errors.extend(field_errors.iter().map(ToString::to_string));
        total += key.len() + value.len();
    }
    if total > ANNOTATIONS_MAX_SIZE {
        errors.push(format!(
            "total size of annotations is {total}, which exceeds the max size of {ANNOTATIONS_MAX_SIZE}"
        ));
    }
    match errors.len() {
        0 => Ok(()),
        1 => Err(Error::new(errors.remove(0))),
        _ => Err(Error::new(format!("[{}]", errors.join(", ")))),
    }
}

/// `ValidateKeyID`. The error carries the code used as the metric label.
pub fn validate_key_id(key_id: &str) -> Result<(), (&'static str, Error)> {
    if key_id.is_empty() {
        return Err(("empty", Error::new("keyID is empty")));
    }
    if key_id.len() > KEY_ID_MAX_SIZE {
        return Err((
            "too_long",
            Error::new(format!(
                "keyID is {} bytes, which exceeds the max size of {KEY_ID_MAX_SIZE}",
                key_id.len()
            )),
        ));
    }
    Ok(())
}

/// `generateCacheKey`: the type, the length-prefixed DEK source and key ID,
/// then the annotations in key order.
fn generate_cache_key(
    source_type: EncryptedDekSourceType,
    source: &[u8],
    key_id: &str,
    annotations: &HashMap<String, Vec<u8>>,
) -> Result<Vec<u8>, Error> {
    fn prefixed(out: &mut Vec<u8>, bytes: &[u8]) -> Result<(), Error> {
        // cryptobyte's `AddUint16LengthPrefixed` error
        let len = u16::try_from(bytes.len()).map_err(|_| {
            Error::new(format!(
                "cryptobyte: pending child length {} exceeds 2-byte length prefix",
                bytes.len()
            ))
        })?;
        out.extend_from_slice(&len.to_be_bytes());
        out.extend_from_slice(bytes);
        Ok(())
    }

    let mut out = (source_type as u32).to_be_bytes().to_vec();
    prefixed(&mut out, source)?;
    prefixed(&mut out, key_id.as_bytes())?;
    if annotations.is_empty() {
        return Ok(out);
    }
    out.extend_from_slice(&(annotations.len() as u32).to_be_bytes());
    let mut keys: Vec<&String> = annotations.keys().collect();
    keys.sort();
    for key in keys {
        prefixed(&mut out, key.as_bytes())?;
        prefixed(&mut out, &annotations[key])?;
    }
    Ok(out)
}

#[cfg(test)]
#[path = "envelope_tests.rs"]
mod tests;

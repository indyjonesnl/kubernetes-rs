//! Port of `k8s.io/apiserver/pkg/storage/value/encrypt/aes/aes_extended_nonce.go`
//! and `cache.go` (HKDF extended-nonce AES-GCM).
//!
//! [`new_hkdf_extended_nonce_gcm_transformer`] is the same as
//! [`super::aes::new_gcm_transformer`] but trades storage, memory and CPU to
//! work around the limitations of AES-GCM's 12 byte nonce size. The seed is
//! assumed to be a cryptographically strong slice of
//! [`MIN_SEED_SIZE_EXTENDED_NONCE_GCM`]+ random bytes. Unlike the plain GCM
//! transformer, this function is immune to the birthday attack because a new
//! key is generated per encryption via a key derivation function:
//! KDF(seed, random_bytes) -> key. The derived key is only used once as an
//! AES-GCM key with a random 12 byte nonce.
//!
//! Deliberate differences from upstream:
//! - The KDF cache is keyed by the [`Context::authenticated_data`] bytes
//!   (`Vec<u8>`) instead of `unsafe.String` over the same bytes. The two are
//!   equivalent: the authenticated data is bytes-with-no-meaning, and in
//!   upstream it is used only as a cache key, never for comparison beyond
//!   byte equality.
//! - Upstream's `simpleCache` records a 10 minute TTL, but
//!   `AllowExpiredGet = true`: stale entries are always valid for us — the
//!   TTL only bounds cache growth. The port therefore keeps no expiration
//!   or eviction machinery and never gates reads on age, which is the
//!   effective behaviour of the upstream code.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use hkdf::Hkdf;
use sha2::Sha256;

use super::aes::{new_cipher, new_gcm_transformer, random_nonce};
use super::{Context, Error, Read, Transformer, Write};

/// `infoSizeExtendedNonceGCM`: the size of the random `info` bytes prepended
/// to every write. Equal to upstream's `commonSize`.
pub const INFO_SIZE_EXTENDED_NONCE_GCM: usize = 32;

/// `derivedKeySizeExtendedNonceGCM`: the size of the key derived from the seed
/// and info. Equal to upstream's `commonSize`.
pub const DERIVED_KEY_SIZE_EXTENDED_NONCE_GCM: usize = 32;

/// `MinSeedSizeExtendedNonceGCM`: the minimum size of a seed. Equal to
/// upstream's `commonSize`.
pub const MIN_SEED_SIZE_EXTENDED_NONCE_GCM: usize = 32;

/// `transformerWithInfo`: prepends extra prepended bytes (`info`, the opaque
/// random value the derived key is computed from) to writes, strips them from
/// reads, and delegates to the inner GCM transformer.
struct TransformerWithInfo {
    transformer: Arc<dyn Transformer>,
    info: Vec<u8>,
}

impl Read for TransformerWithInfo {
    fn transform_from_storage(
        &self,
        data: &[u8],
        data_ctx: &dyn Context,
    ) -> Result<(Vec<u8>, bool), Error> {
        if !data.starts_with(&self.info) {
            return Err(Error::new(
                "the stored data is missing the required info prefix",
            ));
        }
        self.transformer
            .transform_from_storage(&data[self.info.len()..], data_ctx)
    }
}

impl Write for TransformerWithInfo {
    fn transform_to_storage(&self, data: &[u8], data_ctx: &dyn Context) -> Result<Vec<u8>, Error> {
        let out = self.transformer.transform_to_storage(data, data_ctx)?;
        let mut result = Vec::with_capacity(self.info.len() + out.len());
        result.extend_from_slice(&self.info);
        result.extend_from_slice(&out);
        Ok(result)
    }
}

/// `simpleCache` (upstream `cache.go`): caches transformer-with-info by the
/// authenticated data of the `Context`. Entries never expire (upstream sets
/// `AllowExpiredGet = true`), so the TTL upstream records is informational
/// only and is not modelled here.
#[derive(Default)]
struct SimpleCache {
    entries: Mutex<HashMap<Vec<u8>, Arc<TransformerWithInfo>>>,
}

impl SimpleCache {
    /// `get`: given the info and context, return the cached transformer, or
    /// `None` if it is absent or does not match (stale entry).
    fn get(&self, info: &[u8], data_ctx: &dyn Context) -> Option<Arc<TransformerWithInfo>> {
        let entries = self.entries.lock().unwrap();
        let transformer = entries.get(data_ctx.authenticated_data())?;
        if transformer.info.as_slice() == info {
            Some(transformer.clone())
        } else {
            None
        }
    }

    /// `set`: caches the transformer under the authenticated-data key,
    /// overwriting any previous entry for the same key (as upstream does).
    fn set(&self, data_ctx: &dyn Context, transformer: Arc<TransformerWithInfo>) {
        let auth = data_ctx.authenticated_data();
        assert!(!auth.is_empty(), "authenticated data must not be empty");
        assert!(!transformer.info.is_empty(), "info must not be empty");
        self.entries
            .lock()
            .unwrap()
            .insert(auth.to_vec(), transformer);
    }
}

/// `extendedNonceGCM` (upstream `aes_extended_nonce.go`).
pub struct ExtendedNonceGcm {
    seed: Vec<u8>,
    cache: SimpleCache,
}

impl ExtendedNonceGcm {
    /// `sha256KDFExpandOnly`: HKDF-Expand (PRK = seed, no Extract step) with
    /// `sha256.New` reading `derivedKeySizeExtendedNonceGCM` bytes.
    fn sha256_kdf_expand_only(&self, info: &[u8]) -> Result<Vec<u8>, Error> {
        let kdf = Hkdf::<Sha256>::from_prk(&self.seed)
            .map_err(|_| Error::new("failed to read a derived key from KDF"))?;
        let mut key = vec![0u8; DERIVED_KEY_SIZE_EXTENDED_NONCE_GCM];
        kdf.expand(info, &mut key)
            .map_err(|e| Error::new(format!("failed to read a derived key from KDF: {e}")))?;
        Ok(key)
    }

    /// `derivedKeyTransformer`: on the read path, the cache is consulted
    /// first; on a miss (or on the write path, which never reads), a fresh
    /// key is derived from the seed and info, a transformer is built from
    /// it, and the result is cached under the context's authenticated data.
    fn derived_key_transformer(
        &self,
        info: &[u8],
        data_ctx: &dyn Context,
        write: bool,
    ) -> Result<Arc<TransformerWithInfo>, Error> {
        if !write {
            if let Some(transformer) = self.cache.get(info, data_ctx) {
                return Ok(transformer);
            }
        }

        // on read, this is a subslice of a much larger slice and we do not
        // want to hold onto that larger slice
        let info = info.to_vec();

        let key = self
            .sha256_kdf_expand_only(&info)
            .map_err(|e| Error::new(format!("failed to KDF expand seed with info: {e}")))?;

        let transformer = new_gcm_transformer_with_info(&key, info).map_err(|e| {
            Error::new(format!(
                "failed to build transformer with KDF derived key: {e}"
            ))
        })?;

        self.cache.set(data_ctx, transformer.clone());

        Ok(transformer)
    }
}

/// `newGCMTransformerWithInfo`: builds an `transformerWithInfo` wrapping the
/// standard GCM transformer derived from the KDF.
fn new_gcm_transformer_with_info(
    key: &[u8],
    info: Vec<u8>,
) -> Result<Arc<TransformerWithInfo>, Error> {
    let block = new_cipher(key)?;
    let transformer = new_gcm_transformer(&block)?;
    Ok(Arc::new(TransformerWithInfo {
        transformer: Arc::from(transformer),
        info,
    }))
}

impl Read for ExtendedNonceGcm {
    fn transform_from_storage(
        &self,
        data: &[u8],
        data_ctx: &dyn Context,
    ) -> Result<(Vec<u8>, bool), Error> {
        if data.len() < INFO_SIZE_EXTENDED_NONCE_GCM {
            return Err(Error::new(
                "the stored data was shorter than the required size",
            ));
        }

        let info = &data[..INFO_SIZE_EXTENDED_NONCE_GCM];

        let transformer = self
            .derived_key_transformer(info, data_ctx, false)
            .map_err(|e| Error::new(format!("failed to derive read key from KDF: {e}")))?;

        transformer.transform_from_storage(data, data_ctx)
    }
}

impl Write for ExtendedNonceGcm {
    fn transform_to_storage(&self, data: &[u8], data_ctx: &dyn Context) -> Result<Vec<u8>, Error> {
        let mut info = vec![0u8; INFO_SIZE_EXTENDED_NONCE_GCM];
        random_nonce(&mut info)
            .map_err(|e| Error::new(format!("failed to generate info for KDF: {e}")))?;

        let transformer = self
            .derived_key_transformer(&info, data_ctx, true)
            .map_err(|e| Error::new(format!("failed to derive write key from KDF: {e}")))?;

        transformer.transform_to_storage(data, data_ctx)
    }
}

/// `NewHKDFExtendedNonceGCMTransformer` is the same as
/// [`super::aes::new_gcm_transformer`] but trades storage, memory and CPU to
/// work around the limitations of AES-GCM's 12 byte nonce size. The seed is
/// assumed to be a cryptographically strong slice of
/// [`MIN_SEED_SIZE_EXTENDED_NONCE_GCM`]+ random bytes.
pub fn new_hkdf_extended_nonce_gcm_transformer(seed: &[u8]) -> Result<Box<dyn Transformer>, Error> {
    let seed_len = seed.len();
    if seed_len < MIN_SEED_SIZE_EXTENDED_NONCE_GCM {
        return Err(Error::new(format!(
            "invalid seed length {seed_len} used for key generation"
        )));
    }
    Ok(Box::new(ExtendedNonceGcm {
        seed: seed.to_vec(),
        cache: SimpleCache::default(),
    }))
}

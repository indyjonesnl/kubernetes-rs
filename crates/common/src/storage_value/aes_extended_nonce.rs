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

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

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

/// `cacheTTL`: the TTL of KDF cache entries (upstream `aes_extended_nonce.go`).
/// We assume that the authenticated data is the storage path; the TTL bounds
/// cache growth from clients creating resources with new names.
const CACHE_TTL: Duration = Duration::from_secs(10 * 60);

struct CacheEntry {
    transformer: Arc<TransformerWithInfo>,
    generation: u64,
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct HeapEntry {
    expiry: Instant,
    generation: u64,
    key: Vec<u8>,
}

#[derive(Default)]
struct CacheState {
    cache: HashMap<Vec<u8>, CacheEntry>,
    /// Min-heap on expiry (`expiringHeap`).
    heap: BinaryHeap<Reverse<HeapEntry>>,
    generation: u64,
}

/// `simpleCache` (upstream `cache.go`) over `utilcache.Expiring` with
/// `AllowExpiredGet = true`: caches transformer-with-info by the authenticated
/// data of the `Context`. Stale entries are always valid for reads (for a
/// given info the transformer is always the same); the TTL only prevents
/// unbounded growth, enforced by garbage collection inline on every `set`
/// (`Expiring.Set` -> `gc`).
struct SimpleCache {
    state: Mutex<CacheState>,
    ttl: Duration,
    clock: Box<dyn Fn() -> Instant + Send + Sync>,
}

impl Default for SimpleCache {
    fn default() -> Self {
        Self::new(Box::new(Instant::now), CACHE_TTL)
    }
}

impl SimpleCache {
    /// `newSimpleCache`.
    fn new(clock: Box<dyn Fn() -> Instant + Send + Sync>, ttl: Duration) -> Self {
        Self {
            state: Mutex::new(CacheState::default()),
            ttl,
            clock,
        }
    }

    /// `get`: given the info and context, return the cached transformer, or
    /// `None` if it is absent or does not match (stale entry). Expiry is not
    /// consulted (`AllowExpiredGet`).
    fn get(&self, info: &[u8], data_ctx: &dyn Context) -> Option<Arc<TransformerWithInfo>> {
        let state = self.state.lock().unwrap();
        let entry = state.cache.get(data_ctx.authenticated_data())?;
        if entry.transformer.info.as_slice() == info {
            Some(entry.transformer.clone())
        } else {
            None
        }
    }

    /// `set`: caches the transformer under the authenticated-data key,
    /// overwriting any previous entry for the same key, then garbage
    /// collects expired entries (`Expiring.Set`).
    fn set(&self, data_ctx: &dyn Context, transformer: Arc<TransformerWithInfo>) {
        let auth = data_ctx.authenticated_data();
        assert!(!auth.is_empty(), "authenticated data must not be empty");
        assert!(!transformer.info.is_empty(), "info must not be empty");

        let now = (self.clock)();
        let expiry = now + self.ttl;

        let mut state = self.state.lock().unwrap();
        state.generation += 1;
        let generation = state.generation;
        state.cache.insert(
            auth.to_vec(),
            CacheEntry {
                transformer,
                generation,
            },
        );

        // Run GC inline before pushing the new entry.
        Self::gc(&mut state, now);

        state.heap.push(Reverse(HeapEntry {
            expiry,
            generation,
            key: auth.to_vec(),
        }));
    }

    /// `Expiring.gc`: pop heap entries whose expiry is not after `now`,
    /// deleting the cache entry only if its generation still matches
    /// (`del(key, generation)`), so a newer overwrite survives.
    fn gc(state: &mut CacheState, now: Instant) {
        while let Some(Reverse(top)) = state.heap.peek() {
            if now < top.expiry {
                return;
            }
            let Reverse(cleanup) = state.heap.pop().expect("peeked");
            if state
                .cache
                .get(&cleanup.key)
                .is_some_and(|e| e.generation == cleanup.generation)
            {
                state.cache.remove(&cleanup.key);
            }
        }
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    struct Ctx(Vec<u8>);
    impl Context for Ctx {
        fn authenticated_data(&self) -> &[u8] {
            &self.0
        }
    }

    fn twi(info: &[u8]) -> Arc<TransformerWithInfo> {
        new_gcm_transformer_with_info(&[7u8; 32], info.to_vec()).unwrap()
    }

    /// `Expiring` + `AllowExpiredGet`: expired entries stay readable until a
    /// later `set` garbage collects them; an overwrite survives the stale
    /// heap entry of its predecessor (generation check).
    #[test]
    fn cache_gc_runs_on_set_and_reads_allow_expired() {
        let base = Instant::now();
        let offset = Arc::new(AtomicU64::new(0));
        let o = offset.clone();
        let cache = SimpleCache::new(
            Box::new(move || base + Duration::from_secs(o.load(Ordering::SeqCst))),
            Duration::from_secs(10),
        );
        let (a, b, c) = (Ctx(b"a".to_vec()), Ctx(b"b".to_vec()), Ctx(b"c".to_vec()));
        cache.set(&a, twi(b"info-a"));
        cache.set(&b, twi(b"info-b"));

        // Past the TTL: reads still hit (AllowExpiredGet), nothing collected.
        offset.store(11, Ordering::SeqCst);
        assert!(cache.get(b"info-a", &a).is_some());
        assert_eq!(cache.state.lock().unwrap().cache.len(), 2);

        // Overwrite "b" (newer generation), then set "c": gc drops stale "a"
        // but keeps the overwritten "b" entry.
        cache.set(&b, twi(b"info-b2"));
        assert!(cache.get(b"info-a", &a).is_none(), "a collected on set");
        assert!(cache.get(b"info-b2", &b).is_some());

        // Heap entry of b's first generation has expired; "b"'s overwrite
        // (expiry 21) must survive a gc at t=12.
        offset.store(12, Ordering::SeqCst);
        cache.set(&c, twi(b"info-c"));
        assert!(cache.get(b"info-b2", &b).is_some());
        assert!(cache.get(b"info-c", &c).is_some());

        // Far future: next set collects everything older.
        offset.store(100, Ordering::SeqCst);
        cache.set(&a, twi(b"info-a2"));
        let st = cache.state.lock().unwrap();
        assert_eq!(st.cache.len(), 1);
        assert_eq!(st.heap.len(), 1);
    }
}

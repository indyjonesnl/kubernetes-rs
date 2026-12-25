//! `envelope/envelope.go`: KEK-DEK envelope encryption with a KMS v1 plugin.
//! Every write makes a new data encryption key (DEK) and stores it, encrypted
//! by the plugin, in front of the data.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use kubernetes_rs_common::storage_value::{
    aes, aescbc, record_cache_miss, Context, Error, Read, Transformer, Write,
};

use super::Service;
use crate::kmsv2::metrics;

/// `union` of the current AES-GCM transformer and the AES-CBC one that wrote
/// data before v1.25 (`unionTransformers`, encryptionconfig/config.go:884).
struct GcmOrCbc {
    gcm: Box<dyn Transformer>,
    cbc: Box<dyn Transformer>,
}

impl Read for GcmOrCbc {
    fn transform_from_storage(
        &self,
        data: &[u8],
        data_ctx: &dyn Context,
    ) -> Result<(Vec<u8>, bool), Error> {
        let gcm = match self.gcm.transform_from_storage(data, data_ctx) {
            Ok(result) => return Ok(result),
            Err(e) => e,
        };
        match self.cbc.transform_from_storage(data, data_ctx) {
            // read with the old transformer: rewrite even if unchanged
            Ok((out, _)) => Ok((out, true)),
            Err(cbc) if cbc.message() == gcm.message() => Err(gcm),
            Err(cbc) => Err(Error::new(format!("[{gcm}, {cbc}]"))),
        }
    }
}

impl Write for GcmOrCbc {
    fn transform_to_storage(&self, data: &[u8], data_ctx: &dyn Context) -> Result<Vec<u8>, Error> {
        self.gcm.transform_to_storage(data, data_ctx)
    }
}

/// The base transformer of a DEK (`envelopePrefixTransformer`).
fn dek_transformer(key: &[u8]) -> Result<Arc<dyn Transformer>, Error> {
    let block = aes::new_cipher(key)?;
    Ok(Arc::new(GcmOrCbc {
        gcm: aes::new_gcm_transformer(&block)?,
        cbc: aescbc::new_cbc_transformer(&block),
    }))
}

/// `lru.Cache`: decrypt transformers by encrypted DEK.
#[derive(Default)]
struct Lru {
    entries: HashMap<Vec<u8>, (Arc<dyn Transformer>, u64)>,
    /// Keys by last use, oldest first.
    used: BTreeMap<u64, Vec<u8>>,
    clock: u64,
}

impl Lru {
    fn get(&mut self, key: &[u8]) -> Option<Arc<dyn Transformer>> {
        self.clock += 1;
        let (transformer, used) = self.entries.get_mut(key)?;
        self.used.remove(used);
        *used = self.clock;
        self.used.insert(self.clock, key.to_vec());
        Some(transformer.clone())
    }

    fn add(&mut self, key: &[u8], transformer: Arc<dyn Transformer>, size: usize) {
        self.clock += 1;
        if let Some((_, used)) = self.entries.insert(key.to_vec(), (transformer, self.clock)) {
            self.used.remove(&used);
        }
        self.used.insert(self.clock, key.to_vec());
        while self.entries.len() > size {
            let Some((_, oldest)) = self.used.pop_first() else {
                break;
            };
            self.entries.remove(&oldest);
        }
    }
}

/// `envelopeTransformer`.
struct EnvelopeTransformer {
    service: Arc<dyn Service>,
    /// `None` when `cachesize` disables the DEK cache.
    cache: Option<(Mutex<Lru>, usize)>,
}

/// `NewEnvelopeTransformer`: `cache_size` decrypted DEKs are kept; none when
/// it is zero or negative.
pub fn new_envelope_transformer(
    service: Arc<dyn Service>,
    cache_size: i32,
) -> Box<dyn Transformer> {
    metrics::register_metrics();
    Box::new(EnvelopeTransformer {
        service,
        cache: usize::try_from(cache_size)
            .ok()
            .filter(|size| *size > 0)
            .map(|size| (Mutex::default(), size)),
    })
}

impl EnvelopeTransformer {
    fn cached(&self, encrypted_key: &[u8]) -> Option<Arc<dyn Transformer>> {
        let (cache, _) = self.cache.as_ref()?;
        let mut cache = cache.lock().unwrap_or_else(|e| e.into_inner());
        cache.get(encrypted_key)
    }

    /// `addTransformer`.
    fn add_transformer(
        &self,
        encrypted_key: &[u8],
        key: &[u8],
    ) -> Result<Arc<dyn Transformer>, Error> {
        let transformer = dek_transformer(key)?;
        if let Some((cache, size)) = &self.cache {
            let mut cache = cache.lock().unwrap_or_else(|e| e.into_inner());
            cache.add(encrypted_key, transformer.clone(), *size);
            metrics::record_dek_cache_fill_percent(cache.entries.len() as f64 / *size as f64);
        }
        Ok(transformer)
    }
}

impl Read for EnvelopeTransformer {
    fn transform_from_storage(
        &self,
        data: &[u8],
        data_ctx: &dyn Context,
    ) -> Result<(Vec<u8>, bool), Error> {
        metrics::record_arrival(metrics::FROM_STORAGE_LABEL, Instant::now());
        // The encrypted DEK behind its 16 bit length.
        let (encrypted_key, encrypted) = data
            .split_first_chunk::<2>()
            .and_then(|(len, rest)| rest.split_at_checked(u16::from_be_bytes(*len).into()))
            .ok_or_else(|| {
                Error::new("invalid data encountered by envelope transformer: failed to read uint16 length prefixed data")
            })?;
        let transformer = match self.cached(encrypted_key) {
            Some(transformer) => transformer,
            None => {
                if self.cache.is_some() {
                    record_cache_miss();
                }
                let key = self.service.decrypt(encrypted_key)?;
                self.add_transformer(encrypted_key, &key)?
            }
        };
        transformer.transform_from_storage(encrypted, data_ctx)
    }
}

impl Write for EnvelopeTransformer {
    fn transform_to_storage(&self, data: &[u8], data_ctx: &dyn Context) -> Result<Vec<u8>, Error> {
        metrics::record_arrival(metrics::TO_STORAGE_LABEL, Instant::now());
        let key = aes::generate_key(32)?;
        let encrypted_key = self.service.encrypt(&key)?;
        let transformer = self.add_transformer(&encrypted_key, &key)?;
        let encrypted = transformer.transform_to_storage(data, data_ctx)?;
        let len = u16::try_from(encrypted_key.len()).map_err(|_| {
            Error::new(format!(
                "cryptobyte: pending child length {} exceeds 2-byte length prefix",
                encrypted_key.len()
            ))
        })?;
        Ok([
            len.to_be_bytes().as_slice(),
            &encrypted_key,
            encrypted.as_slice(),
        ]
        .concat())
    }
}

#[cfg(test)]
#[path = "envelope_tests.rs"]
mod tests;

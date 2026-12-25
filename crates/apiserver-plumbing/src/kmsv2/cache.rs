//! `envelope/kmsv2/cache.go`: decrypt transformers by encrypted DEK source.

use kubernetes_rs_common::storage_value::Transformer;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use super::metrics;

/// Each transformer with when it expires.
type Entries = HashMap<[u8; 32], (Arc<dyn Transformer>, Instant)>;

pub(super) type Clock = Box<dyn Fn() -> Instant + Send + Sync>;

/// `simpleCache` over `utilcache.Expiring` with `AllowExpiredGet`: a key only
/// ever maps to one decrypt transformer, so an expired entry stays readable
/// until the next `set` collects it.
pub(super) struct SimpleCache {
    entries: Mutex<Entries>,
    ttl: Duration,
    clock: Clock,
    provider_name: String,
}

impl SimpleCache {
    pub(super) fn new(clock: Clock, ttl: Duration, provider_name: &str) -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
            ttl,
            clock,
            provider_name: provider_name.to_string(),
        }
    }

    pub(super) fn get(&self, key: &[u8]) -> Option<Arc<dyn Transformer>> {
        let entries = self.entries.lock().unwrap();
        entries.get(&key_func(key)).map(|(t, _)| t.clone())
    }

    pub(super) fn set(&self, key: &[u8], transformer: Arc<dyn Transformer>) {
        assert!(!key.is_empty(), "key must not be empty");
        let now = (self.clock)();
        let mut entries = self.entries.lock().unwrap();
        entries.retain(|_, (_, expiry)| now < *expiry);
        entries.insert(key_func(key), (transformer, now + self.ttl));
        metrics::record_dek_source_cache_size(&self.provider_name, entries.len());
    }
}

/// `keyFunc`: hashed, to lower the memory the cache needs.
fn key_func(key: &[u8]) -> [u8; 32] {
    Sha256::digest(key).into()
}

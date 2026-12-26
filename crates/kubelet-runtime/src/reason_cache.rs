//! `ReasonCache` (pkg/kubelet/reason_cache.go): why the latest start of a
//! container failed, so that its status can say so. Best effort, as upstream:
//! it is not persisted, and the least recently used entry is dropped when full.

use std::collections::HashMap;
use std::sync::Mutex;

/// `maxReasonCacheEntries`.
pub const MAX_REASON_CACHE_ENTRIES: usize = 1000;

/// `ReasonItem`: `Err.Error()`, which becomes `waiting.reason`, and the message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReasonItem {
    pub reason: &'static str,
    pub message: String,
}

#[derive(Default)]
struct Entries {
    /// Keyed by pod UID and container name, with the tick of the last use.
    items: HashMap<(String, String), (u64, ReasonItem)>,
    tick: u64,
}

#[derive(Default)]
pub struct ReasonCache {
    entries: Mutex<Entries>,
}

impl ReasonCache {
    pub fn add(&self, uid: &str, name: &str, item: ReasonItem) {
        let mut entries = self.entries.lock().unwrap();
        entries.tick += 1;
        let tick = entries.tick;
        let key = (uid.to_string(), name.to_string());
        if entries.items.len() >= MAX_REASON_CACHE_ENTRIES && !entries.items.contains_key(&key) {
            let oldest = entries
                .items
                .iter()
                .min_by_key(|(_, (used, _))| *used)
                .map(|(key, _)| key.clone());
            if let Some(oldest) = oldest {
                entries.items.remove(&oldest);
            }
        }
        entries.items.insert(key, (tick, item));
    }

    pub fn remove(&self, uid: &str, name: &str) {
        self.entries
            .lock()
            .unwrap()
            .items
            .remove(&(uid.to_string(), name.to_string()));
    }

    pub fn get(&self, uid: &str, name: &str) -> Option<ReasonItem> {
        let mut entries = self.entries.lock().unwrap();
        entries.tick += 1;
        let tick = entries.tick;
        let (used, item) = entries
            .items
            .get_mut(&(uid.to_string(), name.to_string()))?;
        *used = tick;
        Some(item.clone())
    }
}

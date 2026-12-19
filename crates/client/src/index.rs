//! A keyed store with secondary indexes.
//!
//! Port of client-go's `threadSafeMap` + `storeIndex`
//! (`staging/src/k8s.io/client-go/tools/cache/thread_safe_store.go`: `Add`,
//! `Update`, `Delete`, `Replace`, `ByIndex` :360, `IndexKeys` :378,
//! `ListIndexFuncValues` :389, `AddIndexers` :405, `updateSingleIndex` :177,
//! `deleteKeyFromIndex`) and `tools/cache/index.go`
//! (`MetaNamespaceIndexFunc`, `NamespaceIndex`).
//!
//! Index values are kept as `index name -> value -> set of store keys`; an
//! empty set is removed when its last key leaves, as upstream does
//! (`TestThreadSafeStoreDeleteRemovesEmptySetsFromIndex`).

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, RwLock};

/// `cache.IndexFunc`: the index values an object contributes.
/// Fallible, as upstream (`func(obj interface{}) ([]string, error)`, index.go).
pub type IndexFunc<T> = Arc<dyn Fn(&T) -> Result<Vec<String>, String> + Send + Sync>;

/// `cache.NamespaceIndex`.
pub const NAMESPACE_INDEX: &str = "namespace";

/// `MetaNamespaceIndexFunc` (index.go:85) for a namespace accessor.
/// `namespace_of` stands in for `meta.Accessor(obj)` + `GetNamespace()`:
/// `Err` = the object has no metadata (upstream: `object has no meta: %v`);
/// `Ok("")` = cluster-scoped, indexed under `""`.
pub fn meta_namespace_index_func<T>(
    namespace_of: impl Fn(&T) -> Result<String, String> + Send + Sync + 'static,
) -> IndexFunc<T> {
    Arc::new(move |obj| match namespace_of(obj) {
        Ok(ns) => Ok(vec![ns]),
        Err(e) => Err(format!("object has no meta: {e}")),
    })
}

struct Inner<T> {
    items: HashMap<String, Arc<T>>,
    indexers: HashMap<String, IndexFunc<T>>,
    indices: HashMap<String, HashMap<String, BTreeSet<String>>>,
}

impl<T> Inner<T> {
    /// `updateSingleIndex`: move `key` from the old object's values to the new
    /// one's. `None` old = create; `None` new = delete.
    ///
    /// Like upstream `updateSingleIndex` (thread_safe_store.go:157-183), an
    /// indexer error panics: "unable to calculate an index entry for key %q on
    /// index %q: %v".
    fn update_single_index(&mut self, name: &str, old: Option<&T>, new: Option<&T>, key: &str) {
        let Some(func) = self.indexers.get(name).cloned() else {
            return;
        };
        let calc = |o: &T| {
            func(o).unwrap_or_else(|e| {
                panic!("unable to calculate an index entry for key {key:?} on index {name:?}: {e}")
            })
        };
        let old_values = old.map(calc).unwrap_or_default();
        let new_values = new.map(calc).unwrap_or_default();
        if old_values.len() == 1 && new_values.len() == 1 && old_values == new_values {
            // Common case: single, unchanged value.
            return;
        }
        let idx = self.indices.entry(name.to_string()).or_default();
        for v in &old_values {
            if let Some(set) = idx.get_mut(v) {
                set.remove(key);
                if set.is_empty() {
                    idx.remove(v);
                }
            }
        }
        for v in new_values {
            idx.entry(v).or_default().insert(key.to_string());
        }
    }

    fn update_indices(&mut self, old: Option<&T>, new: Option<&T>, key: &str) {
        let names: Vec<String> = self.indexers.keys().cloned().collect();
        for name in names {
            self.update_single_index(&name, old, new, key);
        }
    }
}

/// `ThreadSafeStoreTransaction` (thread_safe_store.go:70-74): one keyed write.
/// `Add` and `Update` are the same write (`addLocked` calls `updateLocked`);
/// the type only tells `processDeltasInBatch` which handler callback to run.
pub enum Transaction<T> {
    Add(String, Arc<T>),
    Update(String, Arc<T>),
    Delete(String),
}

/// `TransactionStore` (store.go:92-96): apply several writes under one lock
/// acquisition.
pub trait TransactionStore<T> {
    /// `threadSafeMap.Transaction` (thread_safe_store.go:247-269): every write
    /// in order under one write lock. Returns, per write, the object it
    /// replaced or deleted (what `processDeltasInBatch` reads with `Get` before
    /// the transaction; the same thing because the keys of a batch are unique).
    /// A store that cannot apply some writes returns a [`TransactionError`]
    /// (store.go:100-110) naming the ones it did.
    fn transaction(
        &self,
        txns: Vec<Transaction<T>>,
    ) -> Result<Vec<Option<Arc<T>>>, TransactionError<T>>;
}

/// `TransactionError` (store.go:100-110).
pub struct TransactionError<T> {
    /// `SuccessfulIndices`: the writes that were applied.
    pub successful_indices: Vec<usize>,
    /// What each of those writes replaced or deleted, in the same order.
    pub olds: Vec<Option<Arc<T>>>,
    /// `TotalTransactions`
    pub total_transactions: usize,
    pub errors: Vec<String>,
}

impl<T> std::fmt::Display for TransactionError<T> {
    /// store.go:106-109.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "failed to execute ({}/{}) transactions failed due to: [{}]",
            self.total_transactions - self.successful_indices.len(),
            self.total_transactions,
            self.errors.join(" ")
        )
    }
}

impl<T> TransactionStore<T> for IndexedStore<T> {
    fn transaction(
        &self,
        txns: Vec<Transaction<T>>,
    ) -> Result<Vec<Option<Arc<T>>>, TransactionError<T>> {
        let mut g = self.write();
        let mut olds = Vec::with_capacity(txns.len());
        for txn in txns {
            match txn {
                Transaction::Add(key, obj) | Transaction::Update(key, obj) => {
                    let old = g.items.insert(key.clone(), obj.clone());
                    g.update_indices(old.as_deref(), Some(&*obj), &key);
                    olds.push(old);
                }
                Transaction::Delete(key) => {
                    let old = g.items.remove(&key);
                    if let Some(o) = &old {
                        g.update_indices(Some(&**o), None, &key);
                    }
                    olds.push(old);
                }
            }
        }
        Ok(olds)
    }
}

/// `threadSafeMap` with indexers.
pub struct IndexedStore<T> {
    inner: RwLock<Inner<T>>,
}

impl<T> IndexedStore<T> {
    // A Go mutex is released by `defer` when updateSingleIndex panics; match
    // that by ignoring poison rather than wedging the store.
    fn write(&self) -> std::sync::RwLockWriteGuard<'_, Inner<T>> {
        self.inner.write().unwrap_or_else(|e| e.into_inner())
    }

    fn read(&self) -> std::sync::RwLockReadGuard<'_, Inner<T>> {
        self.inner.read().unwrap_or_else(|e| e.into_inner())
    }

    /// `NewThreadSafeStore(indexers, indices)`.
    pub fn new(indexers: HashMap<String, IndexFunc<T>>) -> Self {
        Self {
            inner: RwLock::new(Inner {
                items: HashMap::new(),
                indexers,
                indices: HashMap::new(),
            }),
        }
    }

    /// As [`Self::insert`], sharing the object: the store keeps `Arc<T>`
    /// (client-go stores pointers), so readers via [`Self::get_arc`] never
    /// clone the object.
    pub fn insert_arc(&self, key: &str, obj: Arc<T>) -> Option<Arc<T>> {
        let mut g = self.write();
        let old = g.items.insert(key.to_string(), obj.clone());
        g.update_indices(old.as_deref(), Some(&*obj), key);
        old
    }

    /// `List` without cloning the objects.
    pub fn items_arc(&self) -> Vec<Arc<T>> {
        self.read().items.values().cloned().collect()
    }

    /// `ListKeys`: every key currently held.
    pub fn keys(&self) -> Vec<String> {
        self.read().items.keys().cloned().collect()
    }

    /// `GetByKey` without cloning the object.
    pub fn get_arc(&self, key: &str) -> Option<Arc<T>> {
        self.read().items.get(key).cloned()
    }

    pub fn len(&self) -> usize {
        self.read().items.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// `Replace` (thread_safe_store.go:329): swap in the given objects
    /// directly (`c.items = items`), preserving their allocations, and
    /// rebuild every index under the same write lock.
    pub fn replace_arc(&self, items: HashMap<String, Arc<T>>) {
        let mut g = self.write();
        g.items = items;
        g.indices.clear();
        let entries: Vec<(String, Arc<T>)> = g
            .items
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        for (key, obj) in entries {
            g.update_indices(None, Some(&*obj), &key);
        }
    }

    /// `Replace` from owned values; see [`Self::replace_arc`].
    pub fn replace(&self, items: HashMap<String, T>) {
        self.replace_arc(items.into_iter().map(|(k, v)| (k, Arc::new(v))).collect());
    }

    /// `AddIndexers`: a name clash is an error (`indexer conflict`); existing
    /// items are indexed under the new indexers.
    pub fn add_indexers(&self, new: HashMap<String, IndexFunc<T>>) -> Result<(), String> {
        let mut g = self.write();
        let mut clashes: Vec<&String> =
            new.keys().filter(|k| g.indexers.contains_key(*k)).collect();
        if !clashes.is_empty() {
            clashes.sort();
            return Err(format!("indexer conflict: {clashes:?}"));
        }
        let names: Vec<String> = new.keys().cloned().collect();
        g.indexers.extend(new);
        let entries: Vec<(String, Arc<T>)> = g
            .items
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        for (key, obj) in entries {
            for name in &names {
                g.update_single_index(name, None, Some(&*obj), &key);
            }
        }
        Ok(())
    }

    fn keys_by_index(g: &Inner<T>, index_name: &str, value: &str) -> Result<Vec<String>, String> {
        if !g.indexers.contains_key(index_name) {
            return Err(format!("Index with name {index_name} does not exist"));
        }
        Ok(g.indices
            .get(index_name)
            .and_then(|i| i.get(value))
            .map(|s| s.iter().cloned().collect())
            .unwrap_or_default())
    }

    /// `GetIndexers` (:396).
    /// `GetIndexers` (:396).
    pub fn get_indexers(&self) -> HashMap<String, IndexFunc<T>> {
        self.read().indexers.clone()
    }

    /// `Index` (thread_safe_store.go:343, `getKeysFromIndex` :88): the stored
    /// objects sharing any index value with `obj`, de-duplicated.
    pub fn index_arc(&self, index_name: &str, obj: &T) -> Result<Vec<Arc<T>>, String> {
        let g = self.read();
        let func = g
            .indexers
            .get(index_name)
            .ok_or_else(|| format!("Index with name {index_name} does not exist"))?;
        let values = func(obj)?;
        let mut keys = BTreeSet::new();
        if let Some(idx) = g.indices.get(index_name) {
            for v in &values {
                if let Some(set) = idx.get(v) {
                    keys.extend(set.iter().cloned());
                }
            }
        }
        Ok(keys
            .iter()
            .filter_map(|k| g.items.get(k).cloned())
            .collect())
    }

    /// `Delete`, returning the stored pointer.
    pub fn remove_arc(&self, key: &str) -> Option<Arc<T>> {
        let mut g = self.write();
        let old = g.items.remove(key)?;
        g.update_indices(Some(&*old), None, key);
        Some(old)
    }

    /// `ByIndex` without cloning the objects.
    pub fn by_index_arc(&self, index_name: &str, value: &str) -> Result<Vec<Arc<T>>, String> {
        let g = self.read();
        Ok(Self::keys_by_index(&g, index_name, value)?
            .iter()
            .filter_map(|k| g.items.get(k).cloned())
            .collect())
    }

    /// `IndexKeys` (sorted, as `sets.List`).
    pub fn index_keys(&self, index_name: &str, value: &str) -> Result<Vec<String>, String> {
        let g = self.read();
        Self::keys_by_index(&g, index_name, value)
    }

    /// `ListIndexFuncValues`.
    pub fn list_index_func_values(&self, index_name: &str) -> Vec<String> {
        let g = self.read();
        g.indices
            .get(index_name)
            .map(|i| i.keys().cloned().collect())
            .unwrap_or_default()
    }
}

/// Value-returning compatibility wrappers over the `Arc` accessors; these
/// are the only operations that need `T: Clone`.
impl<T: Clone> IndexedStore<T> {
    /// `Add`/`Update`: insert or replace `key`, keeping every index in step.
    /// Returns the object previously held under `key`.
    pub fn insert(&self, key: &str, obj: T) -> Option<T> {
        self.insert_arc(key, Arc::new(obj))
            .map(Arc::unwrap_or_clone)
    }

    /// `List`: a snapshot of all items.
    pub fn items(&self) -> Vec<T> {
        self.items_arc()
            .into_iter()
            .map(Arc::unwrap_or_clone)
            .collect()
    }

    /// Run `f` over a snapshot of all items while the store read lock is
    /// held, so no write can fall between the snapshot and `f`.
    pub fn items_locked<R>(&self, f: impl FnOnce(Vec<T>) -> R) -> R {
        let g = self.read();
        f(g.items.values().map(|a| (**a).clone()).collect())
    }

    /// `Delete`.
    pub fn remove(&self, key: &str) -> Option<T> {
        self.remove_arc(key).map(Arc::unwrap_or_clone)
    }

    pub fn get(&self, key: &str) -> Option<T> {
        self.get_arc(key).map(Arc::unwrap_or_clone)
    }

    /// `Replace` with the diff against the previous contents, computed and
    /// applied under ONE write lock (thread_safe_store.go `Replace`: lock,
    /// swap the whole item map, rebuild every index, unlock), so a concurrent
    /// reader never sees a half-applied list. Returns, in input order, each
    /// new object with the object it replaced (a repeated key replaces the
    /// earlier occurrence), then every previously held entry absent from
    /// `items`, sorted by key.
    #[allow(clippy::type_complexity)]
    pub fn replace_with_diff(
        &self,
        items: Vec<(String, T)>,
    ) -> (Vec<(T, Option<T>)>, Vec<(String, T)>) {
        let mut g = self.write();
        let mut next: HashMap<String, Arc<T>> = HashMap::with_capacity(items.len());
        let mut changes = Vec::with_capacity(items.len());
        for (key, obj) in items {
            let new = Arc::new(obj.clone());
            let old = next
                .insert(key.clone(), new)
                .or_else(|| g.items.get(&key).cloned())
                .map(|a| (*a).clone());
            changes.push((obj, old));
        }
        let mut gone: Vec<(String, T)> = g
            .items
            .iter()
            .filter(|(k, _)| !next.contains_key(*k))
            .map(|(k, v)| (k.clone(), (**v).clone()))
            .collect();
        gone.sort_by(|a, b| a.0.cmp(&b.0));
        g.items = next;
        g.indices.clear();
        let entries: Vec<(String, Arc<T>)> = g
            .items
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        for (key, obj) in entries {
            g.update_indices(None, Some(&*obj), &key);
        }
        (changes, gone)
    }

    /// `Index`: value-returning form of [`Self::index_arc`].
    pub fn index(&self, index_name: &str, obj: &T) -> Result<Vec<T>, String> {
        Ok(self
            .index_arc(index_name, obj)?
            .into_iter()
            .map(Arc::unwrap_or_clone)
            .collect())
    }

    /// `ByIndex`: the objects whose values in `index_name` include `value`.
    pub fn by_index(&self, index_name: &str, value: &str) -> Result<Vec<T>, String> {
        Ok(self
            .by_index_arc(index_name, value)?
            .into_iter()
            .map(Arc::unwrap_or_clone)
            .collect())
    }

    /// `ListAllByNamespace` over [`NAMESPACE_INDEX`] (listers.go).
    pub fn list_by_namespace(&self, namespace: &str) -> Result<Vec<T>, String> {
        self.by_index(NAMESPACE_INDEX, namespace)
    }
}

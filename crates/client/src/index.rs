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
pub type IndexFunc<T> = Arc<dyn Fn(&T) -> Vec<String> + Send + Sync>;

/// `cache.NamespaceIndex`.
pub const NAMESPACE_INDEX: &str = "namespace";

/// `MetaNamespaceIndexFunc` for a namespace accessor (cluster-scoped objects
/// index under `""`, as `meta.GetNamespace()` does).
pub fn meta_namespace_index_func<T>(
    namespace_of: impl Fn(&T) -> Option<String> + Send + Sync + 'static,
) -> IndexFunc<T> {
    Arc::new(move |obj| vec![namespace_of(obj).unwrap_or_default()])
}

struct Inner<T> {
    items: HashMap<String, Arc<T>>,
    indexers: HashMap<String, IndexFunc<T>>,
    indices: HashMap<String, HashMap<String, BTreeSet<String>>>,
}

impl<T> Inner<T> {
    /// `updateSingleIndex`: move `key` from the old object's values to the new
    /// one's. `None` old = create; `None` new = delete.
    fn update_single_index(&mut self, name: &str, old: Option<&T>, new: Option<&T>, key: &str) {
        let Some(func) = self.indexers.get(name).cloned() else {
            return;
        };
        let old_values = old.map(|o| func(o)).unwrap_or_default();
        let new_values = new.map(|n| func(n)).unwrap_or_default();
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

/// `threadSafeMap` with indexers.
pub struct IndexedStore<T> {
    inner: RwLock<Inner<T>>,
}

impl<T: Clone> IndexedStore<T> {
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

    /// `Add`/`Update`: insert or replace `key`, keeping every index in step.
    /// Returns the object previously held under `key`.
    pub fn insert(&self, key: &str, obj: T) -> Option<T> {
        self.insert_arc(key, Arc::new(obj))
            .map(Arc::unwrap_or_clone)
    }

    /// As [`Self::insert`], sharing the object: the store keeps `Arc<T>`
    /// (client-go stores pointers), so readers via [`Self::get_arc`] never
    /// clone the object.
    pub fn insert_arc(&self, key: &str, obj: Arc<T>) -> Option<Arc<T>> {
        let mut g = self.inner.write().unwrap();
        let old = g.items.insert(key.to_string(), obj.clone());
        g.update_indices(old.as_deref(), Some(&*obj), key);
        old
    }

    /// `List`: a snapshot of all items.
    pub fn items(&self) -> Vec<T> {
        self.inner
            .read()
            .unwrap()
            .items
            .values()
            .map(|a| (**a).clone())
            .collect()
    }

    /// `List` without cloning the objects.
    pub fn items_arc(&self) -> Vec<Arc<T>> {
        self.inner.read().unwrap().items.values().cloned().collect()
    }

    /// `Delete`.
    pub fn remove(&self, key: &str) -> Option<T> {
        let mut g = self.inner.write().unwrap();
        let old = g.items.remove(key)?;
        g.update_indices(Some(&*old), None, key);
        Some(Arc::unwrap_or_clone(old))
    }

    pub fn get(&self, key: &str) -> Option<T> {
        self.get_arc(key).map(Arc::unwrap_or_clone)
    }

    /// `GetByKey` without cloning the object.
    pub fn get_arc(&self, key: &str) -> Option<Arc<T>> {
        self.inner.read().unwrap().items.get(key).cloned()
    }

    pub fn len(&self) -> usize {
        self.inner.read().unwrap().items.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// `Replace`: swap the whole contents and rebuild every index.
    pub fn replace(&self, items: HashMap<String, T>) {
        let mut g = self.inner.write().unwrap();
        g.items = items.into_iter().map(|(k, v)| (k, Arc::new(v))).collect();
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

    /// `AddIndexers`: a name clash is an error (`indexer conflict`); existing
    /// items are indexed under the new indexers.
    pub fn add_indexers(&self, new: HashMap<String, IndexFunc<T>>) -> Result<(), String> {
        let mut g = self.inner.write().unwrap();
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

    /// `ByIndex`: the objects whose values in `index_name` include `value`.
    pub fn by_index(&self, index_name: &str, value: &str) -> Result<Vec<T>, String> {
        Ok(self
            .by_index_arc(index_name, value)?
            .into_iter()
            .map(Arc::unwrap_or_clone)
            .collect())
    }

    /// `ByIndex` without cloning the objects.
    pub fn by_index_arc(&self, index_name: &str, value: &str) -> Result<Vec<Arc<T>>, String> {
        let g = self.inner.read().unwrap();
        Ok(Self::keys_by_index(&g, index_name, value)?
            .iter()
            .filter_map(|k| g.items.get(k).cloned())
            .collect())
    }

    /// `IndexKeys` (sorted, as `sets.List`).
    pub fn index_keys(&self, index_name: &str, value: &str) -> Result<Vec<String>, String> {
        let g = self.inner.read().unwrap();
        Self::keys_by_index(&g, index_name, value)
    }

    /// `ListIndexFuncValues`.
    pub fn list_index_func_values(&self, index_name: &str) -> Vec<String> {
        let g = self.inner.read().unwrap();
        g.indices
            .get(index_name)
            .map(|i| i.keys().cloned().collect())
            .unwrap_or_default()
    }

    /// `ListAllByNamespace` over [`NAMESPACE_INDEX`] (listers.go).
    pub fn list_by_namespace(&self, namespace: &str) -> Result<Vec<T>, String> {
        self.by_index(NAMESPACE_INDEX, namespace)
    }
}

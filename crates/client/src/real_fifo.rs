//! `RealFIFO`: the in-order queue client-go 1.35 puts between a reflector and
//! an informer's processing loop by default.
//!
//! Port of `staging/src/k8s.io/client-go/tools/cache/the_real_fifo.go`
//! (release-1.35): `RealFIFO` (`Add`, `Update`, `Delete`, `Replace`,
//! `Resync`, `Pop`, `PopBatch`, `HasSynced`, `Close`, `keyOf`), with its tests
//! ported in `tests/it/real_fifo_test.rs`.
//!
//! Unlike [`crate::delta_fifo::DeltaFifo`] (the `InOrderInformers`-off path)
//! it is a plain ordered list of deltas: nothing is coalesced per key and
//! there is no `dedupDeltas`, so a re-list's `Deleted(DeletedFinalStateUnknown)`
//! and a following real watch `Deleted` stay two deltas. `Pop` hands out one
//! delta; `PopBatch` up to `batchSize` (1000) deltas with distinct keys, which
//! the consumer applies in one transaction (`processDeltasInBatch`,
//! controller.go:615-700), the `InOrderInformersBatchProcess` path.
//!
//! Rust expression differences (mechanism unchanged): `pop`/`pop_batch` are
//! `async` over `tokio::sync::Notify` and run the callback with the queue lock
//! held, as in Go; the key function is required (a generic `T` has no
//! `MetaNamespaceKeyFunc` default); `T: Clone` is needed where Go shares one
//! object between a delta and a tombstone.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};

use anyhow::{anyhow, Result};
use tokio::sync::Notify;

use crate::delta_fifo::{
    DeletedFinalStateUnknown, Delta, DeltaObject, DeltaType, FifoClosed, KeyFn, KeyListerGetter,
    Popped, TransformFn,
};

/// `defaultBatchSize` (the_real_fifo.go:40).
pub const DEFAULT_BATCH_SIZE: usize = 1000;

/// `RealFIFOOptions`.
pub struct RealFifoOptions<T> {
    /// `KeyFunction` (required here, see the module docs).
    pub key_function: KeyFn<T>,
    /// `KnownObjects`: required (`NewRealFIFOWithOptions` panics without it).
    pub known_objects: Arc<dyn KeyListerGetter<T>>,
    /// `Transformer`.
    pub transformer: Option<TransformFn<T>>,
}

impl<T> RealFifoOptions<T> {
    pub fn new(key_function: KeyFn<T>, known_objects: Arc<dyn KeyListerGetter<T>>) -> Self {
        Self {
            key_function,
            known_objects,
            transformer: None,
        }
    }
}

struct Inner<T> {
    /// `items`: the deltas in arrival order.
    items: VecDeque<Delta<T>>,
    /// `populated`
    populated: bool,
    /// `initialPopulationCount`
    initial_population_count: usize,
    /// `closed`
    closed: bool,
}

/// `RealFIFO`.
pub struct RealFifo<T> {
    inner: Mutex<Inner<T>>,
    notify: Notify,
    key_func: KeyFn<T>,
    known_objects: Arc<dyn KeyListerGetter<T>>,
    transformer: Option<TransformFn<T>>,
    batch_size: usize,
}

impl<T: Clone> RealFifo<T> {
    /// `NewRealFIFOWithOptions`.
    pub fn new(opts: RealFifoOptions<T>) -> Self {
        Self {
            inner: Mutex::new(Inner {
                items: VecDeque::with_capacity(10),
                populated: false,
                initial_population_count: 0,
                closed: false,
            }),
            notify: Notify::new(),
            key_func: opts.key_function,
            known_objects: opts.known_objects,
            transformer: opts.transformer,
            batch_size: DEFAULT_BATCH_SIZE,
        }
    }

    /// Set `batchSize` (Go tests assign the field).
    pub fn set_batch_size(&mut self, n: usize) {
        self.batch_size = n;
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner<T>> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Set the transformer after construction (the options carry it upstream).
    pub fn set_transformer(&mut self, f: TransformFn<T>) {
        self.transformer = Some(f);
    }

    /// `Transformer`.
    pub fn transformer(&self) -> Option<&TransformFn<T>> {
        self.transformer.as_ref()
    }

    /// `Close`: wake every blocked pop; they return [`FifoClosed`] once the
    /// queue is empty.
    pub fn close(&self) {
        self.lock().closed = true;
        self.notify.notify_waiters();
    }

    /// `IsClosed`.
    pub fn is_closed(&self) -> bool {
        self.lock().closed
    }

    /// `keyOf` for an object or a tombstone.
    pub fn key_of(&self, obj: &DeltaObject<T>) -> Result<String> {
        match obj {
            DeltaObject::DeletedFinalStateUnknown(d) => Ok(d.key.clone()),
            DeltaObject::Object(o) => (self.key_func)(o),
        }
    }

    /// `keyOf` for `Deltas`: the key of the newest delta
    /// (`ErrZeroLengthDeltasObject` when empty).
    pub fn key_of_deltas(&self, deltas: &[Delta<T>]) -> Result<String> {
        match deltas.last() {
            None => Err(anyhow!("0 length Deltas object; can't get key")),
            Some(d) => self.key_of(&d.object),
        }
    }

    /// `HasSynced`: populated and every item of the initial population was
    /// popped.
    pub fn has_synced(&self) -> bool {
        Self::has_synced_locked(&self.lock())
    }

    fn has_synced_locked(inner: &Inner<T>) -> bool {
        inner.populated && inner.initial_population_count == 0
    }

    /// `addToItems_locked` (the_real_fifo.go:140-170): key check, transform
    /// (not for a tombstone or when `skip_transform`), append, wake waiters.
    fn add_to_items_locked(
        &self,
        inner: &mut Inner<T>,
        delta_type: DeltaType,
        skip_transform: bool,
        obj: DeltaObject<T>,
    ) -> Result<()> {
        self.key_of(&obj)
            .map_err(|e| anyhow!("couldn't create key for object: {e}"))?;
        let obj = match (&self.transformer, obj) {
            (Some(f), DeltaObject::Object(o)) if !skip_transform => DeltaObject::Object(f(o)?),
            (_, obj) => obj,
        };
        inner.items.push_back(Delta::new(delta_type, obj));
        self.notify.notify_waiters();
        Ok(())
    }

    /// `Add`.
    pub fn add(&self, obj: T) -> Result<()> {
        let mut inner = self.lock();
        inner.populated = true;
        self.add_to_items_locked(
            &mut inner,
            DeltaType::Added,
            false,
            DeltaObject::Object(obj),
        )
    }

    /// `Update`.
    pub fn update(&self, obj: T) -> Result<()> {
        let mut inner = self.lock();
        inner.populated = true;
        self.add_to_items_locked(
            &mut inner,
            DeltaType::Updated,
            false,
            DeltaObject::Object(obj),
        )
    }

    /// `Delete`: unlike `DeltaFIFO.Delete` it always queues.
    pub fn delete(&self, obj: DeltaObject<T>) -> Result<()> {
        let mut inner = self.lock();
        inner.populated = true;
        self.add_to_items_locked(&mut inner, DeltaType::Deleted, false, obj)
    }

    /// One non-blocking step of `Pop` (the_real_fifo.go:187-231): the first
    /// delta, as a one-element `Deltas`, passed to `process` with
    /// `isInInitialList` while the queue lock is held. The closure comes back
    /// when nothing is queued, with whether the queue is closed.
    #[allow(clippy::type_complexity)]
    fn pop_once<F>(&self, process: F) -> std::result::Result<Popped<T>, (F, bool)>
    where
        F: FnOnce(&[Delta<T>], bool) -> Result<()>,
    {
        let mut inner = self.lock();
        let Some(item) = inner.items.pop_front() else {
            let closed = inner.closed;
            return Err((process, closed));
        };
        let is_in_initial_list = !Self::has_synced_locked(&inner);
        if inner.initial_population_count > 0 {
            inner.initial_population_count -= 1;
        }
        let deltas = vec![item];
        let result = process(&deltas, is_in_initial_list);
        Ok(Popped { deltas, result })
    }

    /// `Pop`: block until a delta is queued. A process error is returned in
    /// [`Popped::result`]; the item is not re-queued.
    pub async fn pop(
        &self,
        process: impl FnOnce(&[Delta<T>], bool) -> Result<()>,
    ) -> Result<Popped<T>, FifoClosed> {
        let mut process = process;
        loop {
            // Register for wake-ups before looking at the queue.
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            match self.pop_once(process) {
                Ok(p) => return Ok(p),
                Err((_, true)) => return Err(FifoClosed),
                Err((p, false)) => process = p,
            }
            notified.await;
        }
    }

    /// `Pop` without blocking: `None` when nothing is queued.
    pub fn try_pop(
        &self,
        process: impl FnOnce(&[Delta<T>], bool) -> Result<()>,
    ) -> Option<Popped<T>> {
        self.pop_once(process).ok()
    }

    /// One non-blocking step of `PopBatch` (the_real_fifo.go:233-310): up to
    /// `batchSize` deltas from the front, none beyond the initial population
    /// while it is being delivered, ending before the first delta whose key is
    /// already in the batch (an item whose key cannot be computed is taken and
    /// ends the batch).
    #[allow(clippy::type_complexity)]
    fn pop_batch_once<F>(&self, process: F) -> std::result::Result<Popped<T>, (F, bool)>
    where
        F: FnOnce(&[Delta<T>], bool) -> Result<()>,
    {
        let mut inner = self.lock();
        if inner.items.is_empty() {
            let closed = inner.closed;
            return Err((process, closed));
        }
        let is_in_initial_list = !Self::has_synced_locked(&inner);
        let mut unique: HashSet<String> = HashSet::new();
        let limit = self.batch_size.min(inner.items.len());
        let mut n = 0;
        for i in 0..limit {
            if inner.initial_population_count > 0 && i >= inner.initial_population_count {
                break;
            }
            match self.key_of(&inner.items[i].object) {
                Err(_) => {
                    n += 1;
                    break;
                }
                Ok(id) => {
                    if !unique.insert(id) {
                        break;
                    }
                    n += 1;
                }
            }
        }
        let deltas: Vec<Delta<T>> = inner.items.drain(..n).collect();
        if inner.initial_population_count > 0 {
            inner.initial_population_count = inner.initial_population_count.saturating_sub(n);
        }
        let result = process(&deltas, is_in_initial_list);
        Ok(Popped { deltas, result })
    }

    /// `PopBatch`: block until a delta is queued, then pop a batch.
    pub async fn pop_batch(
        &self,
        process: impl FnOnce(&[Delta<T>], bool) -> Result<()>,
    ) -> Result<Popped<T>, FifoClosed> {
        let mut process = process;
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            match self.pop_batch_once(process) {
                Ok(p) => return Ok(p),
                Err((_, true)) => return Err(FifoClosed),
                Err((p, false)) => process = p,
            }
            notified.await;
        }
    }

    /// `PopBatch` without blocking: `None` when nothing is queued.
    pub fn try_pop_batch(
        &self,
        process: impl FnOnce(&[Delta<T>], bool) -> Result<()>,
    ) -> Option<Popped<T>> {
        self.pop_batch_once(process).ok()
    }

    /// `Replace` (the_real_fifo.go:312-420): queue a `Deleted` tombstone for
    /// every queued key the list lacks (unless its last queued delta already
    /// deletes it), one for every known key that is neither in the list nor
    /// queued, then `Replaced` for every listed object.
    pub fn replace(&self, new_items: Vec<T>) -> Result<()> {
        let mut inner = self.lock();
        let mut new_keys: HashSet<String> = HashSet::with_capacity(new_items.len());
        for obj in &new_items {
            let key =
                (self.key_func)(obj).map_err(|e| anyhow!("couldn't create key for object: {e}"))?;
            new_keys.insert(key);
        }

        // The queue as it is now: the keys in order of first appearance and
        // the index of the last delta of each.
        let mut queued_keys: Vec<String> = Vec::new();
        let mut last_for_key: HashMap<String, usize> = HashMap::new();
        for (i, item) in inner.items.iter().enumerate() {
            let key = self
                .key_of(&item.object)
                .map_err(|e| anyhow!("couldn't create key for object: {e}"))?;
            if !last_for_key.contains_key(&key) {
                queued_keys.push(key.clone());
            }
            last_for_key.insert(key, i);
        }

        // Queued keys the list lacks: the object may be gone, but the delete
        // may not have been seen (the watch was down). The tombstone carries
        // the last queued object and is not transformed again.
        for queued_key in &queued_keys {
            if new_keys.contains(queued_key) {
                continue;
            }
            let last = &inner.items[last_for_key[queued_key]];
            if last.delta_type == DeltaType::Deleted {
                continue;
            }
            let deleted_obj = match &last.object {
                DeltaObject::Object(o) => Some(o.clone()),
                DeltaObject::DeletedFinalStateUnknown(d) => d.obj.clone(),
            };
            self.add_to_items_locked(
                &mut inner,
                DeltaType::Deleted,
                true,
                DeltaObject::DeletedFinalStateUnknown(DeletedFinalStateUnknown {
                    key: queued_key.clone(),
                    obj: deleted_obj,
                }),
            )
            .map_err(|e| anyhow!("couldn't enqueue object: {e}"))?;
        }

        // Known keys that are neither in the list nor already handled above.
        // (Go ranges the store's key list in map order; sorted here.)
        let mut known_keys = self.known_objects.list_keys();
        known_keys.sort();
        for known_key in known_keys {
            if new_keys.contains(&known_key) || last_for_key.contains_key(&known_key) {
                continue;
            }
            // A lookup error or a missing key places the marker without the
            // object.
            let deleted_obj = self.known_objects.get_by_key(&known_key).unwrap_or(None);
            self.add_to_items_locked(
                &mut inner,
                DeltaType::Deleted,
                false,
                DeltaObject::DeletedFinalStateUnknown(DeletedFinalStateUnknown {
                    key: known_key,
                    obj: deleted_obj,
                }),
            )
            .map_err(|e| anyhow!("couldn't enqueue object: {e}"))?;
        }

        for obj in new_items {
            self.add_to_items_locked(
                &mut inner,
                DeltaType::Replaced,
                false,
                DeltaObject::Object(obj),
            )
            .map_err(|e| anyhow!("couldn't enqueue object: {e}"))?;
        }

        if !inner.populated {
            inner.populated = true;
            inner.initial_population_count = inner.items.len();
        }
        Ok(())
    }

    /// `Resync` (the_real_fifo.go:422-460): a `Sync` for every known object
    /// with nothing queued.
    pub fn resync(&self) -> Result<()> {
        let mut inner = self.lock();
        let mut keys_in_queue: HashSet<String> = HashSet::new();
        for item in &inner.items {
            keys_in_queue.insert(
                self.key_of(&item.object)
                    .map_err(|e| anyhow!("couldn't create key for object: {e}"))?,
            );
        }
        let mut known_keys = self.known_objects.list_keys();
        known_keys.sort();
        for known_key in known_keys {
            if keys_in_queue.contains(&known_key) {
                continue;
            }
            let known_obj = match self.known_objects.get_by_key(&known_key) {
                Ok(Some(o)) => o,
                // Error or missing: reported and skipped upstream.
                _ => continue,
            };
            self.add_to_items_locked(
                &mut inner,
                DeltaType::Sync,
                true,
                DeltaObject::Object(known_obj),
            )
            .map_err(|e| anyhow!("couldn't queue object: {e}"))?;
        }
        Ok(())
    }

    /// The queued deltas in order (the test helper `getItems`).
    pub fn items(&self) -> Vec<Delta<T>> {
        self.lock().items.iter().cloned().collect()
    }

    /// The number of queued deltas.
    pub fn len(&self) -> usize {
        self.lock().items.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Append a delta without the key check or the transform (the Go test
    /// `TestRealFIFO_PopBrokenItemsInBatch` assigns `f.items`).
    #[doc(hidden)]
    pub fn push_unchecked(&self, delta: Delta<T>) {
        self.lock().items.push_back(delta);
        self.notify.notify_waiters();
    }
}

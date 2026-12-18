//! `DeltaFIFO`: the queue between a reflector and an informer's processing
//! loop.
//!
//! Port of `staging/src/k8s.io/client-go/tools/cache/delta_fifo.go`
//! (release-1.35): `DeltaFIFO` (`Add`, `Update`, `Delete`, `Replace`,
//! `Resync`, `Pop`, `HasSynced`, `Close`, `KeyOf`), `Delta`/`Deltas`,
//! `DeletedFinalStateUnknown`, `dedupDeltas`/`isDup`/`isDeletionDup` and
//! `queueActionLocked`/`queueActionInternalLocked` (key, transform, append,
//! dedup, enqueue-once). Its tests are ported in `tests/it/delta_fifo_test.rs`.
//!
//! The queue holds, per key, the ordered list of changes not yet processed.
//! The reflector writes into it (`Replace` after a list, `Add`/`Update`/
//! `Delete` per watch event) and a consumer task `pop`s a key's whole
//! `Deltas` (`controller.go` `processLoop` -> `processDeltas`). A re-list that
//! finds an object gone queues `Deleted(DeletedFinalStateUnknown)`; when the
//! watch then reports the real `Deleted` for a key still queued, the two
//! coalesce (`dedupDeltas`), which is what `conformance/oracle/watch` rand-8 /
//! rand-26 observe.
//!
//! Differences that are Rust expression, not mechanism:
//! - `pop` is `async` (`sync.Cond` -> `tokio::sync::Notify`); the process
//!   callback runs with the queue lock held, as in Go.
//! - Go's `Replace` ranges over the `items` map and over `ListKeys()` (random
//!   order); here queued keys are visited in queue order and known keys sorted.
//! - The key function is required (Go defaults to `MetaNamespaceKeyFunc`,
//!   which needs object metadata a generic `T` does not have).
//! - `Deltas` are not shared through pointers: `T: Clone` is needed where Go
//!   reuses one object in two places (the tombstone of `Replace`).

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use anyhow::{anyhow, Result};
use tokio::sync::Notify;

/// `DeltaType`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeltaType {
    Added,
    Updated,
    Deleted,
    /// Emitted by `Replace` when `EmitDeltaTypeReplaced` is set.
    Replaced,
    /// A periodic resync, or `Replace` without `EmitDeltaTypeReplaced`.
    Sync,
}

/// `DeletedFinalStateUnknown` (delta_fifo.go:677-694): placed into the queue
/// when an object was deleted but the watch deletion was missed while
/// disconnected; `obj` is only the last state the store knew (`nil` in Go when
/// there was none).
#[derive(Debug, Clone, PartialEq)]
pub struct DeletedFinalStateUnknown<T> {
    pub key: String,
    pub obj: Option<T>,
}

/// A delta's `Object interface{}`: the object, or the tombstone.
#[derive(Debug, Clone, PartialEq)]
pub enum DeltaObject<T> {
    Object(T),
    DeletedFinalStateUnknown(DeletedFinalStateUnknown<T>),
}

/// `Delta`.
#[derive(Debug, Clone, PartialEq)]
pub struct Delta<T> {
    pub delta_type: DeltaType,
    pub object: DeltaObject<T>,
}

impl<T> Delta<T> {
    pub fn new(delta_type: DeltaType, object: DeltaObject<T>) -> Self {
        Self { delta_type, object }
    }
}

/// `Deltas`: the changes of one key, oldest first.
pub type Deltas<T> = Vec<Delta<T>>;

/// `KeyFunc`.
pub type KeyFn<T> = Arc<dyn Fn(&T) -> Result<String> + Send + Sync>;
/// `TransformFunc`.
pub type TransformFn<T> = Arc<dyn Fn(T) -> Result<T> + Send + Sync>;

/// `KeyListerGetter` (delta_fifo.go:642-658): the store of what the consumer
/// has already seen, consulted to detect deletions the queue never heard of.
pub trait KeyListerGetter<T>: Send + Sync {
    /// `ListKeys`.
    fn list_keys(&self) -> Vec<String>;
    /// `GetByKey`: `Ok(None)` is `exists == false`.
    fn get_by_key(&self, key: &str) -> Result<Option<T>>;
}

/// `DeltaFIFOOptions`.
pub struct DeltaFifoOptions<T> {
    /// `KeyFunction` (required here, see the module docs).
    pub key_function: KeyFn<T>,
    /// `KnownObjects`.
    pub known_objects: Option<Arc<dyn KeyListerGetter<T>>>,
    /// `EmitDeltaTypeReplaced`.
    pub emit_delta_type_replaced: bool,
    /// `Transformer`.
    pub transformer: Option<TransformFn<T>>,
}

impl<T> DeltaFifoOptions<T> {
    pub fn new(key_function: KeyFn<T>) -> Self {
        Self {
            key_function,
            known_objects: None,
            emit_delta_type_replaced: false,
            transformer: None,
        }
    }
}

/// `ErrFIFOClosed` (fifo.go): the queue was closed and is empty.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FifoClosed;

impl std::fmt::Display for FifoClosed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DeltaFIFO: manipulating with closed queue")
    }
}

impl std::error::Error for FifoClosed {}

/// What `Pop` returns: Go's `(item, err)` where `err` is the process
/// callback's.
#[derive(Debug)]
pub struct Popped<T> {
    /// The `Deltas` that were queued for the key.
    pub deltas: Deltas<T>,
    /// The error of the process callback, if any (the item is not re-queued).
    pub result: Result<()>,
}

struct Inner<T> {
    /// `items`
    items: HashMap<String, Deltas<T>>,
    /// `queue`: the keys in the order they will be popped; every key is in
    /// `items` and appears once.
    queue: VecDeque<String>,
    /// `populated`
    populated: bool,
    /// `initialPopulationCount`
    initial_population_count: usize,
    /// `closed`
    closed: bool,
}

/// `DeltaFIFO`.
pub struct DeltaFifo<T> {
    inner: Mutex<Inner<T>>,
    /// `cond`
    notify: Notify,
    key_func: KeyFn<T>,
    known_objects: Option<Arc<dyn KeyListerGetter<T>>>,
    emit_delta_type_replaced: bool,
    transformer: Option<TransformFn<T>>,
}

/// `isDeletionDup(a, b)` (delta_fifo.go:406-418), `a` the newer delta: when
/// both are deletions, keep the one with the most information. Returns whether
/// the newer one is kept, `None` when they are not duplicates.
fn is_deletion_dup<T>(a: &Delta<T>, b: &Delta<T>) -> Option<bool> {
    if b.delta_type != DeltaType::Deleted || a.delta_type != DeltaType::Deleted {
        return None;
    }
    // Do more sophisticated checks, or is this sufficient?
    if matches!(b.object, DeltaObject::DeletedFinalStateUnknown(_)) {
        return Some(true);
    }
    Some(false)
}

/// `dedupDeltas` (delta_fifo.go:380-395): combine the most recent two deltas
/// if they are the same.
pub fn dedup_deltas<T>(mut deltas: Deltas<T>) -> Deltas<T> {
    let n = deltas.len();
    if n < 2 {
        return deltas;
    }
    if let Some(keep_newer) = is_deletion_dup(&deltas[n - 1], &deltas[n - 2]) {
        let newer = deltas.pop().expect("n >= 2");
        if keep_newer {
            deltas[n - 2] = newer;
        }
    }
    deltas
}

impl<T: Clone> DeltaFifo<T> {
    /// `NewDeltaFIFOWithOptions`.
    pub fn new(opts: DeltaFifoOptions<T>) -> Self {
        Self {
            inner: Mutex::new(Inner {
                items: HashMap::new(),
                queue: VecDeque::new(),
                populated: false,
                initial_population_count: 0,
                closed: false,
            }),
            notify: Notify::new(),
            key_func: opts.key_function,
            known_objects: opts.known_objects,
            emit_delta_type_replaced: opts.emit_delta_type_replaced,
            transformer: opts.transformer,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner<T>> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// `Transformer`.
    pub fn transformer(&self) -> Option<&TransformFn<T>> {
        self.transformer.as_ref()
    }

    /// `Close`: wake every blocked `pop`; they return [`FifoClosed`] once the
    /// queue is empty.
    pub fn close(&self) {
        self.lock().closed = true;
        self.notify.notify_waiters();
    }

    /// `IsClosed`.
    pub fn is_closed(&self) -> bool {
        self.lock().closed
    }

    /// `KeyOf` for an object or a tombstone.
    pub fn key_of(&self, obj: &DeltaObject<T>) -> Result<String> {
        match obj {
            DeltaObject::DeletedFinalStateUnknown(d) => Ok(d.key.clone()),
            DeltaObject::Object(o) => {
                (self.key_func)(o).map_err(|e| anyhow!("couldn't create key for object: {e}"))
            }
        }
    }

    /// `KeyOf` for `Deltas`: the key of the newest delta
    /// (`ErrZeroLengthDeltasObject` when empty).
    pub fn key_of_deltas(&self, deltas: &[Delta<T>]) -> Result<String> {
        match deltas.last() {
            None => Err(anyhow!("0 length Deltas object; can't get key")),
            Some(d) => self.key_of(&d.object),
        }
    }

    /// `HasSynced`: the first `Replace`/`Add`/`Update`/`Delete` has happened and
    /// every item it queued has been popped (delta_fifo.go:314-324).
    pub fn has_synced(&self) -> bool {
        Self::has_synced_locked(&self.lock())
    }

    fn has_synced_locked(inner: &Inner<T>) -> bool {
        inner.populated && inner.initial_population_count == 0
    }

    /// `Add`.
    pub fn add(&self, obj: T) -> Result<()> {
        let mut inner = self.lock();
        inner.populated = true;
        self.queue_action_locked(&mut inner, DeltaType::Added, DeltaObject::Object(obj))
    }

    /// `Update`.
    pub fn update(&self, obj: T) -> Result<()> {
        let mut inner = self.lock();
        inner.populated = true;
        self.queue_action_locked(&mut inner, DeltaType::Updated, DeltaObject::Object(obj))
    }

    /// `Delete` (delta_fifo.go:346-377): an object neither queued nor in
    /// `KnownObjects` has nothing to delete.
    pub fn delete(&self, obj: DeltaObject<T>) -> Result<()> {
        let id = self.key_of(&obj)?;
        let mut inner = self.lock();
        inner.populated = true;
        match &self.known_objects {
            None => {
                if !inner.items.contains_key(&id) {
                    return Ok(());
                }
            }
            Some(known) => {
                let exists = known.get_by_key(&id);
                let items_exist = inner.items.contains_key(&id);
                // `err == nil && !exists && !itemsExist`
                if matches!(exists, Ok(None)) && !items_exist {
                    return Ok(());
                }
            }
        }
        self.queue_action_locked(&mut inner, DeltaType::Deleted, obj)
    }

    /// `queueActionLocked`.
    fn queue_action_locked(
        &self,
        inner: &mut Inner<T>,
        action_type: DeltaType,
        obj: DeltaObject<T>,
    ) -> Result<()> {
        self.queue_action_internal_locked(inner, action_type, action_type, obj)
    }

    /// `queueActionInternalLocked` (delta_fifo.go:428-479). `action_type` is
    /// what is emitted; `internal_action_type` only decides whether the
    /// transformer runs (not for `Sync`).
    fn queue_action_internal_locked(
        &self,
        inner: &mut Inner<T>,
        action_type: DeltaType,
        internal_action_type: DeltaType,
        obj: DeltaObject<T>,
    ) -> Result<()> {
        let id = self.key_of(&obj)?;

        // Every object comes through this code path once, so this is the
        // place to call the transform func; a tombstone or a Sync has already
        // gone through it.
        let obj = match (&self.transformer, obj) {
            (Some(f), DeltaObject::Object(o)) if internal_action_type != DeltaType::Sync => {
                DeltaObject::Object(f(o)?)
            }
            (_, obj) => obj,
        };

        let existed = inner.items.contains_key(&id);
        let mut deltas = inner.items.remove(&id).unwrap_or_default();
        deltas.push(Delta::new(action_type, obj));
        let deltas = dedup_deltas(deltas);
        // dedupDeltas never returns an empty list for a non-empty input.
        if !existed {
            inner.queue.push_back(id.clone());
        }
        inner.items.insert(id, deltas);
        self.notify.notify_waiters();
        Ok(())
    }

    /// One non-blocking step of `Pop` (delta_fifo.go:499-553): remove the
    /// first queued key and call `process` with its `Deltas` and whether the
    /// initial list is still being delivered (`isInInitialList`), holding the
    /// queue lock as Go does. When nothing is queued the closure is handed
    /// back, with whether the queue is closed.
    #[allow(clippy::type_complexity)]
    fn pop_once<F>(&self, process: F) -> std::result::Result<Popped<T>, (F, bool)>
    where
        F: FnOnce(&[Delta<T>], bool) -> Result<()>,
    {
        let mut inner = self.lock();
        loop {
            let Some(id) = inner.queue.pop_front() else {
                let closed = inner.closed;
                return Err((process, closed));
            };
            let is_in_initial_list = !Self::has_synced_locked(&inner);
            if inner.initial_population_count > 0 {
                inner.initial_population_count -= 1;
            }
            // "Inconceivable! Item was in f.queue but not f.items".
            let Some(deltas) = inner.items.remove(&id) else {
                continue;
            };
            let result = process(&deltas, is_in_initial_list);
            return Ok(Popped { deltas, result });
        }
    }

    /// `Pop`: block until a key is queued, then [`Self::pop_once`]. A process
    /// error is returned in [`Popped::result`]; the item is not re-queued.
    pub async fn pop(
        &self,
        process: impl FnOnce(&[Delta<T>], bool) -> Result<()>,
    ) -> Result<Popped<T>, FifoClosed> {
        let mut process = process;
        loop {
            // Register for wake-ups before looking at the queue so a
            // notification between the check and the wait is not lost.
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

    /// `Pop` without blocking: `None` when nothing is queued. Used where no
    /// consumer task runs (a caller draining the queue itself).
    pub fn try_pop(
        &self,
        process: impl FnOnce(&[Delta<T>], bool) -> Result<()>,
    ) -> Option<Popped<T>> {
        self.pop_once(process).ok()
    }

    /// `Transformer` option, set before the queue is shared.
    pub fn set_transformer(&mut self, f: TransformFn<T>) {
        self.transformer = Some(f);
    }

    /// `Replace` (delta_fifo.go:555-637): atomically replace the contents with
    /// `list` (a re-list): `Sync`/`Replaced` for every item, then
    /// `Deleted(DeletedFinalStateUnknown)` for what the queue and
    /// `KnownObjects` hold that the list lacks.
    pub fn replace(&self, list: Vec<T>) -> Result<()> {
        let mut inner = self.lock();
        let mut keys: std::collections::HashSet<String> =
            std::collections::HashSet::with_capacity(list.len());

        // keep backwards compat for old clients
        let action = if self.emit_delta_type_replaced {
            DeltaType::Replaced
        } else {
            DeltaType::Sync
        };

        // Add Sync/Replaced action for each new item.
        for item in list {
            let key = (self.key_func)(&item)
                .map_err(|e| anyhow!("couldn't create key for object: {e}"))?;
            keys.insert(key);
            self.queue_action_internal_locked(
                &mut inner,
                action,
                DeltaType::Replaced,
                DeltaObject::Object(item),
            )
            .map_err(|e| anyhow!("couldn't enqueue object: {e}"))?;
        }

        // Do deletion detection against objects in the queue (visited in queue
        // order; Go ranges over the map).
        let mut queued_deletions = 0usize;
        let queued: Vec<String> = inner.queue.iter().cloned().collect();
        for k in queued {
            if keys.contains(&k) {
                continue;
            }
            // Delete pre-existing items not in the new list. This could
            // happen if watch deletion event was missed while disconnected
            // from apiserver.
            let deleted_obj = match inner.items.get(&k).and_then(|d| d.last()) {
                Some(n) => match &n.object {
                    // if the previous object is a DeletedFinalStateUnknown, we
                    // have to extract the actual Object
                    DeltaObject::DeletedFinalStateUnknown(d) => d.obj.clone(),
                    DeltaObject::Object(o) => Some(o.clone()),
                },
                None => None,
            };
            queued_deletions += 1;
            self.queue_action_locked(
                &mut inner,
                DeltaType::Deleted,
                DeltaObject::DeletedFinalStateUnknown(DeletedFinalStateUnknown {
                    key: k,
                    obj: deleted_obj,
                }),
            )?;
        }

        if let Some(known) = &self.known_objects {
            // Detect deletions for objects not present in the queue, but
            // present in KnownObjects.
            // (Go ranges over a map here; sorted for a deterministic order.)
            let mut known_keys = known.list_keys();
            known_keys.sort();
            for k in known_keys {
                if keys.contains(&k) {
                    continue;
                }
                if inner.items.get(&k).is_some_and(|d| !d.is_empty()) {
                    continue;
                }
                // A lookup error or a missing key places the marker without
                // the object.
                let deleted_obj = known.get_by_key(&k).unwrap_or(None);
                queued_deletions += 1;
                self.queue_action_locked(
                    &mut inner,
                    DeltaType::Deleted,
                    DeltaObject::DeletedFinalStateUnknown(DeletedFinalStateUnknown {
                        key: k,
                        obj: deleted_obj,
                    }),
                )?;
            }
        }

        if !inner.populated {
            inner.populated = true;
            inner.initial_population_count = keys.len() + queued_deletions;
        }
        Ok(())
    }

    /// `Resync` (delta_fifo.go:639-654): queue a `Sync` for every object of
    /// `KnownObjects` that has nothing queued; a no-op without `KnownObjects`.
    pub fn resync(&self) -> Result<()> {
        let mut inner = self.lock();
        let Some(known) = &self.known_objects else {
            return Ok(());
        };
        for k in known.list_keys() {
            self.sync_key_locked(&mut inner, known.as_ref(), &k)?;
        }
        Ok(())
    }

    /// `syncKeyLocked` (delta_fifo.go:656-683): an event already queued for the
    /// object wins over a resync (the resync carries the previous value).
    fn sync_key_locked(
        &self,
        inner: &mut Inner<T>,
        known: &dyn KeyListerGetter<T>,
        key: &str,
    ) -> Result<()> {
        let obj = match known.get_by_key(key) {
            Err(_) | Ok(None) => return Ok(()),
            Ok(Some(o)) => o,
        };
        let id =
            (self.key_func)(&obj).map_err(|e| anyhow!("couldn't create key for object: {e}"))?;
        if inner.items.get(&id).is_some_and(|d| !d.is_empty()) {
            return Ok(());
        }
        self.queue_action_locked(inner, DeltaType::Sync, DeltaObject::Object(obj))
            .map_err(|e| anyhow!("couldn't queue object: {e}"))
    }

    /// The keys in pop order (the test helper `listKeys`).
    pub fn queued_keys(&self) -> Vec<String> {
        self.lock().queue.iter().cloned().collect()
    }

    /// The number of keys with queued deltas (`len(f.items)`).
    pub fn len(&self) -> usize {
        self.lock().items.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// A copy of the deltas queued for `key` (the test helper `getByKey`).
    pub fn get_by_key(&self, key: &str) -> Option<Deltas<T>> {
        self.lock().items.get(key).cloned()
    }
}

/// `Deltas.Oldest`.
pub fn oldest<T>(d: &[Delta<T>]) -> Option<&Delta<T>> {
    d.first()
}

/// `Deltas.Newest`.
pub fn newest<T>(d: &[Delta<T>]) -> Option<&Delta<T>> {
    d.last()
}

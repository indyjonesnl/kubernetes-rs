//! List+watch reflector with resourceVersion resume and an in-memory store.
//!
//! Upstream: `k8s.io/client-go/tools/cache`: Reflector -> queue
//! ([`crate::informer_queue`]: RealFIFO by default, DeltaFIFO selectable) ->
//! `processDeltasInBatch` (controller.go:615) or `processDeltas` (:581-613) into a
//! keyed store (the DeltaFIFO's `KnownObjects`) plus a broadcast event channel
//! (the informer's handler callbacks). The reflector only writes the queue
//! (`Replace` after a list, `Add`/`Update`/`Delete` per watch event); a
//! consumer (`processLoop`, [`Reflector::process_loop`]) pops each key's
//! `Deltas` and updates the store and notifies subscribers from inside the
//! synchronous `Pop` callback, as upstream does.
//!
//! The reflector is generic over a [`ListWatch`] trait so unit tests inject a
//! scripted mock; the production impl ([`ApiListWatch`]) wraps
//! [`ApiClient`] + [`watch_stream`].

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::Duration;

use anyhow::{Context, Result};
use futures::stream::BoxStream;
use futures::StreamExt;
use serde::de::DeserializeOwned;
use tokio::sync::{broadcast, mpsc};

use crate::api_status::{is_expired_error, is_too_large_resource_version, is_too_many_requests};
use crate::delta_fifo::{Delta, DeltaObject, DeltaType, KeyListerGetter};
use crate::http::{ApiClient, GetError, KubernetesList};
use crate::index::{IndexFunc, IndexedStore, Transaction, TransactionStore};
use crate::informer_queue::{Queue, QueueKind};
use crate::pager::{ListOptions, ListPage, ListPager};
use crate::resync::ResyncRegistry;
use crate::watch::{watch_stream, WatchEvent};
use crate::watch_list::{
    handle_list_watch, is_initial_events_end, watch_list_query, WatchListItem,
};
use kubernetes_rs_common::feature_gates::gate_enabled;

/// One watch event paired with the resourceVersion observed on its object
/// (`None` for an event whose object carries no `metadata.resourceVersion`).
pub type WatchItem<T> = Result<(WatchEvent<T>, Option<String>)>;

/// List+watch source. `list` returns `(items, listResourceVersion)`.
///
/// `watch` opens a session from `rv` and returns a **stream** that yields
/// events as they arrive, each paired with the object's resourceVersion. A
/// Kubernetes watch is long-lived — it does not deliver a finite batch and
/// then return — so the reflector MUST consume events incrementally off this
/// stream. (The previous batch-returning shape blocked forever against a real
/// api-server: it accumulated events and only returned once the never-ending
/// stream closed, so the store was never updated past the initial list.)
/// The stream ends when the server closes the watch (timeout / disconnect);
/// the reflector's `run` loop then reconnects from the last held rv.
#[async_trait::async_trait]
pub trait ListWatch<T>: Send + Sync {
    async fn list(&self) -> Result<(Vec<T>, String)>;

    /// The reflector's `list` (reflector.go:587-): list at `resource_version`
    /// ("" = consistent read, "0" = any, else not older than) paging with
    /// `page_size` (`None` = the pager default, `Some(0)` = no paging).
    /// Returns the items, the list resourceVersion and whether the result was
    /// paginated. The default ignores the request and calls
    /// [`ListWatch::list`], for list-watchers that do not page.
    async fn list_from(
        &self,
        _resource_version: &str,
        _page_size: Option<i64>,
    ) -> Result<(Vec<T>, String, bool)> {
        let (items, rv) = self.list().await?;
        Ok((items, rv, false))
    }
    async fn watch<'a>(&'a self, rv: Option<String>) -> Result<BoxStream<'a, WatchItem<T>>>;

    /// A watch request with `sendInitialEvents=true` (reflector.go:760-767)
    /// from `rv`. `None` when the list-watcher does not support WatchList
    /// semantics (`watchlist.DoesClientNotSupportWatchListSemantics`), which
    /// is the default here: the reflector then lists.
    async fn watch_list<'a>(
        &'a self,
        _rv: Option<String>,
    ) -> Option<Result<BoxStream<'a, WatchListItem<T>>>> {
        None
    }
}

/// Store mutation emitted to subscribers (bookmarks are not emitted): the
/// informer handler callbacks `OnAdd` / `OnUpdate` / `OnDelete`.
#[derive(Clone, Debug)]
pub enum StoreEvent<T> {
    Added(T),
    /// `OnUpdate(oldObj, newObj)` (controller.go `ResourceEventHandlerFuncs`):
    /// `old` is the object the store held before this event, `None` when the
    /// store had no entry for the key.
    Modified {
        old: Option<T>,
        new: T,
    },
    Deleted(T),
    /// `OnDelete(cache.DeletedFinalStateUnknown{Key, Obj})`
    /// (delta_fifo.go:597): a re-list found the object gone, so the delete
    /// was missed. `obj` is the last state the reflector knew, if any.
    DeletedFinalStateUnknown {
        key: String,
        obj: Option<T>,
    },
}

/// `isWatchErrorRetriable` (reflector.go:1093): connection refused or 429.
pub fn is_watch_error_retriable(err: &anyhow::Error) -> bool {
    is_too_many_requests(err)
        || err.chain().any(|c| {
            c.downcast_ref::<std::io::Error>()
                .is_some_and(|e| e.kind() == std::io::ErrorKind::ConnectionRefused)
        })
}

/// A handler registration from [`Reflector::subscribe_tracked`].
///
/// The consumer must call [`processed`](Self::processed) once for every item
/// of [`items`](Self::items) and once for every event received from
/// [`initial`](Self::initial): those are the `isInInitialList` notifications
/// that `processorListener.add` counts with `syncTracker.Start()`
/// (shared_informer.go:1015-1018) and `run` releases with `Finished()` after
/// `OnAdd` (:1074-1077).
pub struct TrackedSubscription<T> {
    /// The store contents at registration time, to be handled as adds
    /// (`AddEventHandlerWithOptions` replay, shared_informer.go:700-712).
    pub items: Vec<T>,
    /// The initial list, delivered as adds, for a registration made before
    /// the reflector's first list completed. Empty (and closed once the
    /// reflector is gone) otherwise.
    pub initial: mpsc::UnboundedReceiver<StoreEvent<T>>,
    /// Store mutations from registration on.
    pub rx: broadcast::Receiver<StoreEvent<T>>,
    tracker: Arc<crate::synctrack::SingleFileTracker>,
}

/// A tracked registration waiting for the initial list.
struct InitialListSink<T> {
    tracker: Weak<crate::synctrack::SingleFileTracker>,
    tx: mpsc::UnboundedSender<StoreEvent<T>>,
}

impl<T> TrackedSubscription<T> {
    /// One initial-list notification has been handled
    /// (`SingleFileTracker.Finished`).
    pub fn processed(&self) {
        self.tracker.finished();
    }

    /// `ResourceEventHandlerRegistration.HasSynced`: the reflector has listed
    /// and every initial-list notification was marked
    /// [`processed`](Self::processed).
    pub fn has_synced(&self) -> bool {
        self.tracker.has_synced()
    }
}

/// Read view over the reflector's keyed store. `get` clones.
pub struct Store<T> {
    inner: Arc<IndexedStore<T>>,
}

impl<T> Store<T> {
    /// `GetByKey` without cloning the object (the store holds `Arc<T>`).
    pub fn get_arc(&self, key: &str) -> Option<Arc<T>> {
        self.inner.get_arc(key)
    }

    /// `List` without cloning the objects.
    pub fn items_arc(&self) -> Vec<Arc<T>> {
        self.inner.items_arc()
    }

    /// `ByIndex` without cloning the objects.
    pub fn by_index_arc(&self, index_name: &str, value: &str) -> Result<Vec<Arc<T>>, String> {
        self.inner.by_index_arc(index_name, value)
    }

    /// `Index` without cloning the objects.
    pub fn index_arc(&self, index_name: &str, obj: &T) -> Result<Vec<Arc<T>>, String> {
        self.inner.index_arc(index_name, obj)
    }

    pub fn len(&self) -> usize {
        self.inner.len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    /// `IndexKeys`.
    pub fn index_keys(&self, index_name: &str, value: &str) -> Result<Vec<String>, String> {
        self.inner.index_keys(index_name, value)
    }
}

impl<T: Clone> Store<T> {
    pub fn get(&self, key: &str) -> Option<T> {
        self.inner.get(key)
    }

    /// Snapshot of all items.
    pub fn items(&self) -> Vec<T> {
        self.inner.items()
    }

    /// `ByIndex`: the objects whose `index_name` indexer yields `value`.
    pub fn by_index(&self, index_name: &str, value: &str) -> Result<Vec<T>, String> {
        self.inner.by_index(index_name, value)
    }
}

/// How queued deltas reach `processDeltas`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum Processing {
    /// Upstream: [`Reflector::run`] runs a consumer ([`Reflector::process_loop`],
    /// controller.go `processLoop`) next to the reflector. A caller that only
    /// drives [`Reflector::sync_once`] has no consumer, so each queue write is
    /// processed right after it (a consumer that is never behind).
    #[default]
    Consumer,
    /// Always process right after each queue write. Oracle hook (the Go oracle
    /// gates `Pop` the same way): a deterministic never-behind consumer.
    Inline,
    /// Never process until [`Reflector::process_pending`] is called. Oracle
    /// hook: a deterministic consumer that lags behind the reflector.
    Manual,
}

/// The DeltaFIFO's `KnownObjects`: what the consumer has already stored.
struct StoreKnown<T>(Arc<IndexedStore<T>>);

impl<T: Clone + Send + Sync> KeyListerGetter<T> for StoreKnown<T> {
    fn list_keys(&self) -> Vec<String> {
        self.0.keys()
    }
    fn get_by_key(&self, key: &str) -> Result<Option<T>> {
        Ok(self.0.get(key))
    }
}

/// Clears `consumer_running` when `process_loop` ends or is dropped.
struct ConsumerGuard<'a>(&'a AtomicBool);

impl Drop for ConsumerGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

/// `meta.Accessor(obj).GetResourceVersion()`; none for an object without
/// metadata.
fn resource_version_of<T: serde::Serialize>(obj: &T) -> Option<String> {
    let value = serde_json::to_value(obj).ok()?;
    let metadata = value.get("metadata")?.as_object()?;
    let rv = metadata.get("resourceVersion").and_then(|v| v.as_str());
    Some(rv.unwrap_or_default().to_string())
}

/// The `sharedProcessor`'s handlers that may resync.
struct Resyncers<T> {
    registry: ResyncRegistry<usize>,
    /// The open registrations by registry id.
    sinks: Vec<(usize, mpsc::UnboundedSender<StoreEvent<T>>)>,
    next_id: usize,
    /// The listeners due at the last `shouldResync` (`isSyncing`).
    syncing: Vec<usize>,
}

impl<T> Resyncers<T> {
    fn new(resync_period: Duration) -> Self {
        Self {
            registry: ResyncRegistry::new(resync_period),
            sinks: Vec::new(),
            next_id: 0,
            syncing: Vec::new(),
        }
    }

    /// `RemoveEventHandler` (shared_informer.go) for the registrations whose
    /// receiver is gone.
    fn remove_closed(&mut self) {
        let registry = &mut self.registry;
        self.sinks.retain(|(id, sink)| {
            let open = !sink.is_closed();
            if !open {
                registry.remove_handler(id);
            }
            open
        });
    }
}

pub struct Reflector<T, K: Fn(&T) -> String> {
    lw: Arc<dyn ListWatch<T>>,
    key_fn: Arc<K>,
    store: Arc<IndexedStore<T>>,
    /// The DeltaFIFO the reflector writes and `processDeltas` drains
    /// (`EmitDeltaTypeReplaced`, `KnownObjects` = `store`, as an informer).
    fifo: Queue<T>,
    /// `InOrderInformersBatchProcess` (client-go/features/known_features.go:96,
    /// default true): with a `RealFIFO`, `processLoop` uses `PopBatch` +
    /// `processDeltasInBatch` (controller.go:221-246).
    batch_process: bool,
    processing: Processing,
    /// A `process_loop` is running.
    consumer_running: AtomicBool,
    /// The initial list has been fully processed (`fifo.has_synced()` seen by
    /// the consumer). Read under the store lock by `subscribe_tracked`, which
    /// must not take the queue lock there (the consumer holds the queue lock
    /// while it writes the store).
    initial_done: AtomicBool,
    tx: broadcast::Sender<StoreEvent<T>>,
    last_rv: RwLock<Option<String>>,
    /// `lastSyncResourceVersion`: the rv of the last list or watch event. Not
    /// cleared by a re-list, unlike `last_rv` (which gates whether to list).
    last_sync_rv: RwLock<String>,
    /// `isLastSyncResourceVersionUnavailable`.
    last_sync_rv_unavailable: AtomicBool,
    /// `paginatedResult`: the initial RV="0" list came back paginated.
    paginated_result: AtomicBool,
    /// `useWatchList`: the client-go `WatchListClient` gate (Beta, on by
    /// default in 1.35), read at construction.
    use_watch_list: bool,
    /// `r.backoffManager` (reflector.go:282): ONE jittered manager shared by
    /// `run` (`BackoffUntil`, :368-372), the watch-establish / 429 paths of
    /// `watch` (:544, :571) and `watchList` (:725).
    backoff: std::sync::Mutex<crate::backoff::ExponentialBackoffManager>,
    /// Emit the first list as `Added` events (an informer's `OnAdd`s). Off by
    /// default: existing consumers build their state from the store after
    /// `wait_for_cache_sync` and would count those objects twice.
    announce_initial_list: AtomicBool,
    /// Tracked registrations made before the first list completed; they get
    /// the initial list regardless of `announce_initial_list`.
    initial_sinks: Mutex<Vec<InitialListSink<T>>>,
    /// [`Reflector::subscribe_buffered`] registrations.
    buffered_sinks: Mutex<Vec<mpsc::UnboundedSender<StoreEvent<T>>>>,
    /// [`Reflector::subscribe_with_resync`] registrations.
    resyncers: Mutex<Resyncers<T>>,
    /// `blockDeltas` (shared_informer.go): held across a store mutation and
    /// its distribution, so a late registration replays either before or
    /// after both.
    block_deltas: Mutex<()>,
    /// [`resource_version_of`], bound at construction.
    resource_version: fn(&T) -> Option<String>,
}

/// `processDeltasInBatch` (controller.go:615-700): one transaction per delta
/// (`Update` when the store holds the key, else `Add`; `Delete`), applied
/// atomically with `TransactionStore::transaction`, then the handler
/// callbacks (`notify`) in order. If the store reports a
/// [`TransactionError`], only the callbacks of the writes it applied run and
/// the batch fails with "not all items in the batch successfully processed".
///
/// The keys of a batch are unique (`PopBatch`), so the object a write
/// replaced, which the transaction returns, is the one `Get` finds before the
/// transaction upstream. The store here is always a `TransactionStore`, so
/// the per-delta fallback upstream takes for other stores is not ported.
pub fn process_deltas_in_batch<T, S>(
    store: &S,
    key_fn: &dyn Fn(&T) -> String,
    deltas: &[Delta<T>],
    mut notify: impl FnMut(StoreEvent<T>),
) -> Result<()>
where
    T: Clone,
    S: TransactionStore<T> + ?Sized,
{
    /// What the callback of one transaction tells the handler.
    enum Callback<T> {
        Write(T),
        Delete(T),
        DeleteUnknown(String, Option<T>),
    }
    let mut txns = Vec::with_capacity(deltas.len());
    let mut callbacks = Vec::with_capacity(deltas.len());
    for d in deltas {
        match (&d.delta_type, &d.object) {
            (
                DeltaType::Sync | DeltaType::Replaced | DeltaType::Added | DeltaType::Updated,
                DeltaObject::Object(o),
            ) => {
                // Add and Update are the same write; the handler event
                // (`OnAdd` / `OnUpdate`) follows from what it replaced.
                txns.push(Transaction::Update(key_fn(o), Arc::new(o.clone())));
                callbacks.push(Callback::Write(o.clone()));
            }
            (DeltaType::Deleted, DeltaObject::Object(o)) => {
                txns.push(Transaction::Delete(key_fn(o)));
                callbacks.push(Callback::Delete(o.clone()));
            }
            (DeltaType::Deleted, DeltaObject::DeletedFinalStateUnknown(t)) => {
                txns.push(Transaction::Delete(t.key.clone()));
                callbacks.push(Callback::DeleteUnknown(t.key.clone(), t.obj.clone()));
            }
            _ => {}
        }
    }
    let mut run = |cb: Callback<T>, old: Option<Arc<T>>| {
        notify(match cb {
            Callback::Write(new) => match old {
                Some(old) => StoreEvent::Modified {
                    old: Some(Arc::unwrap_or_clone(old)),
                    new,
                },
                None => StoreEvent::Added(new),
            },
            Callback::Delete(o) => StoreEvent::Deleted(o),
            Callback::DeleteUnknown(key, obj) => StoreEvent::DeletedFinalStateUnknown { key, obj },
        })
    };
    match store.transaction(txns) {
        Ok(olds) => {
            for (cb, old) in callbacks.into_iter().zip(olds) {
                run(cb, old);
            }
            Ok(())
        }
        Err(err) => {
            // Only the callbacks of the successful writes.
            let mut callbacks: Vec<Option<Callback<T>>> = callbacks.into_iter().map(Some).collect();
            for (i, old) in err.successful_indices.iter().zip(err.olds.iter().cloned()) {
                if let Some(cb) = callbacks.get_mut(*i).and_then(Option::take) {
                    run(cb, old);
                }
            }
            Err(anyhow::anyhow!(
                "not all items in the batch successfully processed: {err}"
            ))
        }
    }
}

/// `cache.TransformFunc`: rewrites an object before it is stored.
///
/// Fallible like upstream `func(interface{}) (interface{}, error)`
/// (delta_fifo.go `TransformFunc`).
pub type Transform<T> = Arc<dyn Fn(T) -> Result<T> + Send + Sync>;

/// `cache.TransformStripManagedFields` (tools/cache/controller.go) for
/// JSON-valued informers: drops `metadata.managedFields`, which is large and
/// unused by controllers (matters on a 512 MB node).
pub fn strip_managed_fields(mut obj: serde_json::Value) -> serde_json::Value {
    if let Some(meta) = obj.get_mut("metadata").and_then(|m| m.as_object_mut()) {
        meta.remove("managedFields");
    }
    obj
}

impl<T, K> Reflector<T, K>
where
    T: Clone + Send + Sync + serde::Serialize + 'static,
    K: Fn(&T) -> String + Send + Sync + 'static,
{
    pub fn new(lw: Arc<dyn ListWatch<T>>, key_fn: K) -> Self {
        Self::with_indexers(lw, key_fn, HashMap::new())
    }

    /// A reflector whose store maintains `indexers` (`NewIndexerInformer`).
    pub fn with_indexers(
        lw: Arc<dyn ListWatch<T>>,
        key_fn: K,
        indexers: HashMap<String, IndexFunc<T>>,
    ) -> Self {
        let (tx, _) = broadcast::channel(256);
        let key_fn = Arc::new(key_fn);
        let store = Arc::new(IndexedStore::new(indexers));
        let fifo_key = Arc::clone(&key_fn);
        let fifo = Queue::new(
            QueueKind::default(),
            Arc::new(move |o: &T| Ok(fifo_key(o))),
            Arc::new(StoreKnown(Arc::clone(&store))),
            None,
        );
        Self {
            lw,
            key_fn,
            store,
            fifo,
            batch_process: true,
            use_watch_list: gate_enabled("WatchListClient").unwrap_or(false),
            processing: Processing::default(),
            consumer_running: AtomicBool::new(false),
            initial_done: AtomicBool::new(false),
            tx,
            last_rv: RwLock::new(None),
            last_sync_rv: RwLock::new(String::new()),
            last_sync_rv_unavailable: AtomicBool::new(false),
            paginated_result: AtomicBool::new(false),
            backoff: std::sync::Mutex::new(
                crate::backoff::ExponentialBackoffManager::for_reflector(),
            ),
            announce_initial_list: AtomicBool::new(false),
            buffered_sinks: Mutex::new(Vec::new()),
            initial_sinks: Mutex::new(Vec::new()),
            resyncers: Mutex::new(Resyncers::new(Duration::ZERO)),
            block_deltas: Mutex::new(()),
            resource_version: resource_version_of::<T>,
        }
    }
}

impl<T, K> Reflector<T, K>
where
    T: Clone + Send + Sync + 'static,
    K: Fn(&T) -> String + Send + Sync + 'static,
{
    /// `SharedInformer.SetTransform` (shared_informer.go:513; applied in
    /// `processDeltas`, controller.go): every object is passed through `f`
    /// before it is stored or emitted. Set it before running the reflector.
    ///
    /// Upstream `TransformFunc` doc (delta_fifo.go): "It's recommended for the
    /// TransformFunc to be idempotent. It MUST be idempotent if objects
    /// already present in the cache are passed to the Replace() to avoid
    /// re-mutating them." It runs on the hot path; keep it cheap.
    ///
    /// An `Err` aborts the sync like upstream (`queueActionInternalLocked`
    /// returns it; `Replace`/`watchHandler` fail and `ListAndWatch` returns,
    /// so `run` re-lists with backoff): the object is not stored and no
    /// subscriber is notified. Deleted events are transformed too; the key is
    /// derived from the object as received, before the transform
    /// (`KeyOf(obj)` precedes `f.transformer(obj)`). Consequently changing
    /// identity fields (name/namespace) in the transform is unsupported: the
    /// stored key and the key of later events would no longer agree.
    pub fn with_transform(mut self, f: impl Fn(T) -> Result<T> + Send + Sync + 'static) -> Self {
        let f: Transform<T> = Arc::new(f);
        self.fifo
            .set_transformer(Arc::new(move |o| f(o).context("reflector transform")));
        self
    }

    /// Choose the queue (`InOrderInformers`, controller.go `newQueueFIFO`):
    /// `RealFIFO` by default, as release-1.35; `DeltaFIFO` is the gate-off
    /// path. Set it before running the reflector.
    pub fn with_queue(mut self, kind: QueueKind) -> Self {
        if self.fifo.kind() != kind {
            let key_fn = Arc::clone(&self.key_fn);
            self.fifo = Queue::new(
                kind,
                Arc::new(move |o: &T| Ok(key_fn(o))),
                Arc::new(StoreKnown(Arc::clone(&self.store))),
                self.fifo.transformer().cloned(),
            );
        }
        self
    }

    /// `InOrderInformersBatchProcess`: false makes a `RealFIFO` consumer use
    /// `Pop` + `processDeltas` (controller.go:221-246).
    pub fn with_batch_process(mut self, on: bool) -> Self {
        self.batch_process = on;
        self
    }

    /// Choose how queued deltas are processed (see [`Processing`]). Set it
    /// before running the reflector.
    pub fn with_processing(mut self, p: Processing) -> Self {
        self.processing = p;
        self
    }

    /// The informer's resync period (`NewSharedIndexInformer`); zero, the
    /// default, never resyncs. Set it before registering handlers.
    pub fn with_resync_period(self, period: Duration) -> Self {
        *self.resyncers.lock().unwrap() = Resyncers::new(period);
        self
    }

    /// Also emit the initial list as `Added` events, as a client-go informer
    /// does (`processDeltas` -> `OnAdd`).
    pub fn announcing_initial_list(self) -> Self {
        self.announce_initial_list.store(true, Ordering::SeqCst);
        self
    }

    /// `relistResourceVersion` (reflector.go:1014-1030).
    fn relist_resource_version(&self) -> String {
        if self.last_sync_rv_unavailable.load(Ordering::SeqCst) {
            // Paginated list requests skip the watch cache at an unavailable
            // rv, so ask for a consistent read from the latest.
            return String::new();
        }
        let rv = self.last_sync_rv.read().unwrap();
        if rv.is_empty() {
            // The initial list uses "0" so the watch cache can serve it.
            return "0".to_string();
        }
        rv.clone()
    }

    /// The page-size selection of `list` (reflector.go:610-633).
    fn list_page_size(&self, resource_version: &str) -> Option<i64> {
        if self.paginated_result.load(Ordering::SeqCst) {
            // Paged initially: this resource and server honour paging
            // (watch cache probably off); keep the pager default.
            None
        } else if !resource_version.is_empty() && resource_version != "0" {
            // Not asked to paginate: with an rv we can list from the watch
            // cache, which it only does when Limit is unset.
            Some(0)
        } else {
            None
        }
    }

    /// `LastSyncResourceVersion` (reflector.go:995): the rv of the last list
    /// or watch event ("" before the first list).
    pub fn last_sync_resource_version(&self) -> String {
        self.last_sync_rv.read().unwrap().clone()
    }

    fn set_last_sync_resource_version(&self, rv: &str) {
        *self.last_sync_rv.write().unwrap() = rv.to_string();
    }

    /// `HasSynced` (client-go `shared_informer.go:588`): true once the initial
    /// list is in the store. Stays true across later re-lists.
    pub fn has_synced(&self) -> bool {
        self.fifo.has_synced()
    }

    /// `WaitForCacheSync` (client-go `tools/cache/shared_informer.go`, polling
    /// `HasSynced` every 100ms): resolves once the initial list is in the store.
    pub async fn wait_for_cache_sync(&self) {
        while !self.has_synced() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Read view over the current store contents.
    pub fn store(&self) -> Store<T> {
        Store {
            inner: Arc::clone(&self.store),
        }
    }

    /// Subscribe to store mutations. Initial-list population does not emit unless
    /// [`Reflector::announcing_initial_list`];
    /// consumers needing the initial state read `store()` after the first
    /// sync.
    pub fn subscribe(&self) -> broadcast::Receiver<StoreEvent<T>> {
        self.tx.subscribe()
    }

    /// A registration that loses no event however far the consumer falls
    /// behind, the initial list included: `processorListener`'s unbounded
    /// `pendingNotifications` (shared_informer.go). Register before
    /// [`Reflector::run`].
    pub fn subscribe_buffered(&self) -> mpsc::UnboundedReceiver<StoreEvent<T>> {
        let (tx, rx) = mpsc::unbounded_channel();
        self.buffered_sinks.lock().unwrap().push(tx);
        rx
    }

    /// `AddEventHandlerWithOptions` with a `ResyncPeriod` (shared_informer.go):
    /// a buffered registration that replays the store as `Added` and gets the
    /// sync notifications only when its own period is due. `None` takes the
    /// informer's period. The other registrations have no period, so a sync
    /// notification never reaches them.
    pub fn subscribe_with_resync(
        &self,
        period: Option<Duration>,
    ) -> mpsc::UnboundedReceiver<StoreEvent<T>> {
        let (tx, rx) = mpsc::unbounded_channel();
        let _block = self.block_deltas.lock().unwrap();
        self.store.items_locked(|items| {
            let mut resyncers = self.resyncers.lock().unwrap();
            resyncers.remove_closed();
            for item in items {
                let _ = tx.send(StoreEvent::Added(item));
            }
            let id = resyncers.next_id;
            resyncers.next_id += 1;
            resyncers
                .registry
                .add_handler(id, period, std::time::Instant::now());
            resyncers.sinks.push((id, tx));
        });
        rx
    }

    /// One tick of `Reflector.startResync` (reflector.go): if a handler is due
    /// (`ShouldResync`), queue a `Sync` for every known object
    /// (`store.Resync`). Returns whether it did.
    pub fn resync_if_due(&self, now: std::time::Instant) -> Result<bool> {
        let needed = {
            let mut resyncers = self.resyncers.lock().unwrap();
            resyncers.remove_closed();
            let due = resyncers.registry.should_resync(now);
            resyncers.syncing = due;
            !resyncers.syncing.is_empty()
        };
        if needed {
            self.fifo.resync()?;
            self.kick();
        }
        Ok(needed)
    }

    /// `Reflector.startResync`: a tick every `resyncCheckPeriod`. Returns only
    /// with the error of a failed `store.Resync`.
    async fn resync_loop(&self) -> anyhow::Error {
        let period = self
            .resyncers
            .lock()
            .unwrap()
            .registry
            .resync_check_period();
        if period.is_zero() {
            return std::future::pending().await;
        }
        loop {
            tokio::time::sleep(period).await;
            if let Err(e) = self.resync_if_due(std::time::Instant::now()) {
                return e.context("reflector resync");
            }
        }
    }

    /// Late-join subscription: the current store contents plus a receiver for
    /// later mutations, so a consumer starting after the initial sync does not
    /// miss existing objects. Port of the replay in
    /// `sharedIndexInformer.AddEventHandlerWithOptions` (shared_informer.go),
    /// which hands a late handler every stored item as an `Add`.
    ///
    /// The receiver is created while the store read lock is held, so no
    /// mutation can fall between the snapshot and the first event. An event
    /// emitted just after its store write may appear both in the snapshot and
    /// on the receiver; handle events idempotently, as informer handlers must.
    pub fn subscribe_with_replay(&self) -> (Vec<T>, broadcast::Receiver<StoreEvent<T>>) {
        self.store
            .items_locked(|items| (items, self.tx.subscribe()))
    }

    /// [`Reflector::subscribe_with_replay`] plus per-handler `HasSynced`
    /// tracking (`sharedIndexInformer.AddEventHandlerWithOptions` returning a
    /// `ResourceEventHandlerRegistration`, shared_informer.go:645-724, whose
    /// `HasSynced` is a `synctrack.SingleFileTracker`).
    ///
    /// Every initial-list notification is `start`ed on the tracker as it is
    /// queued for this registration, and the consumer calls
    /// [`TrackedSubscription::processed`] once per notification it has
    /// handled, so the registration reports synced only after the initial
    /// state was *processed*, not merely listed:
    /// - registered after the first list: the store snapshot is the replay
    ///   (`items`), one `start` each (shared_informer.go:700-712);
    /// - registered before it: the first list's adds arrive on `initial`
    ///   (`distribute(addNotification{isInInitialList: true})`, :733-737),
    ///   `start`ed in `replace`, before the reflector reports synced.
    ///
    /// An add queued between the snapshot and the first list's fan-out can
    /// appear in both `items` and `initial`; both are counted, and handlers
    /// must be idempotent as for [`Reflector::subscribe_with_replay`].
    pub fn subscribe_tracked(self: &Arc<Self>) -> TrackedSubscription<T>
    where
        K: Send + Sync + 'static,
    {
        let upstream = Arc::clone(self);
        let tracker = Arc::new(crate::synctrack::SingleFileTracker::new(move || {
            upstream.has_synced()
        }));
        let (tx, initial) = mpsc::unbounded_channel();
        // Under the store read lock, like `subscribe_with_replay`: either the
        // list's store write is visible in the snapshot, or the registration
        // precedes it and is fanned out to by `replace`.
        let (items, rx) = self.store.items_locked(|items| {
            if !self.initial_done.load(Ordering::SeqCst) {
                self.initial_sinks.lock().unwrap().push(InitialListSink {
                    tracker: Arc::downgrade(&tracker),
                    tx,
                });
            }
            (items, self.tx.subscribe())
        });
        for _ in &items {
            tracker.start();
        }
        TrackedSubscription {
            items,
            initial,
            rx,
            tracker,
        }
    }

    /// `Reflector.list` (reflector.go:587-): list at `relistResourceVersion`
    /// with the selected page size; an Expired / too-large-rv failure marks
    /// the last sync rv unavailable and retries at rv="".
    async fn list(&self) -> Result<(Vec<T>, String)> {
        let rv = self.relist_resource_version();
        let page_size = self.list_page_size(&rv);
        let mut result = self.lw.list_from(&rv, page_size).await;
        if let Err(e) = &result {
            if is_expired_error(e) || is_too_large_resource_version(e) {
                self.last_sync_rv_unavailable.store(true, Ordering::SeqCst);
                result = self
                    .lw
                    .list_from(&self.relist_resource_version(), page_size)
                    .await;
            }
        }
        let (items, list_rv, paginated) = result?;
        // Only the initial list (rv="0") says whether the watch cache is on
        // (reflector.go:658-672).
        if rv == "0" && paginated {
            self.paginated_result.store(true, Ordering::SeqCst);
        }
        self.last_sync_rv_unavailable.store(false, Ordering::SeqCst);
        Ok((items, list_rv))
    }

    /// `syncWith` the list, when no resourceVersion is held yet. A watch-list
    /// stream that did so is returned, to be reused as the first watch
    /// (`ListAndWatchWithContext`).
    async fn sync_initial(&self) -> Result<Option<BoxStream<'_, WatchItem<T>>>> {
        let mut established = None;
        if self.last_rv.read().unwrap().is_none() {
            let initial = if self.use_watch_list {
                self.watch_list().await
            } else {
                None
            };
            let rv = match initial {
                Some((stream, rv)) => {
                    established = Some(stream);
                    rv
                }
                None => {
                    let (items, rv) = self.list().await.context("reflector list")?;
                    self.replace(items).context("reflector sync list")?;
                    self.set_last_sync_resource_version(&rv);
                    rv
                }
            };
            *self.last_rv.write().unwrap() = Some(rv);
        }
        Ok(established)
    }

    /// One list (only when no resourceVersion is held yet) + one watch
    /// session, applying every event to the store **as it streams in**. Returns
    /// when the watch stream ends (server timeout / disconnect); the caller's
    /// `run` loop reconnects. An error mid-stream (e.g. the api-server's
    /// `Expired` envelope) propagates so `run` can decide to re-list.
    pub async fn sync_once(&self) -> Result<()> {
        let established = self.sync_initial().await?;
        self.watch_session(established).await
    }

    /// One watch session, on `established` when there is one.
    async fn watch_session<'a>(
        &'a self,
        mut established: Option<BoxStream<'a, WatchItem<T>>>,
    ) -> Result<()> {
        // reflector.go watch() (:500-590): re-watch from `LastSyncResourceVersion`
        // after a 429 (establish or ERROR event) or a refused connection, with
        // `backoffManager` (800ms..30s, factor 2), without re-listing.
        loop {
            let start = tokio::time::Instant::now();
            let watch = match established.take() {
                Some(stream) => Ok(stream),
                None => {
                    let rv = Some(self.last_sync_resource_version());
                    self.lw.watch(rv).await
                }
            };
            let mut stream = match watch {
                Ok(s) => s,
                Err(e) if is_watch_error_retriable(&e) => {
                    self.watch_backoff().await;
                    continue;
                }
                Err(e) => return Err(e.context("reflector watch")),
            };
            let mut events = 0usize;
            let mut too_many_requests = false;
            while let Some(item) = stream.next().await {
                let (event, obj_rv) = match item {
                    Ok(v) => v,
                    Err(e) if is_too_many_requests(&e) => {
                        drop(stream);
                        self.watch_backoff().await;
                        too_many_requests = true;
                        break;
                    }
                    Err(e) => return Err(e.context("reflector watch event")),
                };
                self.apply_watch_event(event)?;
                self.kick();
                // `setLastSyncResourceVersion(meta.GetResourceVersion())` runs for
                // every event, an empty rv included.
                self.set_last_sync_resource_version(&obj_rv.unwrap_or_default());
                events += 1;
            }
            // A 429 ERROR event returns from `handleWatch` at once
            // (`apierrors.FromObject(event.Object)`, reflector.go:909-911), so
            // the short-watch check below, which only runs when the stream
            // ends, never applies to it.
            if !too_many_requests && events == 0 && start.elapsed() < Duration::from_secs(1) {
                // handleWatch: `VeryShortWatchError` (reflector.go:987-990);
                // ListAndWatch returns so the caller lists again.
                return Err(anyhow::anyhow!(
                    "very short watch: unexpectedly closed watch without receiving any events"
                ));
            }
            // A 429 `break`s out with events possibly 0: re-watch, not an error.
            return Ok(());
        }
    }

    /// `watchList` (reflector.go:712-830): fill the store from a watch-list
    /// stream and return it, positioned after the end bookmark, with the
    /// bookmark's resourceVersion. `None` means "use a regular list": not
    /// supported, or an error that is not retried.
    async fn watch_list(&self) -> Option<(BoxStream<'_, WatchItem<T>>, String)> {
        loop {
            // `rewatchResourceVersion` (reflector.go:1032-1040).
            let rv = if self.last_sync_rv_unavailable.load(Ordering::SeqCst) {
                String::new()
            } else {
                self.last_sync_resource_version()
            };
            // Only a completed watch-list moves `lastSyncResourceVersion`:
            // `watchList` hands `handleListWatch` a closure that sets a local
            // (reflector.go:779) and stores it after the bookmark (:809), so a
            // retry rewatches from the same version as the failed attempt.
            let error = match self.lw.watch_list((!rv.is_empty()).then_some(rv)).await? {
                Ok(mut stream) => match handle_list_watch(&mut stream, &*self.key_fn).await {
                    Ok(Some((items, rv))) => {
                        self.last_sync_rv_unavailable.store(false, Ordering::SeqCst);
                        match self.replace(items) {
                            Ok(()) => {
                                self.set_last_sync_resource_version(&rv);
                                let stream = stream.map(|item| item.map(|(e, rv, _)| (e, rv)));
                                return Some((stream.boxed(), rv));
                            }
                            Err(e) => e.context("unable to sync watch-list result"),
                        }
                    }
                    // Closed before the bookmark: retry with a clean store.
                    Ok(None) => continue,
                    Err(e) => e,
                },
                Err(e) => e,
            };
            // `isErrorRetriableWithSideEffectsFn`.
            if is_watch_error_retriable(&error) {
                self.watch_backoff().await;
            } else if is_expired_error(&error) || is_too_large_resource_version(&error) {
                self.last_sync_rv_unavailable.store(true, Ordering::SeqCst);
            } else {
                tracing::info!(
                    "reflector: watch-list failed, falling back to a regular list: {error:#}"
                );
                return None;
            }
        }
    }

    /// `<-r.backoffManager.Backoff().C()`: sleep for the next delay of the
    /// shared jittered manager (see the `backoff` field).
    async fn watch_backoff(&self) {
        let d = self.backoff.lock().unwrap().next_backoff();
        tokio::time::sleep(d).await;
    }

    /// `syncWith` (reflector.go): `store.Replace(items, rv)` on the DeltaFIFO
    /// (delta_fifo.go:555-637): `Replaced` for every listed object and
    /// `Deleted(DeletedFinalStateUnknown)` for what the queue and the store
    /// hold that the list lacks. The handler notifications come from
    /// [`Self::process_deltas`].
    ///
    /// Every item is transformed first (`queueActionInternalLocked`); a
    /// transform failure is returned (`Replace` returns the error).
    fn replace(&self, items: Vec<T>) -> Result<()> {
        self.fifo.replace(items)?;
        self.kick();
        Ok(())
    }

    /// `handleWatch` -> `DeltaFIFO.Add/Update/Delete` (reflector.go:954-975,
    /// delta_fifo.go:326-377). `processDeltas` then tells the handler `OnAdd`
    /// or `OnUpdate` by whether the key is already known, NOT by the event
    /// type, and `DeltaFIFO.Delete` drops a delete of a key that is neither
    /// queued nor in `knownObjects`.
    ///
    /// The object is transformed by the queue (Deleted included); a failure is
    /// returned and nothing is queued.
    fn apply_watch_event(&self, event: WatchEvent<T>) -> Result<()> {
        match event {
            WatchEvent::Added(o) => self.fifo.add(o)?,
            WatchEvent::Modified(o) => self.fifo.update(o)?,
            WatchEvent::Deleted(o) => self.fifo.delete(DeltaObject::Object(o))?,
            // Bookmark: rv progress only, no store change, no emit.
            WatchEvent::Bookmark(_) | WatchEvent::BookmarkResourceVersion(_) => {}
        }
        Ok(())
    }

    /// `processDeltas` (controller.go:581-613) over the store and the
    /// subscribers, called from inside the synchronous `Pop` callback so the
    /// store (the queue's `KnownObjects`) changes atomically with the pop.
    /// `initial` is `isInInitialList`.
    fn process_deltas(&self, deltas: &[Delta<T>], initial: bool) -> Result<()> {
        let _block = self.block_deltas.lock().unwrap();
        for d in deltas {
            let sync = d.delta_type == DeltaType::Sync;
            let event = match (&d.delta_type, &d.object) {
                (
                    DeltaType::Sync | DeltaType::Replaced | DeltaType::Added | DeltaType::Updated,
                    DeltaObject::Object(o),
                ) => {
                    let key = (self.key_fn)(o);
                    match self.store.insert(&key, o.clone()) {
                        Some(old) => StoreEvent::Modified {
                            old: Some(old),
                            new: o.clone(),
                        },
                        None => StoreEvent::Added(o.clone()),
                    }
                }
                (DeltaType::Deleted, DeltaObject::Object(o)) => {
                    self.store.remove(&(self.key_fn)(o));
                    StoreEvent::Deleted(o.clone())
                }
                (DeltaType::Deleted, DeltaObject::DeletedFinalStateUnknown(t)) => {
                    self.store.remove(&t.key);
                    StoreEvent::DeletedFinalStateUnknown {
                        key: t.key.clone(),
                        obj: t.obj.clone(),
                    }
                }
                _ => continue,
            };
            // A sync notification is only for the handlers that are resyncing;
            // the others already have this object.
            // `OnAdd` reaches every handler, also from a `Sync` delta.
            let sync =
                matches!(event, StoreEvent::Modified { .. }) && (sync || self.is_unchanged(&event));
            if sync {
                self.emit_resync(&event, true);
            } else {
                self.emit(event, initial);
            }
        }
        Ok(())
    }

    /// `sharedIndexInformer.OnUpdate`'s `isSync`: an update that leaves the
    /// resourceVersion as it was.
    fn is_unchanged(&self, event: &StoreEvent<T>) -> bool {
        let StoreEvent::Modified {
            old: Some(old),
            new,
        } = event
        else {
            return false;
        };
        let rv = (self.resource_version)(new);
        rv.is_some() && rv == (self.resource_version)(old)
    }

    /// `sharedProcessor.distribute` to the resync registrations: a sync
    /// notification reaches only the syncing ones.
    fn emit_resync(&self, event: &StoreEvent<T>, sync: bool) {
        let mut resyncers = self.resyncers.lock().unwrap();
        let mut closed = false;
        for (id, sink) in &resyncers.sinks {
            if !sync || resyncers.syncing.contains(id) {
                closed |= sink.send(event.clone()).is_err();
            }
        }
        if closed {
            resyncers.remove_closed();
        }
    }

    /// The handler notification of one applied delta.
    fn emit(&self, event: StoreEvent<T>, initial: bool) {
        self.emit_resync(&event, false);
        self.buffered_sinks
            .lock()
            .unwrap()
            .retain(|sink| sink.send(event.clone()).is_ok());
        if initial {
            // `isInInitialList` adds go to tracked registrations
            // (`processorListener.add` starts the tracker).
            for sink in self.initial_sinks.lock().unwrap().iter() {
                if let Some(tracker) = sink.tracker.upgrade() {
                    tracker.start();
                    let _ = sink.tx.send(event.clone());
                }
            }
            if !self.announce_initial_list.load(Ordering::SeqCst) {
                return;
            }
        }
        let _ = self.tx.send(event);
    }

    /// `processDeltasInBatch` (controller.go:615-700) over the store, which is
    /// a `TransactionStore`; see [`process_deltas_in_batch`].
    fn process_batch(&self, deltas: &[Delta<T>], initial: bool) -> Result<()> {
        // A batch holds each key once, so the key tells the callback of a
        // `Sync` delta.
        let synced: HashSet<String> = deltas
            .iter()
            .filter(|d| d.delta_type == DeltaType::Sync)
            .filter_map(|d| match &d.object {
                DeltaObject::Object(o) => Some((self.key_fn)(o)),
                _ => None,
            })
            .collect();
        let _block = self.block_deltas.lock().unwrap();
        process_deltas_in_batch(&*self.store, &*self.key_fn, deltas, |e| match &e {
            StoreEvent::Modified { new, .. }
                if synced.contains(&(self.key_fn)(new)) || self.is_unchanged(&e) =>
            {
                self.emit_resync(&e, true)
            }
            _ => self.emit(e, initial),
        })
    }

    /// Whether the consumer pops batches (`useBatchProcess`, controller.go:222-226).
    fn use_batch(&self) -> bool {
        self.batch_process && self.fifo.kind() == QueueKind::Real
    }

    /// After a pop: the initial list is done once the queue says so.
    fn after_pop(&self) {
        if !self.initial_done.load(Ordering::SeqCst) && self.fifo.has_synced() {
            self.initial_done.store(true, Ordering::SeqCst);
            // Registrations from here on replay from the store.
            self.initial_sinks.lock().unwrap().clear();
        }
    }

    /// Process everything queued, without blocking ([`Processing::Manual`]
    /// hook, and the inline consumer). Returns the number of keys processed.
    pub fn process_pending(&self) -> usize {
        let mut n = 0;
        while let Some(p) = if self.use_batch() {
            self.fifo
                .try_pop_batch(|d, initial| self.process_batch(d, initial))
        } else {
            self.fifo
                .try_pop(|d, initial| self.process_deltas(d, initial))
        } {
            if let Err(e) = p.result {
                tracing::warn!("reflector: processing deltas failed: {e:#}");
            }
            self.after_pop();
            n += 1;
        }
        n
    }

    /// Process inline where no consumer task will ([`Processing`]).
    fn kick(&self) {
        let inline = match self.processing {
            Processing::Inline => true,
            Processing::Manual => false,
            Processing::Consumer => !self.consumer_running.load(Ordering::SeqCst),
        };
        if inline {
            self.process_pending();
        }
    }

    /// `controller.processLoop` (controller.go:221-246): pop and process until
    /// the queue is closed. [`Self::run`] runs it next to the reflector.
    pub async fn process_loop(&self) {
        self.consumer_running.store(true, Ordering::SeqCst);
        let _guard = ConsumerGuard(&self.consumer_running);
        // Anything queued before the consumer started.
        self.process_pending();
        loop {
            let popped = if self.use_batch() {
                self.fifo
                    .pop_batch(|d, initial| self.process_batch(d, initial))
                    .await
            } else {
                self.fifo
                    .pop(|d, initial| self.process_deltas(d, initial))
                    .await
            };
            let Ok(p) = popped else { break };
            if let Err(e) = p.result {
                tracing::warn!("reflector: processing deltas failed: {e:#}");
            }
            self.after_pop();
        }
    }

    /// Stop the consumer: [`Self::process_loop`] returns once the queue is
    /// drained (`DeltaFIFO.Close`).
    pub fn close(&self) {
        self.fifo.close();
    }

    /// Whether nothing is waiting to be processed.
    pub fn is_idle(&self) -> bool {
        self.fifo.is_empty()
    }

    /// Forget the held watch rv so the next [`Reflector::sync_once`] lists
    /// again (what `run` does after any error). The last sync rv is kept: the
    /// relist uses it (`relistResourceVersion`).
    pub fn reset_for_relist(&self) {
        *self.last_rv.write().unwrap() = None;
    }

    /// Run forever: list+watch with jittered exponential backoff (800ms → 30s,
    /// `wait.NewExponentialBackoffManager`). ANY error clears the held rv so the next cycle RE-LISTS, which
    /// mirrors upstream client-go (`ListAndWatch` always begins with a fresh
    /// list after it returns). A graceful watch close returns `Ok` and keeps
    /// the rv, so the efficient resume-from-rv path still applies to the normal
    /// case; only real failures (watch failed to establish, mid-stream error,
    /// or a 410-Gone/`Expired` compacted rv) trigger the re-list.
    ///
    /// Keeping the rv on a *failing* watch was a latent stall: if the watch
    /// could not be sustained (e.g. a CPU-starved client on a loaded node whose
    /// h2 watch to the api-server keeps dropping), `sync_once` skipped the list
    /// and only re-watched, so the store froze at the last successful list.
    /// Any store consumer that never re-lists on its own — notably the API-mode
    /// scheduler, which schedules off the reflector store — then never observed
    /// objects created after that point.
    pub async fn run(&self) {
        if self.processing == Processing::Consumer {
            // `Run`: the reflector and `processLoop` side by side.
            tokio::join!(self.run_reflector(), self.process_loop());
        } else {
            self.run_reflector().await;
        }
    }

    /// `ListAndWatch` (reflector.go): list, then `watchWithResync`, watching
    /// again after every graceful close while one resync timer runs. Returns
    /// only with the error that ends it, a watch or a resync one; the timer
    /// ends with it, and the next call starts a new one.
    async fn list_and_watch(&self) -> Result<()> {
        let established = self.sync_initial().await?;
        let watch = async {
            let mut result = self.watch_session(established).await;
            while result.is_ok() {
                result = self.sync_once().await;
            }
            result
        };
        tokio::select! {
            result = watch => result,
            e = self.resync_loop() => Err(e),
        }
    }

    async fn run_reflector(&self) {
        self.resyncers.lock().unwrap().registry.mark_started();
        loop {
            let result = self.list_and_watch().await;
            match result {
                Ok(()) => {}
                Err(e) => {
                    let text = format!("{e:#}");
                    // `isExpiredError` / `isTooLargeResourceVersionError`
                    // (tools/cache/reflector.go:1051-1089), by the typed
                    // status rather than the message text.
                    if is_expired_error(&e) || is_too_large_resource_version(&e) {
                        tracing::warn!("reflector: resourceVersion expired, re-listing: {text}");
                    } else {
                        tracing::warn!("reflector: sync failed (will re-list + retry): {text}");
                    }
                    // Clear the held rv so the next cycle re-lists and refreshes
                    // the store, rather than resuming a watch that may never
                    // deliver the objects created since the last good list.
                    self.reset_for_relist();
                    self.watch_backoff().await;
                }
            }
        }
    }
}

/// Production [`ListWatch`] over a live api-server: `list` GETs `path` as a
/// [`KubernetesList`]; `watch` runs [`watch_stream`] until the connection
/// ends, tracking the last `metadata.resourceVersion` observed.
pub struct ApiListWatch {
    client: Arc<ApiClient>,
    /// Resource collection path, e.g. `/api/v1/pods`.
    path: String,
}

impl ApiListWatch {
    pub fn new(client: Arc<ApiClient>, path: impl Into<String>) -> Self {
        Self {
            client,
            path: path.into(),
        }
    }
}

/// `limit` / `continue` query parameters for one page request.
fn page_path(path: &str, opts: &ListOptions) -> String {
    let mut params = Vec::new();
    if opts.limit > 0 {
        params.push(format!("limit={}", opts.limit));
    }
    if !opts.continue_token.is_empty() {
        params.push(format!("continue={}", encode_query(&opts.continue_token)));
    }
    if !opts.resource_version.is_empty() {
        params.push(format!(
            "resourceVersion={}",
            encode_query(&opts.resource_version)
        ));
    }
    if params.is_empty() {
        return path.to_string();
    }
    let sep = if path.contains('?') { '&' } else { '?' };
    format!("{path}{sep}{}", params.join("&"))
}

fn encode_query(v: &str) -> String {
    v.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

#[async_trait::async_trait]
impl<T: DeserializeOwned + Send + Sync + 'static> ListWatch<T> for ApiListWatch {
    async fn watch_list<'a>(
        &'a self,
        rv: Option<String>,
    ) -> Option<Result<BoxStream<'a, WatchListItem<T>>>> {
        let sep = if self.path.contains('?') { '&' } else { '?' };
        let query = watch_list_query(watch_timeout_seconds() as u64);
        let path = format!("{}{sep}{query}", self.path);
        let raw = watch_stream::<serde_json::Value>(&self.client, &path, rv.as_deref()).await;
        Some(raw.map(|raw| {
            raw.filter_map(|item| async move {
                match item {
                    Ok(event) => {
                        let end =
                            matches!(&event, WatchEvent::Bookmark(o) if is_initial_events_end(o));
                        map_production_event::<T>(event)
                            .map(|item| item.map(|(e, rv)| (e, rv, end)))
                    }
                    Err(e) => Some(Err(e)),
                }
            })
            .boxed()
        }))
    }

    async fn list(&self) -> Result<(Vec<T>, String)> {
        let (items, rv, _) = self.list_from("", None).await?;
        Ok((items, rv))
    }

    async fn list_from(
        &self,
        resource_version: &str,
        page_size: Option<i64>,
    ) -> Result<(Vec<T>, String, bool)> {
        // reflector.go list(): `pager.New(...)` over the list-watcher, so the
        // initial list is fetched in `limit`/`continue` chunks (default page
        // size 500, Expired continuation falls back to a full list).
        let mut pager = ListPager::new(|opts: ListOptions| async move {
            let list: KubernetesList<T> = self
                .client
                .get(&page_path(&self.path, &opts))
                .await
                .map_err(|e| match e {
                    // keep the typed Status so the pager sees `Expired`
                    GetError::NotFound(s) => anyhow::Error::from(s),
                    GetError::Other(e) => e,
                })?;
            let meta = list.metadata;
            Ok(ListPage {
                items: list.items,
                resource_version: meta
                    .as_ref()
                    .and_then(|m| m.resource_version.clone())
                    .unwrap_or_default(),
                continue_token: meta.and_then(|m| m.continue_token).unwrap_or_default(),
            })
        });
        if let Some(size) = page_size {
            pager.page_size = size;
        }
        let (list, paginated) = pager
            .list(ListOptions {
                resource_version: resource_version.to_string(),
                ..Default::default()
            })
            .await
            .with_context(|| format!("list {} failed", self.path))?;
        let rv = if list.resource_version.is_empty() {
            "0".to_string()
        } else {
            list.resource_version
        };
        Ok((list.items, rv, paginated))
    }

    async fn watch<'a>(&'a self, rv: Option<String>) -> Result<BoxStream<'a, WatchItem<T>>> {
        // Stream raw JSON values so each event's metadata.resourceVersion can
        // be extracted, then decode the object into T. Events are mapped
        // lazily and yielded one at a time — the reflector applies each to its
        // store as it arrives, so a never-ending watch never blocks.
        //
        // reflector.go ListAndWatchWithContext:525-534: every watch asks for
        // bookmarks (`AllowWatchBookmarks: true`) and carries a random server
        // side `TimeoutSeconds` in [minWatchTimeout, 2*minWatchTimeout) so
        // watches rotate instead of living until the connection dies.
        let path = watch_options_path(&self.path, watch_timeout_seconds());
        let raw = watch_stream::<serde_json::Value>(&self.client, &path, rv.as_deref()).await?;
        let mapped = raw.filter_map(|item| async move {
            match item {
                Ok(event) => map_production_event::<T>(event),
                Err(e) => Some(Err(e)),
            }
        });
        Ok(Box::pin(mapped))
    }
}

/// One raw watch frame to the reflector's typed event. A Bookmark only
/// advances the resourceVersion (`handleWatch` `case watch.Bookmark`,
/// reflector.go: `setLastSyncResourceVersion`) and applies no store change; its
/// object is partial, so only `metadata.resourceVersion` is read from it and it
/// is never decoded into `T` (`meta.Accessor`, not a typed decode).
fn map_production_event<T: DeserializeOwned>(
    event: WatchEvent<serde_json::Value>,
) -> Option<WatchItem<T>> {
    let value = match &event {
        WatchEvent::Added(v)
        | WatchEvent::Modified(v)
        | WatchEvent::Deleted(v)
        | WatchEvent::Bookmark(v) => v.clone(),
        WatchEvent::BookmarkResourceVersion(rv) => {
            return Some(Ok((
                WatchEvent::BookmarkResourceVersion(rv.clone()),
                Some(rv.clone()),
            )))
        }
    };
    let obj_rv = value
        .get("metadata")
        .and_then(|m| m.get("resourceVersion"))
        .and_then(|v| v.as_str())
        .map(str::to_string);
    if matches!(event, WatchEvent::Bookmark(_)) {
        let rv = obj_rv?;
        return Some(Ok((
            WatchEvent::BookmarkResourceVersion(rv.clone()),
            Some(rv),
        )));
    }
    let typed: T = match serde_json::from_value(value).context("decoding watch object") {
        Ok(t) => t,
        Err(e) => return Some(Err(e)),
    };
    let out = match event {
        WatchEvent::Added(_) => WatchEvent::Added(typed),
        WatchEvent::Modified(_) => WatchEvent::Modified(typed),
        WatchEvent::Deleted(_) => WatchEvent::Deleted(typed),
        WatchEvent::Bookmark(_) | WatchEvent::BookmarkResourceVersion(_) => {
            unreachable!("handled above")
        }
    };
    Some(Ok((out, obj_rv)))
}

/// `defaultMinWatchTimeout` (tools/cache/reflector.go:55): watch requests
/// time out server-side after a random duration in `[min, 2*min)`.
const MIN_WATCH_TIMEOUT_SECS: f64 = 300.0;

/// `int64(r.minWatchTimeout.Seconds() * (rand.Float64() + 1.0))`
/// (reflector.go:525).
fn watch_timeout_seconds() -> i64 {
    watch_timeout_for(rand::random::<f64>())
}

fn watch_timeout_for(rand01: f64) -> i64 {
    (MIN_WATCH_TIMEOUT_SECS * (rand01 + 1.0)) as i64
}

/// Append `allowWatchBookmarks=true&timeoutSeconds=N` (reflector.go:530-534).
fn watch_options_path(path: &str, timeout_seconds: i64) -> String {
    let sep = if path.contains('?') { '&' } else { '?' };
    format!("{path}{sep}allowWatchBookmarks=true&timeoutSeconds={timeout_seconds}")
}

#[cfg(test)]
mod watch_options_tests {
    use super::*;

    #[test]
    fn watch_options_path_adds_bookmarks_and_timeout() {
        assert_eq!(
            watch_options_path("/api/v1/pods", 400),
            "/api/v1/pods?allowWatchBookmarks=true&timeoutSeconds=400"
        );
        assert_eq!(
            watch_options_path("/api/v1/pods?labelSelector=a%3Db", 301),
            "/api/v1/pods?labelSelector=a%3Db&allowWatchBookmarks=true&timeoutSeconds=301"
        );
    }

    #[derive(Debug, serde::Deserialize)]
    struct NeedsSpec {
        #[allow(dead_code)]
        spec: serde_json::Map<String, serde_json::Value>,
    }

    #[test]
    fn metadata_only_bookmark_advances_rv_even_when_it_cannot_decode_into_t() {
        // A bookmark carries only metadata.resourceVersion; `NeedsSpec` cannot
        // decode from it, yet the version must still reach the reflector.
        let bookmark = WatchEvent::Bookmark(serde_json::json!({
            "kind": "Pod", "apiVersion": "v1",
            "metadata": {"resourceVersion": "4711"}
        }));
        let (ev, rv) = map_production_event::<NeedsSpec>(bookmark)
            .expect("a bookmark is not dropped")
            .expect("a bookmark is not an error");
        assert!(matches!(ev, WatchEvent::BookmarkResourceVersion(ref v) if v == "4711"));
        assert_eq!(rv.as_deref(), Some("4711"));
    }

    #[test]
    fn ordinary_events_still_decode_into_t() {
        let added = WatchEvent::Added(serde_json::json!({
            "metadata": {"resourceVersion": "5"}, "spec": {}
        }));
        let (ev, rv) = map_production_event::<NeedsSpec>(added).unwrap().unwrap();
        assert!(matches!(ev, WatchEvent::Added(_)));
        assert_eq!(rv.as_deref(), Some("5"));
        // A real event that does not decode is an error, not silence.
        let bad = WatchEvent::Modified(serde_json::json!({"metadata": {"resourceVersion": "6"}}));
        assert!(map_production_event::<NeedsSpec>(bad).unwrap().is_err());
    }

    #[test]
    fn watch_timeout_is_in_min_to_twice_min() {
        assert_eq!(watch_timeout_for(0.0), 300);
        assert_eq!(watch_timeout_for(0.999), 599);
        let t = watch_timeout_seconds();
        assert!((300..600).contains(&t));
    }
}

#[cfg(test)]
mod pager_wiring_tests {
    use super::*;

    #[test]
    fn pager_page_path_appends_limit_and_continue() {
        let o = ListOptions {
            limit: 500,
            continue_token: "a b/c".into(),
            ..Default::default()
        };
        assert_eq!(
            page_path("/api/v1/pods", &o),
            "/api/v1/pods?limit=500&continue=a%20b%2Fc"
        );
        assert_eq!(
            page_path(
                "/api/v1/pods?labelSelector=a%3Db",
                &ListOptions {
                    limit: 1,
                    ..Default::default()
                }
            ),
            "/api/v1/pods?labelSelector=a%3Db&limit=1"
        );
        assert_eq!(page_path("/x", &ListOptions::default()), "/x");
        assert_eq!(
            page_path(
                "/x",
                &ListOptions {
                    resource_version: "0".into(),
                    limit: 5,
                    ..Default::default()
                }
            ),
            "/x?limit=5&resourceVersion=0"
        );
    }
}

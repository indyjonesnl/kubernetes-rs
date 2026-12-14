//! List+watch reflector with resourceVersion resume and an in-memory store.
//!
//! Upstream: `k8s.io/client-go/tools/cache` (Reflector + ThreadSafeStore),
//! simplified: no DeltaFIFO — a keyed store plus a broadcast event channel.
//!
//! The reflector is generic over a [`ListWatch`] trait so unit tests inject a
//! scripted mock; the production impl ([`ApiListWatch`]) wraps
//! [`ApiClient`] + [`watch_stream`].

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::Duration;

use anyhow::{Context, Result};
use futures::stream::BoxStream;
use futures::StreamExt;
use serde::de::DeserializeOwned;
use tokio::sync::{broadcast, mpsc};

use crate::api_status::{is_expired_error, is_too_large_resource_version, is_too_many_requests};
use crate::http::{ApiClient, GetError, KubernetesList};
use crate::index::{IndexFunc, IndexedStore};
use crate::pager::{ListOptions, ListPage, ListPager};
use crate::watch::{watch_stream, WatchEvent};

/// `wait.NewExponentialBackoffManager(800*time.Millisecond, 30*time.Second,
/// 2*time.Minute, 2.0, 1.0, ...)` (reflector.go:282).
const WATCH_BACKOFF_INITIAL: Duration = Duration::from_millis(800);
const WATCH_BACKOFF_MAX: Duration = Duration::from_secs(30);
const WATCH_BACKOFF_RESET: Duration = Duration::from_secs(120);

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
fn is_watch_error_retriable(err: &anyhow::Error) -> bool {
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

pub struct Reflector<T, K: Fn(&T) -> String> {
    lw: Arc<dyn ListWatch<T>>,
    key_fn: K,
    store: Arc<IndexedStore<T>>,
    tx: broadcast::Sender<StoreEvent<T>>,
    last_rv: RwLock<Option<String>>,
    /// Set once the initial list has populated the store
    /// (`sharedIndexInformer.HasSynced`).
    synced: AtomicBool,
    /// `lastSyncResourceVersion`: the rv of the last list or watch event. Not
    /// cleared by a re-list, unlike `last_rv` (which gates whether to list).
    last_sync_rv: RwLock<String>,
    /// `isLastSyncResourceVersionUnavailable`.
    last_sync_rv_unavailable: AtomicBool,
    /// `paginatedResult`: the initial RV="0" list came back paginated.
    paginated_result: AtomicBool,
    /// `SetTransform` (shared_informer.go:513): applied to every listed and
    /// watched object before it reaches the store and subscribers.
    transform: Option<Transform<T>>,
    /// `backoffManager` state for 429 / connection-refused watches: the next
    /// delay and `lastBackoffStart` (`exponentialBackoffManagerImpl`,
    /// wait/backoff.go:390).
    backoff: RwLock<(Duration, tokio::time::Instant)>,
    /// Emit the first list as `Added` events (an informer's `OnAdd`s). Off by
    /// default: existing consumers build their state from the store after
    /// `wait_for_cache_sync` and would count those objects twice.
    announce_initial_list: AtomicBool,
    /// Tracked registrations made before the first list completed; they get
    /// the initial list regardless of `announce_initial_list`.
    initial_sinks: Mutex<Vec<InitialListSink<T>>>,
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
    T: Clone + Send + Sync + 'static,
    K: Fn(&T) -> String,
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
        Self {
            lw,
            key_fn,
            store: Arc::new(IndexedStore::new(indexers)),
            tx,
            last_rv: RwLock::new(None),
            synced: AtomicBool::new(false),
            last_sync_rv: RwLock::new(String::new()),
            last_sync_rv_unavailable: AtomicBool::new(false),
            paginated_result: AtomicBool::new(false),
            transform: None,
            backoff: RwLock::new((WATCH_BACKOFF_INITIAL, tokio::time::Instant::now())),
            announce_initial_list: AtomicBool::new(false),
            initial_sinks: Mutex::new(Vec::new()),
        }
    }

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
        self.transform = Some(Arc::new(f));
        self
    }

    /// Returns the key (computed from the untransformed object, as upstream)
    /// and the transformed object.
    fn apply_transform(&self, obj: T) -> Result<(String, T)> {
        let key = (self.key_fn)(&obj);
        match &self.transform {
            Some(f) => Ok((key, f(obj).context("reflector transform")?)),
            None => Ok((key, obj)),
        }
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
        self.synced.load(Ordering::SeqCst)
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
            if !self.has_synced() {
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

    /// One list (only when no resourceVersion is held yet) + one watch
    /// session, applying every event to the store **as it streams in**. Returns
    /// when the watch stream ends (server timeout / disconnect); the caller's
    /// `run` loop reconnects. An error mid-stream (e.g. the api-server's
    /// `Expired` envelope) propagates so `run` can decide to re-list.
    pub async fn sync_once(&self) -> Result<()> {
        if self.last_rv.read().unwrap().is_none() {
            let (items, rv) = self.list().await.context("reflector list")?;
            self.replace(items).context("reflector sync list")?;
            self.set_last_sync_resource_version(&rv);
            *self.last_rv.write().unwrap() = Some(rv);
            self.synced.store(true, Ordering::SeqCst);
            // Registrations from here on replay from the store.
            self.initial_sinks.lock().unwrap().clear();
        }

        // reflector.go watch() (:500-590): re-watch from `LastSyncResourceVersion`
        // after a 429 (establish or ERROR event) or a refused connection, with
        // `backoffManager` (800ms..30s, factor 2), without re-listing.
        loop {
            let start = tokio::time::Instant::now();
            let rv = Some(self.last_sync_resource_version());
            let mut stream = match self.lw.watch(rv).await {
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

    /// `wait.NewExponentialBackoffManager(800ms, 30s, 2m, 2.0, 1.0)`
    /// (reflector.go:282), without jitter. `getNextBackoff`
    /// (wait/backoff.go:390-397): a `Backoff()` more than the 2m reset
    /// duration after the previous one starts again from the initial 800ms.
    async fn watch_backoff(&self) {
        let d = {
            let mut b = self.backoff.write().unwrap();
            let now = tokio::time::Instant::now();
            if now.duration_since(b.1) > WATCH_BACKOFF_RESET {
                b.0 = WATCH_BACKOFF_INITIAL;
            }
            b.1 = now;
            let cur = b.0;
            b.0 = (cur * 2).min(WATCH_BACKOFF_MAX);
            cur
        };
        tokio::time::sleep(d).await;
    }

    /// `DeltaFIFO.Replace` + `processDeltas` (delta_fifo.go:555-630,
    /// controller.go:581-613): `OnAdd` for a new key, `OnUpdate` for a known
    /// one, `OnDelete(DeletedFinalStateUnknown)` for a known key missing from
    /// the list (sorted by key; client-go iterates a map, unordered).
    ///
    /// Every item is transformed first (`queueActionInternalLocked`), so a
    /// transform failure leaves the store untouched and notifies nobody
    /// (`Replace` returns the error).
    fn replace(&self, items: Vec<T>) -> Result<()> {
        let items = items
            .into_iter()
            .map(|item| self.apply_transform(item))
            .collect::<Result<Vec<_>>>()?;
        // One write lock for the whole replacement (thread_safe_store.go
        // `Replace`): readers never observe a partially applied list.
        let (changes, gone) = self.store.replace_with_diff(items);
        let mut events = Vec::with_capacity(changes.len() + gone.len());
        for (item, old) in changes {
            events.push(match old {
                Some(old) => StoreEvent::Modified {
                    old: Some(old),
                    new: item,
                },
                None => StoreEvent::Added(item),
            });
        }
        for (key, obj) in gone {
            events.push(StoreEvent::DeletedFinalStateUnknown {
                key,
                obj: Some(obj),
            });
        }
        if !self.synced.load(Ordering::SeqCst) {
            // The initial list: `isInInitialList` adds go to tracked
            // registrations (`processorListener.add` starts the tracker).
            let mut sinks = self.initial_sinks.lock().unwrap();
            for sink in sinks.drain(..) {
                let Some(tracker) = sink.tracker.upgrade() else {
                    continue;
                };
                for e in &events {
                    tracker.start();
                    let _ = sink.tx.send(e.clone());
                }
            }
            if !self.announce_initial_list.load(Ordering::SeqCst) {
                return Ok(());
            }
        }
        for e in events {
            let _ = self.tx.send(e);
        }
        Ok(())
    }

    /// `handleWatch` -> `DeltaFIFO.Add/Update/Delete` -> `processDeltas`
    /// (reflector.go:954-975, delta_fifo.go:340-420, controller.go:581-613):
    /// the handler is told `OnAdd` or `OnUpdate` by whether the key is already
    /// known, NOT by the event type, and a delete of an unknown key is dropped
    /// (`DeltaFIFO.Delete`: neither in the queue nor in `knownObjects`).
    ///
    /// The object is transformed first (Deleted included); a failure is
    /// returned and nothing is stored or emitted.
    fn apply_watch_event(&self, event: WatchEvent<T>) -> Result<()> {
        match event {
            WatchEvent::Added(o) | WatchEvent::Modified(o) => {
                let (key, obj) = self.apply_transform(o)?;
                let old = self.store.insert(&key, obj.clone());
                let _ = self.tx.send(match old {
                    Some(old) => StoreEvent::Modified {
                        old: Some(old),
                        new: obj,
                    },
                    None => StoreEvent::Added(obj),
                });
            }
            WatchEvent::Deleted(o) => {
                let (key, obj) = self.apply_transform(o)?;
                let known = self.store.remove(&key).is_some();
                if known {
                    let _ = self.tx.send(StoreEvent::Deleted(obj));
                }
            }
            // Bookmark: rv progress only, no store change, no emit.
            WatchEvent::Bookmark(_) | WatchEvent::BookmarkResourceVersion(_) => {}
        }
        Ok(())
    }

    /// Forget the held watch rv so the next [`Reflector::sync_once`] lists
    /// again (what `run` does after any error). The last sync rv is kept: the
    /// relist uses it (`relistResourceVersion`).
    pub fn reset_for_relist(&self) {
        *self.last_rv.write().unwrap() = None;
    }

    /// Run forever: list+watch with exponential backoff (1s → 30s, reset on
    /// success). ANY error clears the held rv so the next cycle RE-LISTS, which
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
        let mut backoff = Duration::from_secs(1);
        loop {
            match self.sync_once().await {
                Ok(()) => {
                    backoff = Duration::from_secs(1);
                }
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
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(30));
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

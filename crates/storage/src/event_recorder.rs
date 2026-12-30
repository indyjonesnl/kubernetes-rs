//! A unified event recorder shared by every component that emits Kubernetes
//! events (controller-manager, scheduler, kubelet).
//!
//! Before this existed, each component wrote `Event` objects straight to storage
//! with its own ad-hoc de-duplication. That meant the spam-filter and
//! aggregation stages of [`EventCorrelator`] (ported in
//! `crates/common/src/event_correlator.rs`) were never exercised at emit time —
//! only the count/de-dup branch was.
//!
//! [`EventRecorder`] routes every emission through the correlator before it
//! touches storage, mirroring upstream's `recordToSink`:
//!
//! 1. **Correlate** — run the event through spam-filter → aggregate → count.
//!    If the spam-filter trips, the event is dropped (`skip`).
//! 2. **Persist** — `recordEvent`: create an `Event`, or for a repeat the
//!    correlator saw, patch `count` / `lastTimestamp` / `message` (creating it
//!    again when it is gone). The count is the correlator's.
//!
//! That is the `tools/record` recorder ([`EventRecorder::event`]).
//! [`EventRecorder::event_with_details`] is the `tools/events` one, ported in
//! `crates/common/src/events_broadcaster.rs`.

use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

use kubernetes_rs_common::event_correlator::{
    CorrelatorEvent, CorrelatorEventSource, CorrelatorEventType, CorrelatorObjectReference,
    EventCorrelator, RealClock,
};
use kubernetes_rs_common::events_broadcaster::{
    generate_event_name, make_event, EventBroadcaster, EventSink, SinkError,
};
use kubernetes_rs_common::resources::{Event, EventSource, EventType, ObjectReference};
use kubernetes_rs_common::{Error, Result};

use crate::Storage;

/// `--event-ttl`'s default, 1h (`pkg/controlplane/apiserver/options/options.go:129`,
/// `EventTTL: 1 * time.Hour`), in seconds. Single source for the API server's
/// event store and for in-process recorders.
pub const DEFAULT_EVENT_TTL_SECONDS: u64 = 3600;

/// `maxQueuedEvents` (client-go `tools/record/event.go:43`).
const MAX_QUEUED_EVENTS: usize = 1000;
/// `maxTriesPerEvent` (tools/record/event.go).
const MAX_TRIES_PER_EVENT: u32 = 12;
/// `defaultSleepDuration`: the delay between two tries.
const DEFAULT_SLEEP_DURATION: Duration = Duration::from_secs(10);

/// An event on its way to the sink, made by the caller of
/// [`EventRecorder::queue_event`].
struct QueuedEvent {
    annotations: HashMap<String, String>,
    involved: ObjectReference,
    source: EventSource,
    event_type: EventType,
    event: CorrelatorEvent,
}

/// An `EventCorrelateResult` that was not skipped: the event and, for a
/// repeat, its patch.
type Correlated = (CorrelatorEvent, Option<serde_json::Value>);

/// `recordEvent`'s error switch (tools/record/event.go). Every answer of a
/// server (`*errors.StatusError`, a 409 included) is final; a request that did
/// not reach it, or an answer that could not be decoded
/// (`*errors.UnexpectedObjectError`), is tried again. A direct backend's
/// `Storage` error is the former.
fn is_retryable(err: &Error) -> bool {
    matches!(
        err,
        Error::Storage(_) | Error::Network(_) | Error::Serialization(_)
    )
}

/// The `--event-ttl` in force for this process, in seconds.
///
/// Upstream threads one server-side value into the event store once
/// (`pkg/controlplane/apiserver/config.go:299` `EventTTL:                opts.EventTTL,`
/// -> `pkg/controlplane/apiserver/apis.go:51` `EventTTL:                    c.Extra.EventTTL,`
/// -> `pkg/controlplane/instance.go:434` `eventsrest.RESTStorageProvider{TTL: c.ControlPlane.EventTTL},`
/// -> `pkg/registry/core/event/storage/storage.go:42-44`
/// `TTLFunc: func(runtime.Object, uint64, bool) (uint64, error) { return ttl, nil }`),
/// so every event writer is governed by it. In-process recorders (controller-manager,
/// kubelet, scheduler, api-server bootstrap/repair) write storage directly and are
/// constructed in ~20 places across crates; the all-in-one binary is one process with
/// one `--event-ttl`, so it is held here once and [`EventRecorder::new`] reads it.
/// Standalone components keep the upstream default (they have no server-side source).
/// Deliberate deviation from upstream's plumbing; the semantics (one TTL for all
/// event writes) are the same.
static PROCESS_EVENT_TTL: AtomicU64 = AtomicU64::new(DEFAULT_EVENT_TTL_SECONDS);

/// Set the process-wide event TTL in seconds (`0` = no expiry). Call before
/// constructing recorders; the all-in-one binary calls it with `--event-ttl`.
pub fn set_process_event_ttl(seconds: u64) {
    PROCESS_EVENT_TTL.store(seconds, Ordering::Relaxed);
}

/// The process-wide event TTL in seconds.
pub fn process_event_ttl() -> u64 {
    PROCESS_EVENT_TTL.load(Ordering::Relaxed)
}

/// Records Kubernetes events on behalf of a component, routing each emission
/// through a shared [`EventCorrelator`] before writing to `storage`.
///
/// Optional `events.k8s.io/v1` metadata stamped on a freshly created event:
/// the `action` argument of client-go's `EventRecorder.Eventf`, and the
/// recorder's `reportingController` / `reportingInstance`
/// (`recorderImpl.makeEvent`, client-go/tools/events/event_recorder.go).
#[derive(Debug, Clone, Default)]
pub struct EventDetails {
    pub action: Option<String>,
    pub reporting_component: Option<String>,
    pub reporting_instance: Option<String>,
    /// A secondary object of the action (`Eventf(regarding, related, ..)`).
    pub related: Option<ObjectReference>,
}

/// The `tools/events` sink over storage: the stored object is the core Event
/// both APIs serve.
struct StorageSink<S: ?Sized> {
    storage: Arc<S>,
    event_ttl: u64,
}

fn event_key(event: &Event) -> String {
    format!(
        "/registry/events/{}/{}",
        event.metadata.namespace.as_deref().unwrap_or("default"),
        event.metadata.name
    )
}

fn sink_error(err: Error) -> SinkError {
    match err {
        Error::NotFound(_) => SinkError::NotFound,
        Error::AlreadyExists(_) => SinkError::AlreadyExists,
        Error::InvalidResource(_) | Error::Invalid(_) | Error::Forbidden(_) | Error::Status(_) => {
            SinkError::Final(err.to_string())
        }
        _ => SinkError::Retry(err.to_string()),
    }
}

#[async_trait]
impl<S: Storage + ?Sized + 'static> EventSink for StorageSink<S> {
    async fn create(&self, event: &Event) -> std::result::Result<(), SinkError> {
        self.storage
            .create_with_ttl(&event_key(event), event, self.event_ttl)
            .await
            .map(drop)
            .map_err(|e| match sink_error(e) {
                // The namespace is gone: nothing to create in.
                SinkError::NotFound => SinkError::Final("namespace not found".to_string()),
                e => e,
            })
    }

    async fn patch_series(&self, event: &Event) -> std::result::Result<(), SinkError> {
        let key = event_key(event);
        let mut stored: Event = self.storage.get(&key).await.map_err(sink_error)?;
        stored.series = event.series.clone();
        self.storage
            .update_with_ttl(&key, &stored, self.event_ttl)
            .await
            .map(drop)
            .map_err(sink_error)
    }
}

/// Cheap to `clone` for sharing across tasks — the correlator state lives behind
/// an `Arc<Mutex<..>>` so all clones share one spam-filter / aggregation
/// timeline (matching upstream where one broadcaster fronts one correlator).
pub struct EventRecorder<S: Storage + ?Sized> {
    storage: Arc<S>,
    /// The correlator is locked only for the synchronous `event_correlate`
    /// call; the guard is always dropped before any `await`, so no storage I/O
    /// ever happens while holding it.
    correlator: Arc<Mutex<EventCorrelator<RealClock>>>,
    /// Seconds an event lives after each write; `0` = no expiry.
    event_ttl: u64,
    /// The `tools/events` broadcaster behind [`Self::event_with_details`],
    /// built on first use: only its writer tasks need `S: 'static`.
    events: Arc<OnceLock<Arc<EventBroadcaster<StorageSink<S>>>>>,
    /// The `tools/record` queue behind [`Self::queue_event`]; its sink task
    /// starts with the first event.
    queue: Arc<OnceLock<mpsc::Sender<QueuedEvent>>>,
    /// Set by [`Self::queued`]: every event goes through the queue. A function
    /// pointer, so that only the constructor needs `S: 'static`.
    enqueue: Option<fn(&Self, QueuedEvent)>,
}

impl<S: Storage + ?Sized> Clone for EventRecorder<S> {
    fn clone(&self) -> Self {
        Self {
            storage: Arc::clone(&self.storage),
            correlator: Arc::clone(&self.correlator),
            event_ttl: self.event_ttl,
            events: Arc::clone(&self.events),
            queue: Arc::clone(&self.queue),
            enqueue: self.enqueue,
        }
    }
}

impl<S: Storage + ?Sized> EventRecorder<S> {
    /// Build a recorder backed by `storage` with the upstream-default
    /// correlator (burst 25, qps 1/300, aggregate after 10 in 600s).
    pub fn new(storage: Arc<S>) -> Self {
        Self {
            storage,
            correlator: Arc::new(Mutex::new(EventCorrelator::new(RealClock))),
            event_ttl: process_event_ttl(),
            events: Arc::default(),
            queue: Arc::default(),
            enqueue: None,
        }
    }

    /// Upstream recorders hand events to the API server (client-go
    /// `tools/record/event.go` `recordToSink` -> `sink.Create` / `sink.Patch`),
    /// whose event store applies `--event-ttl` to every write
    /// (`pkg/registry/core/event/storage/storage.go:42-44`). In-process
    /// recorders write storage directly, so they apply the same TTL here.
    ///
    /// Override the event TTL in seconds (`--event-ttl`); `0` disables expiry.
    pub fn with_event_ttl(mut self, seconds: u64) -> Self {
        self.event_ttl = seconds;
        self.events = Arc::default();
        self.queue = Arc::default();
        self
    }

    /// Emit an event about `involved` from `source`.
    ///
    /// Returns `Ok(())` both when the event is persisted and when the
    /// spam-filter drops it — a dropped event is normal back-pressure, not an
    /// error. Storage failures propagate.
    pub async fn event(
        &self,
        involved: &ObjectReference,
        source: &EventSource,
        event_type: EventType,
        reason: &str,
        message: &str,
    ) -> Result<()> {
        self.record(
            involved,
            source,
            event_type,
            reason,
            message,
            HashMap::new(),
        )
        .await
    }

    /// [`Self::event`] with annotations on the created event: client-go's
    /// `AnnotatedEventf` (tools/record/event.go). The aggregate that replaces
    /// a flood of similar events carries none (`EventAggregate`,
    /// tools/record/events_cache.go).
    pub async fn annotated_event(
        &self,
        involved: &ObjectReference,
        source: &EventSource,
        event_type: EventType,
        reason: &str,
        message: &str,
        annotations: HashMap<String, String>,
    ) -> Result<()> {
        self.record(involved, source, event_type, reason, message, annotations)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn record(
        &self,
        involved: &ObjectReference,
        source: &EventSource,
        event_type: EventType,
        reason: &str,
        message: &str,
        annotations: HashMap<String, String>,
    ) -> Result<()> {
        if !is_valid_event_type(&event_type) {
            return Ok(());
        }
        let event = build_correlator_event(involved, source, &event_type, reason, message);
        if let Some(enqueue) = self.enqueue {
            enqueue(
                self,
                QueuedEvent {
                    involved: involved.clone(),
                    source: source.clone(),
                    event_type,
                    event,
                    annotations,
                },
            );
            return Ok(());
        }
        self.record_once(involved, source, event_type, event, annotations)
            .await
    }

    /// Correlate, then persist once, returning the error to the caller.
    async fn record_once(
        &self,
        involved: &ObjectReference,
        source: &EventSource,
        event_type: EventType,
        event: CorrelatorEvent,
        annotations: HashMap<String, String>,
    ) -> Result<()> {
        let Some(correlated) = self.correlate(&event) else {
            return Ok(());
        };

        // A rewritten message means this is the aggregate, a new object.
        let annotations = if correlated.0.message == event.message {
            annotations
        } else {
            HashMap::new()
        };

        self.record_event(involved, source, event_type, &correlated, annotations)
            .await
    }

    /// `EventCorrelate`; `None` when the spam filter drops the event, silently,
    /// as upstream does. The correlated event carries the (possibly
    /// aggregate-rewritten) message; with it comes the patch for a repeat.
    fn correlate(&self, event: &CorrelatorEvent) -> Option<Correlated> {
        // Lock only for the synchronous correlate call; drop before any await.
        let result = self
            .correlator
            .lock()
            .expect("event correlator mutex poisoned")
            .event_correlate(event);
        if result.skip {
            return None;
        }
        let event = result
            .event
            .expect("a non-skipped correlation always yields an event");
        let patch = result.patch.and_then(|p| serde_json::from_slice(&p).ok());
        Some((event, patch))
    }

    /// `recordToSink` (tools/record/event.go): correlate once, then try to
    /// write up to `maxTriesPerEvent` times. Only the sink task of
    /// [`Self::queue_event`] runs this, so nobody waits for the retries. It
    /// ends with the runtime, as upstream's does with its context.
    async fn record_to_sink(
        &self,
        involved: &ObjectReference,
        source: &EventSource,
        event_type: EventType,
        event: CorrelatorEvent,
        annotations: HashMap<String, String>,
    ) {
        let Some(correlated) = self.correlate(&event) else {
            return;
        };
        // A rewritten message means this is the aggregate, a new object.
        let annotations = if correlated.0.message == event.message {
            annotations
        } else {
            HashMap::new()
        };
        let what = format!(
            "{} {}/{}",
            correlated.0.reason, correlated.0.namespace, correlated.0.involved_object.name
        );
        let mut tries = 0;
        loop {
            let Err(e) = self
                .record_event(
                    involved,
                    source,
                    event_type.clone(),
                    &correlated,
                    annotations.clone(),
                )
                .await
            else {
                return;
            };
            if !is_retryable(&e) {
                // `IsAlreadyExists` is expected, the rest is not.
                if matches!(e, Error::AlreadyExists(_)) {
                    tracing::debug!("Server rejected event (will not retry!): {what}: {e}");
                } else {
                    tracing::error!("Server rejected event (will not retry!): {what}: {e}");
                }
                return;
            }
            tracing::error!("Unable to write event (may retry after sleeping): {what}: {e}");
            tries += 1;
            if tries >= MAX_TRIES_PER_EVENT {
                tracing::error!("Unable to write event (retry limit exceeded!): {what}");
                return;
            }
            // Randomize the first sleep so that various clients won't all be
            // synced up if the master goes down.
            let delay = if tries == 1 {
                DEFAULT_SLEEP_DURATION.mul_f64(rand::random::<f64>())
            } else {
                DEFAULT_SLEEP_DURATION
            };
            tokio::time::sleep(delay).await;
        }
    }

    /// `recordEvent` (tools/record/event.go), one attempt: `Patch` when the
    /// correlator saw this event before (`Count > 1`), `Create` when it did
    /// not or when the patched event no longer exists (`IsKeyNotFoundError`).
    /// The count is the correlator's, so a retry of a write whose answer was
    /// lost does not count twice.
    async fn record_event(
        &self,
        involved: &ObjectReference,
        source: &EventSource,
        event_type: EventType,
        (correlated, patch): &Correlated,
        annotations: HashMap<String, String>,
    ) -> Result<()> {
        let namespace = involved.namespace.as_deref().unwrap_or("default");
        // The correlator's name is shared only by isomorphic events
        // (`getEventKey`) or by one aggregate.
        let key = format!("/registry/events/{}/{}", namespace, correlated.name);
        let patched = match patch {
            Some(patch) if correlated.count > 1 => {
                match self
                    .storage
                    .patch_strategic_merge_with_ttl::<Event>(&key, patch, self.event_ttl)
                    .await
                {
                    Ok(event) => Some(event),
                    Err(Error::NotFound(_)) => None,
                    Err(e) => return Err(e),
                }
            }
            _ => None,
        };
        let stored = match patched {
            Some(event) => event,
            None => {
                let mut event = stored_event(involved, source, event_type, correlated);
                event.metadata.annotations = Some(annotations).filter(|a| !a.is_empty());
                self.storage
                    .create_with_ttl(&key, &event, self.event_ttl)
                    .await?
            }
        };
        // `eventCorrelator.UpdateState(newEvent)`
        self.correlator
            .lock()
            .expect("event correlator mutex poisoned")
            .update_state(&CorrelatorEvent {
                name: stored.metadata.name,
                resource_version: stored.metadata.resource_version.unwrap_or_default(),
                count: stored.count,
                first_timestamp: stored.first_timestamp.unwrap_or(correlated.first_timestamp),
                ..correlated.clone()
            });
        Ok(())
    }
}

impl<S: Storage + ?Sized + 'static> EventRecorder<S> {
    /// Make [`Self::event`] and [`Self::annotated_event`] queue as
    /// [`Self::queue_event`] does, and return at once: client-go's
    /// `tools/record` recorder never writes on the caller's task
    /// (`Eventf`, `AnnotatedEventf`, tools/record/event.go).
    #[must_use]
    pub fn queued(mut self) -> Self {
        self.enqueue = Some(Self::enqueue);
        self
    }

    /// [`Self::event`] as client-go's `tools/record` recorder does it
    /// (`recorderImpl.generateEvent`): the event is made now and queued, and
    /// the caller never waits for the API server. A full queue drops it
    /// (`ActionOrDrop`). Events queued through clones are written in order by
    /// one sink task, which retries as `recordToSink` does. While it does,
    /// `maxQueuedEvents` more can wait: upstream's `incoming` channel is
    /// drained into one watcher channel of that size.
    pub fn queue_event(
        &self,
        involved: &ObjectReference,
        source: &EventSource,
        event_type: EventType,
        reason: &str,
        message: &str,
    ) {
        if !is_valid_event_type(&event_type) {
            return;
        }
        self.enqueue(QueuedEvent {
            event: build_correlator_event(involved, source, &event_type, reason, message),
            involved: involved.clone(),
            source: source.clone(),
            event_type,
            annotations: HashMap::new(),
        });
    }

    /// Hand `queued` to the sink task, starting it with the first event.
    fn enqueue(&self, queued: QueuedEvent) {
        let queue = self.queue.get_or_init(|| {
            let (tx, mut rx) = mpsc::channel::<QueuedEvent>(MAX_QUEUED_EVENTS);
            // Its own `queue` cell: holding this one would keep the channel
            // open for ever.
            let sink = Self {
                queue: Arc::default(),
                ..self.clone()
            };
            tokio::spawn(async move {
                while let Some(q) = rx.recv().await {
                    sink.record_to_sink(
                        &q.involved,
                        &q.source,
                        q.event_type,
                        q.event,
                        q.annotations,
                    )
                    .await;
                }
            });
            tx
        });
        if let Err(e) = queue.try_send(queued) {
            let reason = e.into_inner().event.reason;
            tracing::error!("Unable to record event: too many queued events, dropped {reason}");
        }
    }

    /// client-go `tools/events` `Eventf(regarding, related, type, reason,
    /// action, note)`: no spam filter or aggregation, repeats form a series.
    /// The event is written in the background, as upstream's recorder does;
    /// the receiver resolves after the first attempt, for callers that must
    /// see it.
    pub fn event_with_details(
        &self,
        regarding: &ObjectReference,
        event_type: EventType,
        reason: &str,
        note: &str,
        details: &EventDetails,
    ) -> oneshot::Receiver<()> {
        let event = make_event(
            regarding.clone(),
            details.related.clone(),
            event_type,
            reason,
            details.action.as_deref(),
            note,
            details.reporting_component.as_deref(),
            details.reporting_instance.as_deref(),
        );
        let events = self.events.get_or_init(|| {
            EventBroadcaster::new(StorageSink {
                storage: Arc::clone(&self.storage),
                event_ttl: self.event_ttl,
            })
        });
        events.record(event)
    }
}

/// `ValidateEventType` (tools/record/util): `generateEvent` logs and drops
/// any other type.
fn is_valid_event_type(event_type: &EventType) -> bool {
    let valid = matches!(event_type, EventType::Normal | EventType::Warning);
    if !valid {
        tracing::error!("Unsupported event type: {event_type:?}");
    }
    valid
}

/// The object a correlated event is first stored as.
fn stored_event(
    involved: &ObjectReference,
    source: &EventSource,
    event_type: EventType,
    correlated: &CorrelatorEvent,
) -> Event {
    let mut event = Event::new(
        correlated.name.clone(),
        involved
            .namespace
            .as_deref()
            .unwrap_or("default")
            .to_string(),
        involved.clone(),
        correlated.reason.clone(),
        correlated.message.clone(),
        event_type,
    );
    event.source = source.clone();
    // `recorderImpl.generateEvent`
    event.reporting_component = Some(source.component.clone()).filter(|c| !c.is_empty());
    event.reporting_instance = source.host.clone().filter(|h| !h.is_empty());
    event.count = correlated.count.max(1);
    event.first_timestamp = Some(correlated.first_timestamp);
    event.last_timestamp = Some(correlated.last_timestamp);
    event
}

/// Translate the wire `(involved, source, type, reason, message)` tuple into the
/// correlator's minimal event model.
fn build_correlator_event(
    involved: &ObjectReference,
    source: &EventSource,
    event_type: &EventType,
    reason: &str,
    message: &str,
) -> CorrelatorEvent {
    let now = chrono::Utc::now();
    CorrelatorEvent {
        // `recorderImpl.makeEvent` names every new event; `eventObserve`
        // replaces the name with the earlier one for an isomorphic event.
        name: generate_event_name(
            involved.name.as_deref().unwrap_or_default(),
            now.timestamp_nanos_opt().unwrap_or_default(),
        ),
        namespace: involved.namespace.clone().unwrap_or_default(),
        resource_version: String::new(),
        reason: reason.to_string(),
        message: message.to_string(),
        involved_object: CorrelatorObjectReference {
            kind: involved.kind.clone().unwrap_or_default(),
            namespace: involved.namespace.clone().unwrap_or_default(),
            name: involved.name.clone().unwrap_or_default(),
            field_path: involved.field_path.clone().unwrap_or_default(),
            uid: involved.uid.clone().unwrap_or_default(),
            api_version: involved.api_version.clone().unwrap_or_default(),
        },
        source: CorrelatorEventSource {
            component: source.component.clone(),
            host: source.host.clone().unwrap_or_default(),
        },
        event_type: match event_type {
            // Recorders always name a type.
            EventType::Normal | EventType::Unset | EventType::Other(_) => {
                CorrelatorEventType::Normal
            }
            EventType::Warning => CorrelatorEventType::Warning,
        },
        reporting_controller: source.component.clone(),
        reporting_instance: source.host.clone().unwrap_or_default(),
        count: 1,
        first_timestamp: now,
        last_timestamp: now,
    }
}

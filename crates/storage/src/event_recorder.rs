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
//! 2. **Persist** — for a new event create an `Event`; for a recurrence of an
//!    isomorphic one bump `count` / `lastTimestamp` / `series` on the stored
//!    object.
//!
//! Storage remains the authority on `count` (it is read back and bumped), so a
//! process restart — which empties the correlator's in-memory logger cache —
//! never regresses a stored count. The correlator contributes the two behaviours
//! storage alone cannot: dropping flooding events (`skip`) and rewriting an
//! over-threshold message to the aggregate "(combined from similar events)"
//! form.
//!
//! That is the `tools/record` recorder ([`EventRecorder::event`]).
//! [`EventRecorder::event_with_details`] is the `tools/events` one, ported in
//! `crates/common/src/events_broadcaster.rs`.

use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use tokio::sync::oneshot;

use kubernetes_rs_common::event_correlator::{
    CorrelatorEvent, CorrelatorEventSource, CorrelatorEventType, CorrelatorObjectReference,
    EventCorrelator, RealClock,
};
use kubernetes_rs_common::events_broadcaster::{
    generate_event_name, make_event, EventBroadcaster, EventSink, SinkError,
};
use kubernetes_rs_common::resources::{
    Event, EventSeries, EventSource, EventType, ObjectReference,
};
use kubernetes_rs_common::{Error, Result};

use crate::Storage;

/// `--event-ttl`'s default, 1h (`pkg/controlplane/apiserver/options/options.go:129`,
/// `EventTTL: 1 * time.Hour`), in seconds. Single source for the API server's
/// event store and for in-process recorders.
pub const DEFAULT_EVENT_TTL_SECONDS: u64 = 3600;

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
        Error::InvalidResource(_) | Error::Invalid(_) | Error::Forbidden(_) => {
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
}

impl<S: Storage + ?Sized> Clone for EventRecorder<S> {
    fn clone(&self) -> Self {
        Self {
            storage: Arc::clone(&self.storage),
            correlator: Arc::clone(&self.correlator),
            event_ttl: self.event_ttl,
            events: Arc::clone(&self.events),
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
        let correlator_event =
            build_correlator_event(involved, source, &event_type, reason, message);

        // Lock only for the synchronous correlate call; drop before any await.
        let result = {
            let mut correlator = self
                .correlator
                .lock()
                .expect("event correlator mutex poisoned");
            correlator.event_correlate(&correlator_event)
        };

        if result.skip {
            // Spam-filter back-pressure: drop silently, as upstream does.
            return Ok(());
        }

        // The correlated event carries the (possibly aggregate-rewritten)
        // reason + message. `reason` is never rewritten by aggregation, but
        // `message` may collapse to the "(combined from similar events)" form
        // once the per-reason flood crosses the aggregation threshold.
        let correlated = result
            .event
            .expect("a non-skipped correlation always yields an event");

        // A rewritten message means this is the aggregate, a new object.
        let annotations = if correlated.message == message {
            annotations
        } else {
            HashMap::new()
        };

        self.persist(involved, source, event_type, &correlated, annotations)
            .await
    }

    /// Create a fresh `Event`, or bump the existing one of the same name.
    async fn persist(
        &self,
        involved: &ObjectReference,
        source: &EventSource,
        event_type: EventType,
        correlated: &CorrelatorEvent,
        annotations: HashMap<String, String>,
    ) -> Result<()> {
        let namespace = involved.namespace.as_deref().unwrap_or("default");
        // The correlator's name is shared only by isomorphic events
        // (`getEventKey`: object including fieldPath, type, reason, message) or
        // by one aggregate.
        let name = correlated.name.clone();
        let key = format!("/registry/events/{}/{}", namespace, name);

        if let Ok(mut existing) = self.storage.get::<Event>(&key).await {
            // Recurrence: bump count. Storage is the authority, so we take
            // `max(stored + 1, correlator_count)` — this never regresses a
            // count the correlator's freshly-restarted logger has forgotten.
            let now = correlated.last_timestamp;
            let bumped = existing.count.saturating_add(1).max(correlated.count);
            existing.count = bumped;
            existing.last_timestamp = Some(now);
            existing.message = correlated.message.clone();
            existing.series = Some(EventSeries {
                count: bumped,
                last_observed_time: now,
            });
            self.storage
                .update_with_ttl(&key, &existing, self.event_ttl)
                .await?;
            return Ok(());
        }

        // First occurrence: create.
        let mut event = Event::new(
            name,
            namespace.to_string(),
            involved.clone(),
            correlated.reason.clone(),
            correlated.message.clone(),
            event_type,
        );
        event.metadata.annotations = Some(annotations).filter(|a| !a.is_empty());
        event.source = source.clone();
        event.count = correlated.count.max(1);
        event.first_timestamp = Some(correlated.first_timestamp);
        event.last_timestamp = Some(correlated.last_timestamp);
        self.storage
            .create_with_ttl(&key, &event, self.event_ttl)
            .await?;
        Ok(())
    }
}

impl<S: Storage + ?Sized + 'static> EventRecorder<S> {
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

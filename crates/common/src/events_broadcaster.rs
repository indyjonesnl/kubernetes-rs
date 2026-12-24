//! Port of client-go `tools/events` (release-1.35,
//! staging/src/k8s.io/client-go/tools/events/event_broadcaster.go and
//! event_recorder.go): the `events.k8s.io/v1` recorder of kube-scheduler and
//! kube-proxy. Unlike the `tools/record` correlator there is no spam filter and
//! no aggregation: isomorphic events form a series.

use std::collections::HashMap;
use std::sync::{Arc, Once, Weak};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rand::Rng;
use tokio::sync::{oneshot, Mutex, Semaphore};

use crate::resources::{Event, EventSeries, EventSource, EventType, ObjectReference};

/// `maxTriesPerEvent`.
pub const MAX_TRIES_PER_EVENT: u32 = 12;
/// `finishTime`: a series idle this long is over.
pub const FINISH_TIME: Duration = Duration::from_secs(6 * 60);
/// `refreshTime`: live series are rewritten so the Event outlives its TTL.
pub const REFRESH_TIME: Duration = Duration::from_secs(30 * 60);
/// `maxQueuedEvents`: events beyond this are dropped (`DropIfChannelFull`).
const MAX_QUEUED_EVENTS: usize = 1000;
/// `defaultSleepDuration`.
const DEFAULT_SLEEP_DURATION: Duration = Duration::from_secs(10);

/// Why the sink did not record an event, as `recordEvent` tells them apart.
#[derive(Debug)]
pub enum SinkError {
    /// The Event to patch is gone (`util.IsKeyNotFoundError`).
    NotFound,
    AlreadyExists,
    /// The request cannot be built, or the server answered: do not retry.
    Final(String),
    /// Transport errors and unexpected responses.
    Retry(String),
}

/// `EventSink`: where a broadcaster writes.
#[async_trait]
pub trait EventSink: Send + Sync + 'static {
    async fn create(&self, event: &Event) -> Result<(), SinkError>;
    /// The patch `createPatchBytesForSeries` builds: the series only.
    async fn patch_series(&self, event: &Event) -> Result<(), SinkError>;
}

/// `util.GenerateEventName` (tools/record/util/util.go): a UUID replaces a
/// name that is not a DNS subdomain.
pub fn generate_event_name(ref_name: &str, unix_nano: i64) -> String {
    let name = format!("{ref_name}.{unix_nano:x}");
    if kubernetes_rs_validation_base::metav1::is_dns1123_subdomain(&name).is_empty() {
        name
    } else {
        uuid::Uuid::new_v4().to_string()
    }
}

/// `recorderImpl.makeEvent`.
#[allow(clippy::too_many_arguments)]
pub fn make_event(
    regarding: ObjectReference,
    related: Option<ObjectReference>,
    event_type: EventType,
    reason: &str,
    action: Option<&str>,
    note: &str,
    reporting_controller: Option<&str>,
    reporting_instance: Option<&str>,
) -> Event {
    let now = Utc::now();
    let namespace = regarding
        .namespace
        .clone()
        .filter(|ns| !ns.is_empty())
        .unwrap_or_else(|| "default".to_string());
    let name = generate_event_name(
        regarding.name.as_deref().unwrap_or_default(),
        now.timestamp_nanos_opt().unwrap_or_default(),
    );
    let mut event = Event::new(
        name,
        namespace,
        regarding,
        reason.to_string(),
        note.to_string(),
        event_type,
    );
    // The `deprecated*` fields of events.k8s.io/v1 stay unset.
    event.source = EventSource::default();
    event.count = 0;
    event.first_timestamp = None;
    event.last_timestamp = None;
    event.event_time = Some(now);
    event.related = related;
    event.action = action.map(str::to_string);
    event.reporting_component = reporting_controller.map(str::to_string);
    event.reporting_instance = reporting_instance.map(str::to_string);
    event
}

/// `getKey`: type, action, reason, reportingController, reportingInstance,
/// regarding and related. Go compares plain strings and a zero-value
/// `Related` for a nil one, so absent and empty are the same here.
fn key(event: &Event) -> String {
    fn fields(r: &ObjectReference) -> [&str; 7] {
        [
            &r.kind,
            &r.namespace,
            &r.name,
            &r.uid,
            &r.api_version,
            &r.resource_version,
            &r.field_path,
        ]
        .map(|f| f.as_deref().unwrap_or_default())
    }
    let none = ObjectReference::default();
    serde_json::to_string(&(
        event.event_type.as_str(),
        event.action.as_deref().unwrap_or_default(),
        &event.reason,
        event.reporting_component.as_deref().unwrap_or_default(),
        event.reporting_instance.as_deref().unwrap_or_default(),
        fields(&event.involved_object),
        fields(event.related.as_ref().unwrap_or(&none)),
    ))
    .unwrap_or_default()
}

/// `eventBroadcasterImpl`.
pub struct EventBroadcaster<K> {
    sink: K,
    /// `eventCache`, locked across the writes of `finishSeries` and
    /// `refreshExistingEventSeries` as upstream's `mu`.
    cache: Mutex<HashMap<String, Event>>,
    queue: Arc<Semaphore>,
    sleep_duration: Duration,
    timers: Once,
}

impl<K: EventSink> EventBroadcaster<K> {
    pub fn new(sink: K) -> Arc<Self> {
        Self::with_sleep_duration(sink, DEFAULT_SLEEP_DURATION)
    }

    /// `newBroadcaster`'s `sleepDuration`: the delay between two tries.
    pub fn with_sleep_duration(sink: K, sleep_duration: Duration) -> Arc<Self> {
        Arc::new(Self {
            sink,
            cache: Mutex::default(),
            queue: Arc::new(Semaphore::new(MAX_QUEUED_EVENTS)),
            sleep_duration,
            timers: Once::new(),
        })
    }

    /// `Action` and `recordToSink`. The event is correlated and written in
    /// its own task; the receiver resolves after the first attempt, at once
    /// when nothing is written. It is closed if the queue is full: the event
    /// is then dropped before it reaches the cache.
    pub fn record(self: &Arc<Self>, event: Event) -> oneshot::Receiver<()> {
        self.start_timers();
        let (first_try, done) = oneshot::channel();
        match Arc::clone(&self.queue).try_acquire_owned() {
            Ok(permit) => {
                let this = Arc::clone(self);
                tokio::spawn(async move {
                    // The watcher has received the event, which frees its
                    // place in the channel. `recordToSink`'s goroutines are
                    // not bounded.
                    drop(permit);
                    match this.observe(event, Utc::now()).await {
                        Some(event) => this.attempt_recording(event, first_try).await,
                        None => {
                            let _ = first_try.send(());
                        }
                    }
                });
            }
            Err(_) => tracing::debug!("event queue full, dropping {} event", event.reason),
        }
        done
    }

    /// Update the cache; returns the event to write, if any. A first repeat
    /// starts the series, later ones only count.
    async fn observe(&self, event: Event, now: DateTime<Utc>) -> Option<Event> {
        let mut cache = self.cache.lock().await;
        let key = key(&event);
        let Some(isomorphic) = cache.get_mut(&key) else {
            cache.insert(key, event.clone());
            return Some(event);
        };
        match isomorphic.series.as_mut() {
            Some(series) => {
                series.count += 1;
                series.last_observed_time = now;
                None
            }
            None => {
                isomorphic.series = Some(EventSeries {
                    count: 2,
                    last_observed_time: now,
                });
                Some(isomorphic.clone())
            }
        }
    }

    async fn attempt_recording(&self, mut event: Event, first_try: oneshot::Sender<()>) {
        let mut first_try = Some(first_try);
        for tries in 1..=MAX_TRIES_PER_EVENT {
            let retry = self.record_event(&mut event).await;
            if let Some(done) = first_try.take() {
                let _ = done.send(());
            }
            if !retry {
                return;
            }
            if tries < MAX_TRIES_PER_EVENT {
                // wait.Jitter(sleepDuration, 0.25)
                let jitter = 1.0 + rand::rng().random::<f64>() * 0.25;
                tokio::time::sleep(self.sleep_duration.mul_f64(jitter)).await;
            }
        }
        tracing::error!(
            "Unable to write event (retry limit exceeded!): {} {}",
            event.reason,
            event.metadata.name
        );
    }

    /// `recordEvent`: patch a series, create otherwise or when the Event to
    /// patch is gone. Returns whether to retry.
    async fn record_event(&self, event: &mut Event) -> bool {
        let is_series = event.series.is_some();
        let mut outcome = if is_series {
            self.sink.patch_series(event).await
        } else {
            Err(SinkError::NotFound)
        };
        if matches!(outcome, Err(SinkError::NotFound)) {
            event.metadata.resource_version = None;
            outcome = self.sink.create(event).await;
        }
        match outcome {
            Ok(()) => false,
            // The patch found no Event but another writer has created it since.
            Err(SinkError::AlreadyExists) if is_series => true,
            Err(e @ (SinkError::AlreadyExists | SinkError::NotFound | SinkError::Final(_))) => {
                tracing::error!(
                    "Server rejected event (will not retry!): {} {}: {e:?}",
                    event.reason,
                    event.metadata.name
                );
                false
            }
            Err(SinkError::Retry(e)) => {
                tracing::warn!("Unable to write event (may retry after sleeping): {e}");
                true
            }
        }
    }

    /// `refreshExistingEventSeries`.
    pub async fn refresh_existing_event_series(&self) {
        let cache = self.cache.lock().await;
        for event in cache.values().filter(|e| e.series.is_some()) {
            self.record_event(&mut event.clone()).await;
        }
    }

    /// `finishSeries`: write the final count of the series idle since
    /// `FINISH_TIME` before `now` and forget them, and forget single events as
    /// old.
    pub async fn finish_series(&self, now: DateTime<Utc>) {
        let deadline = now - FINISH_TIME;
        let mut cache = self.cache.lock().await;
        let mut finished = Vec::new();
        for (key, event) in cache.iter() {
            let over = match &event.series {
                Some(series) => {
                    series.last_observed_time < deadline
                        && !self.record_event(&mut event.clone()).await
                }
                None => event.event_time.is_none_or(|t| t < deadline),
            };
            if over {
                finished.push(key.clone());
            }
        }
        for key in finished {
            cache.remove(&key);
        }
    }

    /// `StartRecordingToSink`'s two `wait.Until` loops, started by the first
    /// event and ended with the broadcaster.
    fn start_timers(self: &Arc<Self>) {
        self.timers.call_once(|| {
            let weak: Weak<Self> = Arc::downgrade(self);
            tokio::spawn(async move {
                let every = (REFRESH_TIME.as_secs() / FINISH_TIME.as_secs()).max(1);
                for tick in 1u64.. {
                    tokio::time::sleep(FINISH_TIME).await;
                    let Some(this) = weak.upgrade() else { return };
                    if tick % every == 0 {
                        this.refresh_existing_event_series().await;
                    }
                    this.finish_series(Utc::now()).await;
                }
            });
        });
    }
}

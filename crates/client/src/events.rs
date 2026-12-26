//! Client-side event recorder.
//!
//! The storage-backed [`EventRecorder`](../../storage/src/event_recorder.rs)
//! routes every emission through the shared `EventCorrelator` before writing an
//! `Event` object straight to storage. A component that talks to the api-server
//! over HTTP (no direct storage handle) cannot do that — it must POST the
//! `Event` to `/api/v1/namespaces/{ns}/events` like upstream's
//! `EventSinkImpl.Create`.
//!
//! This module mirrors the storage recorder's **field set** and its
//! **best-effort error policy** (emit failures are logged, never propagated — a
//! failed event must never abort the scheduling/bind decision it describes).
//! `event` only queues (`recorderImpl.generateEvent` -> `Broadcaster`); one
//! task per recorder drains the queue as `StartRecordingToSink` does, running
//! each event through `EventCorrelator` and sending it with
//! `recordToSink`/`recordEvent` (tools/record/event.go): the correlator's
//! event is Created, or Patched when it was seen before, the server state is
//! fed back with `UpdateState`, and a write that did not reach the server is
//! retried.
//!
//! [`ApiEventSink`] is the other recorder's sink: `tools/events`
//! (`events.k8s.io/v1`), ported in `crates/common/src/events_broadcaster.rs`.

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use rand::Rng;
use tokio::sync::{mpsc, oneshot};

use kubernetes_rs_common::event_correlator::{
    CorrelatorEvent, CorrelatorEventSource, CorrelatorEventType, CorrelatorObjectReference,
    EventCorrelator, RealClock,
};
use kubernetes_rs_common::events_broadcaster::{EventSink, SinkError};
use kubernetes_rs_common::resources::Event;
use serde_json::{json, Value};

use crate::api_status::{has_status_cause, is_already_exists, is_not_found, ApiStatusError};
use crate::http::ApiClient;

/// `maxTriesPerEvent` (tools/record/event.go).
const MAX_TRIES_PER_EVENT: u32 = 12;
/// `defaultSleepDuration`: the delay between two tries.
const DEFAULT_SLEEP_DURATION: Duration = Duration::from_secs(10);
/// `maxQueuedEvents`: events beyond this are dropped (`DropIfChannelFull`).
const MAX_QUEUED_EVENTS: usize = 1000;

/// An involved-object reference for [`build_event`]:
/// `(kind, namespace, name, uid)`.
pub type Involved<'a> = (&'a str, &'a str, &'a str, &'a str);

/// Stable, message-independent Event name identical to storage's
/// `Event::generate_name`: `{name}.{reason_lowercase}.{uid_prefix(8)}`. Two
/// emissions for the same `(object, reason, uid)` collide on this name, which is
/// what drives server-side aggregation.
pub fn event_name(name: &str, reason: &str, uid: &str) -> String {
    let uid_prefix = &uid[..8.min(uid.len())];
    format!(
        "{}.{}.{}",
        name,
        reason.to_lowercase(),
        uid_prefix.to_lowercase()
    )
}

pub fn build_event(
    namespace: &str,
    reason: &str,
    message: &str,
    event_type: &str,
    involved: Involved<'_>,
    component: &str,
) -> Value {
    build_event_with_details(
        namespace, reason, message, event_type, involved, component, None, None, None,
    )
}

/// Build a `v1` `Event` object (as a [`serde_json::Value`]) ready to POST to
/// `/api/v1/namespaces/{ns}/events`.
///
/// The field set mirrors `crates/storage/src/event_recorder.rs`: a stable,
/// message-independent `metadata.name` (`{object}.{reason}.{uidPrefix}`) so the
/// api-server deduplicates recurrences, `count: 1`, matching
/// `firstTimestamp`/`lastTimestamp`, and `source.component` set to the
/// reporting component.
#[allow(clippy::too_many_arguments)]
pub fn build_event_with_details(
    namespace: &str,
    reason: &str,
    message: &str,
    event_type: &str,
    involved: Involved<'_>,
    component: &str,
    action: Option<&str>,
    reporting_instance: Option<&str>,
    related: Option<Involved<'_>>,
) -> Value {
    let (kind, obj_ns, name, uid) = involved;
    let now = chrono::Utc::now().to_rfc3339();
    let event_name = event_name(name, reason, uid);

    let mut event = json!({
        "apiVersion": "v1",
        "kind": "Event",
        "metadata": {
            "name": event_name,
            "namespace": namespace,
        },
        "involvedObject": {
            "apiVersion": "v1",
            "kind": kind,
            "namespace": obj_ns,
            "name": name,
            "uid": uid,
        },
        "reason": reason,
        "message": message,
        "type": event_type,
        "source": {
            "component": component,
        },
        "firstTimestamp": now,
        "lastTimestamp": now,
        "count": 1,
    });
    // events.k8s.io/v1 `action`, `reportingController` and
    // `reportingInstance` (client-go/tools/events/event_recorder.go:91-108).
    if let Some(action) = action {
        event["action"] = json!(action);
    }
    if let Some(instance) = reporting_instance {
        event["reportingComponent"] = json!(component);
        event["reportingInstance"] = json!(instance);
    }
    if let Some((kind, obj_ns, name, uid)) = related {
        event["related"] = json!({
            "apiVersion": "v1",
            "kind": kind,
            "namespace": obj_ns,
            "name": name,
            "uid": uid,
        });
    }
    event
}

/// Records Kubernetes events on behalf of an API-mode component by POSTing them
/// to the api-server. Cheap to clone (clones share one queue and correlator).
#[derive(Clone)]
pub struct ClientEventRecorder {
    client: Arc<ApiClient>,
    /// `source.component` / `reportingComponent` — e.g. `default-scheduler`.
    component: String,
    sleep_duration: Duration,
    /// The broadcaster's `incoming` channel; its tasks start with the first
    /// event.
    queue: Arc<OnceLock<mpsc::Sender<Queued>>>,
}

enum Queued {
    Event {
        event: Box<CorrelatorEvent>,
        body: Value,
    },
    Flush(oneshot::Sender<()>),
}

impl ClientEventRecorder {
    pub fn new(client: Arc<ApiClient>, component: impl Into<String>) -> Self {
        Self {
            client,
            component: component.into(),
            sleep_duration: DEFAULT_SLEEP_DURATION,
            queue: Arc::default(),
        }
    }

    /// `WithSleepDuration`. Set it before the first event.
    pub fn with_sleep_duration(mut self, sleep_duration: Duration) -> Self {
        self.sleep_duration = sleep_duration;
        self
    }

    /// `NewLongQueueBroadcaster` + `StartRecordingToSink`: `incoming` feeds
    /// [`distribute`], which feeds the sink's own queue; each holds
    /// `maxQueuedEvents`.
    fn queue(&self) -> &mpsc::Sender<Queued> {
        self.queue.get_or_init(|| {
            let (incoming, incoming_rx) = mpsc::channel(MAX_QUEUED_EVENTS);
            let (tx, rx) = mpsc::channel(MAX_QUEUED_EVENTS);
            tokio::spawn(distribute(incoming_rx, tx));
            let sink = Sink {
                client: Arc::clone(&self.client),
                correlator: EventCorrelator::new(RealClock),
                sleep_duration: self.sleep_duration,
            };
            tokio::spawn(sink.run(rx));
            incoming
        })
    }

    /// Wait until every event queued before this call has been recorded or
    /// given up on.
    pub async fn flush(&self) {
        let (done, wait) = oneshot::channel();
        if self.queue().send(Queued::Flush(done)).await.is_ok() {
            let _ = wait.await;
        }
    }

    /// `recorderImpl.makeEvent`: the event as the correlator takes it, with a
    /// unique `<object>.<hex unix-nanos>` name.
    fn make_event(
        &self,
        namespace: &str,
        reason: &str,
        message: &str,
        event_type: CorrelatorEventType,
        involved: Involved<'_>,
        reporting_instance: Option<&str>,
    ) -> CorrelatorEvent {
        let (kind, obj_ns, name, uid) = involved;
        let now = chrono::Utc::now();
        CorrelatorEvent {
            // recorderImpl.makeEvent: fmt.Sprintf("%v.%x", ref.Name, t.UnixNano())
            name: format!("{}.{:x}", name, now.timestamp_nanos_opt().unwrap_or(0)),
            namespace: namespace.to_string(),
            resource_version: String::new(),
            reason: reason.to_string(),
            message: message.to_string(),
            involved_object: CorrelatorObjectReference {
                kind: kind.to_string(),
                namespace: obj_ns.to_string(),
                name: name.to_string(),
                field_path: String::new(),
                uid: uid.to_string(),
                api_version: "v1".to_string(),
            },
            source: CorrelatorEventSource {
                component: self.component.clone(),
                host: String::new(),
            },
            event_type,
            reporting_controller: self.component.clone(),
            // EventAggregatorByReasonFunc keys on ReportingInstance too.
            reporting_instance: reporting_instance.unwrap_or_default().to_string(),
            count: 1,
            first_timestamp: now,
            last_timestamp: now,
        }
    }

    /// Emit an event about `involved`: it is queued and recorded in the
    /// background. A failure is logged and never propagated — events must never
    /// abort the decision they describe.
    pub async fn event(
        &self,
        namespace: &str,
        reason: &str,
        message: &str,
        event_type: &str,
        involved: Involved<'_>,
    ) {
        self.event_with_details(
            namespace, reason, message, event_type, involved, None, None, None,
        )
        .await;
    }

    /// [`Self::event`] with the `events.k8s.io/v1` `action` and
    /// `reportingInstance` (plus `reportingComponent` = this recorder's
    /// component) stamped on the created event. `related` is the secondary
    /// object of `Eventf(regarding, related, ..)`.
    #[allow(clippy::too_many_arguments)]
    pub async fn event_with_details(
        &self,
        namespace: &str,
        reason: &str,
        message: &str,
        event_type: &str,
        involved: Involved<'_>,
        action: Option<&str>,
        reporting_instance: Option<&str>,
        related: Option<Involved<'_>>,
    ) {
        // recorderImpl.generateEvent: util.ValidateEventType — an unsupported
        // type is logged and dropped, never recorded as Normal.
        let correlator_type = match event_type {
            "Normal" => CorrelatorEventType::Normal,
            "Warning" => CorrelatorEventType::Warning,
            other => {
                tracing::error!("Unsupported event type: '{other}'");
                return;
            }
        };
        let event = self.make_event(
            namespace,
            reason,
            message,
            correlator_type,
            involved,
            reporting_instance,
        );
        let body = build_event_with_details(
            namespace,
            reason,
            message,
            event_type,
            involved,
            &self.component,
            action,
            reporting_instance,
            related,
        );
        let queued = Queued::Event {
            event: Box::new(event),
            body,
        };
        // `Broadcaster.ActionOrDrop`: never wait for room in `incoming`.
        if self.queue().try_send(queued).is_err() {
            tracing::debug!("event queue full, dropping {reason} event in {namespace}");
        }
    }
}

/// `Broadcaster.loop` and `distribute` (apimachinery/pkg/watch/mux.go): moves
/// events to the watcher's queue without waiting for room in it
/// (`DropIfChannelFull`). A flush marker waits, as `blockQueue`'s function does.
async fn distribute(mut incoming: mpsc::Receiver<Queued>, watcher: mpsc::Sender<Queued>) {
    while let Some(queued) = incoming.recv().await {
        match queued {
            Queued::Event { .. } => {
                if watcher.try_send(queued).is_err() {
                    tracing::debug!("event watcher queue full, dropping event");
                }
            }
            Queued::Flush(_) => {
                let _ = watcher.send(queued).await;
            }
        }
    }
}

/// The broadcaster's sink goroutine: owns the correlator.
struct Sink {
    client: Arc<ApiClient>,
    correlator: EventCorrelator<RealClock>,
    sleep_duration: Duration,
}

impl Sink {
    async fn run(mut self, mut queue: mpsc::Receiver<Queued>) {
        while let Some(queued) = queue.recv().await {
            match queued {
                Queued::Event { event, body } => self.record_to_sink(&event, body).await,
                Queued::Flush(done) => {
                    let _ = done.send(());
                }
            }
        }
    }

    /// `recordToSink` (tools/record/event.go): correlate, then try to write up
    /// to `maxTriesPerEvent` times.
    async fn record_to_sink(&mut self, event: &CorrelatorEvent, mut body: Value) {
        let result = self.correlator.event_correlate(event);
        // result.Skip: the spam filter dropped it.
        if result.skip {
            return;
        }
        let Some(correlated) = result.event else {
            return;
        };
        // Identity and text come from the correlator (unique name, or the
        // aggregate event's).
        body["metadata"]["name"] = json!(correlated.name);
        body["message"] = json!(correlated.message);
        body["count"] = json!(correlated.count);
        body["firstTimestamp"] = json!(correlated.first_timestamp.to_rfc3339());
        body["lastTimestamp"] = json!(correlated.last_timestamp.to_rfc3339());

        let mut tries = 0;
        while !self
            .record_event(&body, &correlated, result.patch.as_deref())
            .await
        {
            tries += 1;
            if tries >= MAX_TRIES_PER_EVENT {
                tracing::error!(
                    "Unable to write event (retry limit exceeded!): {} {}/{}",
                    correlated.reason,
                    correlated.namespace,
                    correlated.involved_object.name
                );
                return;
            }
            // Randomize the first sleep so that various clients won't all be
            // synced up if the master goes down.
            let delay = if tries == 1 {
                self.sleep_duration.mul_f64(rand::rng().random::<f64>())
            } else {
                self.sleep_duration
            };
            tokio::time::sleep(delay).await;
        }
    }

    /// `recordEvent` (tools/record/event.go): Patch when the correlator saw
    /// this event before (`Count > 1`), falling back to Create when the Event
    /// no longer exists (`IsKeyNotFoundError`); otherwise Create. The patch is
    /// sent as `types.StrategicMergePatchType` (`EventExpansion.PatchWithEventNamespace`,
    /// kubernetes/typed/core/v1/event_expansion.go). On success the correlator
    /// is told the server state (`UpdateState`). Returns true if the event was
    /// recorded or discarded, false if it should be retried.
    async fn record_event(
        &mut self,
        body: &Value,
        correlated: &CorrelatorEvent,
        patch: Option<&[u8]>,
    ) -> bool {
        let namespace = &correlated.namespace;
        let involved_name = &correlated.involved_object.name;
        let reason = &correlated.reason;
        let collection = format!("/api/v1/namespaces/{}/events", namespace);
        let mut outcome: Option<anyhow::Result<Value>> = None;
        if correlated.count > 1 {
            if let Some(patch) = patch.and_then(|p| serde_json::from_slice::<Value>(p).ok()) {
                let object_path = format!("{collection}/{}", correlated.name);
                match self
                    .client
                    .patch::<Value, Value>(
                        &object_path,
                        &patch,
                        "application/strategic-merge-patch+json",
                    )
                    .await
                {
                    Err(e) if is_not_found(&e) => {}
                    other => outcome = Some(other),
                }
            }
        }
        let outcome = match outcome {
            Some(o) => o,
            None => {
                // Making sure that ResourceVersion is empty on creation.
                self.client.post::<Value, Value>(&collection, body).await
            }
        };
        match outcome {
            Ok(server) => {
                let mut state = correlated.clone();
                if let Some(n) = server.pointer("/metadata/name").and_then(Value::as_str) {
                    state.name = n.to_string();
                }
                if let Some(rv) = server
                    .pointer("/metadata/resourceVersion")
                    .and_then(Value::as_str)
                {
                    state.resource_version = rv.to_string();
                }
                if let Some(c) = server.get("count").and_then(Value::as_i64) {
                    state.count = c as i32;
                }
                if let Some(t) = server
                    .get("firstTimestamp")
                    .and_then(Value::as_str)
                    .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
                {
                    state.first_timestamp = t.with_timezone(&chrono::Utc);
                }
                // eventCorrelator.UpdateState(newEvent)
                self.correlator.update_state(&state);
                true
            }
            // A `StatusError` is final: the server has answered.
            Err(e) if is_already_exists(&e) || has_status_cause(&e, "NamespaceTerminating") => {
                tracing::debug!(
                    "Server rejected event (will not retry!): {reason} for {namespace}/{involved_name}: {e:#}"
                );
                true
            }
            Err(e) if is_final_error(&e) => {
                tracing::error!(
                    "Server rejected event (will not retry!): {reason} for {namespace}/{involved_name}: {e:#}"
                );
                true
            }
            // Transport errors and unexpected responses.
            Err(e) => {
                tracing::warn!(
                    "Unable to write event (may retry after sleeping): {reason} for {namespace}/{involved_name}: {e:#}"
                );
                false
            }
        }
    }
}

/// `EventSinkImpl` (tools/events/event_broadcaster.go): writes through
/// `events.k8s.io/v1`.
pub struct ApiEventSink {
    client: Arc<ApiClient>,
}

impl ApiEventSink {
    pub fn new(client: Arc<ApiClient>) -> Self {
        Self { client }
    }

    fn collection(event: &Event) -> String {
        format!(
            "/apis/events.k8s.io/v1/namespaces/{}/events",
            event.metadata.namespace.as_deref().unwrap_or("default")
        )
    }
}

fn sink_error(err: anyhow::Error) -> SinkError {
    let message = format!("{err:#}");
    if is_not_found(&err) {
        SinkError::NotFound
    } else if is_already_exists(&err) {
        SinkError::AlreadyExists
    } else if is_final_error(&err) {
        SinkError::Final(message)
    } else {
        SinkError::Retry(message)
    }
}

#[async_trait]
impl EventSink for ApiEventSink {
    async fn create(&self, event: &Event) -> Result<(), SinkError> {
        self.client
            .post::<_, Value>(&Self::collection(event), &event.to_events_v1())
            .await
            .map(drop)
            .map_err(sink_error)
    }

    async fn patch_series(&self, event: &Event) -> Result<(), SinkError> {
        let path = format!("{}/{}", Self::collection(event), event.metadata.name);
        self.client
            .patch::<_, Value>(
                &path,
                &json!({ "series": event.series }),
                "application/strategic-merge-patch+json",
            )
            .await
            .map(drop)
            .map_err(sink_error)
    }
}

/// `*errors.StatusError` or `*restclient.RequestConstructionError`.
fn is_final_error(err: &anyhow::Error) -> bool {
    err.chain().any(|c| {
        c.downcast_ref::<ApiStatusError>().is_some()
            || c.downcast_ref::<reqwest::Error>()
                .is_some_and(reqwest::Error::is_builder)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api_status::is_conflict;
    use std::sync::Mutex;

    #[test]
    fn event_name_matches_storage_scheme() {
        // {name}.{reason_lowercase}.{uid_prefix(8)} — stable + message-independent.
        assert_eq!(
            event_name("rs-pod1", "FailedScheduling", "abcdef0123456789"),
            "rs-pod1.failedscheduling.abcdef01"
        );
        // Two emissions for the same (object, reason, uid) collide on the name,
        // regardless of message — this is what drives aggregation.
        assert_eq!(
            event_name("p", "Scheduled", "ab"),
            event_name("p", "Scheduled", "ab")
        );
    }

    /// Concurrent identical events must be recorded one at a time (upstream's
    /// single event-watcher goroutine): the CREATE (count 1) reaches the server
    /// before the PATCH (count 2), and the PATCH is a strategic merge patch.
    #[tokio::test]
    async fn concurrent_events_are_recorded_in_order() {
        use axum::{
            extract::State,
            http::{HeaderMap, Method},
            routing::any,
            Router,
        };
        type Log = Arc<Mutex<Vec<(String, String)>>>;
        async fn handler(
            State(log): State<Log>,
            method: Method,
            headers: HeaderMap,
        ) -> (
            axum::http::StatusCode,
            [(&'static str, &'static str); 1],
            String,
        ) {
            // The api-server always types its answers; an untyped string would
            // be `text/plain`, which has no decoder (`Result.Into`).
            const JSON: [(&str, &str); 1] = [("content-type", "application/json")];
            let ct = headers
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_string();
            let created = log.lock().unwrap().iter().any(|(m, _)| m == "POST");
            if method == Method::POST {
                // A slow CREATE: without serialisation the second event's PATCH
                // overtakes it and falls back to a duplicate CREATE.
                tokio::time::sleep(std::time::Duration::from_millis(150)).await;
                log.lock().unwrap().push(("POST".into(), ct));
                return (
                    axum::http::StatusCode::CREATED,
                    JSON,
                    r#"{"metadata":{"name":"p.1","resourceVersion":"1"},"count":1}"#.into(),
                );
            }
            log.lock().unwrap().push((method.to_string(), ct));
            if created {
                (
                    axum::http::StatusCode::OK,
                    JSON,
                    r#"{"metadata":{"name":"p.1","resourceVersion":"2"},"count":2}"#.into(),
                )
            } else {
                (
                    axum::http::StatusCode::NOT_FOUND,
                    JSON,
                    r#"{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404,"message":"nf"}"#.into(),
                )
            }
        }
        let log: Log = Arc::default();
        let app = Router::new().fallback(any(handler)).with_state(log.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let client = Arc::new(ApiClient::new(&format!("http://{addr}"), true, None).unwrap());
        let rec = ClientEventRecorder::new(client, "test");
        let involved = ("Pod", "ns", "p", "uid1");
        let ev = |r: ClientEventRecorder| async move {
            r.event("ns", "Reason", "same message", "Normal", involved)
                .await
        };
        tokio::join!(ev(rec.clone()), ev(rec.clone()));
        rec.flush().await;
        let seen = log.lock().unwrap().clone();
        assert_eq!(
            seen,
            vec![
                ("POST".to_string(), "application/json".to_string()),
                (
                    "PATCH".to_string(),
                    "application/strategic-merge-patch+json".to_string()
                ),
            ]
        );
    }

    #[test]
    fn event_name_handles_short_uid() {
        assert_eq!(event_name("p", "Pulled", "ab"), "p.pulled.ab");
    }

    #[test]
    fn classifies_already_exists_and_conflict() {
        use crate::api_status::ApiStatusError;
        let typed = |code: u16, reason: &str| {
            anyhow::Error::new(ApiStatusError {
                code,
                reason: reason.into(),
                message: format!("Error from server ({reason}): m"),
                retry_after_seconds: None,
                causes: Vec::new(),
                cause_messages: Vec::new(),
                cause_fields: None,
            })
        };
        let ae = typed(409, "AlreadyExists");
        assert!(is_already_exists(&ae));
        assert!(!is_conflict(&ae));

        let conflict = typed(409, "Conflict");
        assert!(is_conflict(&conflict));
        assert!(!is_already_exists(&conflict));

        let other = typed(404, "NotFound");
        assert!(!is_already_exists(&other));
        assert!(!is_conflict(&other));
    }

    /// Typed errors whose message does not carry the reason token: the
    /// predicates must follow apimachinery `IsConflict` (errors.go:548-557,
    /// code fallback for an unknown reason) and `IsAlreadyExists` (:542-544,
    /// reason only), not substring-match the rendered text.
    #[test]
    fn predicates_use_typed_status_not_message() {
        use crate::api_status::ApiStatusError;
        let typed = |code: u16, reason: &str, message: &str| {
            anyhow::Error::new(ApiStatusError {
                code,
                reason: reason.into(),
                message: message.into(),
                retry_after_seconds: None,
                causes: Vec::new(),
                cause_messages: Vec::new(),
                cause_fields: None,
            })
        };
        // 409 with an unknown reason and an opaque message is a Conflict.
        assert!(is_conflict(&typed(
            409,
            "",
            "request failed with status 409"
        )));
        // A message that merely mentions "Conflict" is not one (reason Invalid).
        assert!(!is_conflict(&typed(
            422,
            "Invalid",
            "field Conflict is invalid"
        )));
        // AlreadyExists is reason-only: no code fallback.
        assert!(!is_already_exists(&typed(409, "", "AlreadyExists")));
    }
}

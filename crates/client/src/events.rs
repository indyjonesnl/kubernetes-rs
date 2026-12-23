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
//! Every emission runs through `EventCorrelator` and is sent exactly as
//! client-go's `recordToSink`/`recordEvent` (tools/record/event.go) does:
//! the correlator's event is Created, or Patched when it was seen before, and
//! the server state is fed back with `UpdateState`.
//!
//! Deviation: `recordToSink`'s retry loop (`maxTriesPerEvent`) is not ported;
//! a failed write is logged and dropped. Tracked in a follow-up issue.

use std::sync::{Arc, Mutex};

use kubernetes_rs_common::event_correlator::{
    CorrelatorEvent, CorrelatorEventSource, CorrelatorEventType, CorrelatorObjectReference,
    EventCorrelateResult, EventCorrelator, RealClock,
};
use serde_json::{json, Value};

use crate::api_status::{is_already_exists, is_not_found};
use crate::http::ApiClient;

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
/// to the api-server. Cheap to clone (shares the `Arc<ApiClient>`).
#[derive(Clone)]
pub struct ClientEventRecorder {
    client: Arc<ApiClient>,
    /// `source.component` / `reportingComponent` — e.g. `default-scheduler`.
    component: String,
    /// `EventCorrelator` shared by every clone of this recorder
    /// (`recorderImpl` owns one `eventCorrelator` per `EventBroadcaster`,
    /// tools/record/event.go `StartRecordingToSink`).
    correlator: Arc<Mutex<EventCorrelator<RealClock>>>,
    /// Serialises the whole correlate -> write -> `UpdateState` sequence.
    /// Upstream runs it from the broadcaster's single event-watcher goroutine
    /// (`StartRecordingToSink` -> `StartEventWatcher` -> `recordToSink`,
    /// tools/record/event.go), so one event is fully recorded before the next
    /// is correlated. Concurrent `event()` calls here must keep that order,
    /// or a PATCH of count 2 can overtake the CREATE of count 1.
    record_lock: Arc<tokio::sync::Mutex<()>>,
}

impl ClientEventRecorder {
    pub fn new(client: Arc<ApiClient>, component: impl Into<String>) -> Self {
        Self {
            client,
            component: component.into(),
            correlator: Arc::new(Mutex::new(EventCorrelator::new(RealClock))),
            record_lock: Arc::new(tokio::sync::Mutex::new(())),
        }
    }

    /// `generateEvent` + `EventCorrelate` (tools/record/event.go,
    /// tools/record/events_cache.go): build the event the way
    /// `recorderImpl.makeEvent` does (unique `<object>.<hex unix-nanos>` name),
    /// run it through the correlator and return its result. The correlator's
    /// event (possibly the synthetic aggregate event, or the count-incremented
    /// event with its merge patch) is what must be sent, not the input.
    fn correlate(
        &self,
        namespace: &str,
        reason: &str,
        message: &str,
        event_type: CorrelatorEventType,
        involved: Involved<'_>,
        reporting_instance: Option<&str>,
    ) -> EventCorrelateResult {
        let (kind, obj_ns, name, uid) = involved;
        let now = chrono::Utc::now();
        let ev = CorrelatorEvent {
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
        };
        self.correlator
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .event_correlate(&ev)
    }

    /// Emit an event about `involved`. Best-effort: a POST failure is logged at
    /// `warn` and swallowed — events must never abort the decision they
    /// describe (same policy as the storage recorder).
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
        let _recording = self.record_lock.lock().await;
        let result = self.correlate(
            namespace,
            reason,
            message,
            correlator_type,
            involved,
            reporting_instance,
        );
        // result.Skip: the spam filter dropped it.
        if result.skip {
            return;
        }
        let Some(correlated) = result.event else {
            return;
        };
        let mut body = build_event_with_details(
            namespace,
            reason,
            &correlated.message,
            event_type,
            involved,
            &self.component,
            action,
            reporting_instance,
            related,
        );
        // Identity comes from the correlator (unique name, or the aggregate
        // event's name), not from the deterministic `event_name`.
        body["metadata"]["name"] = json!(correlated.name);
        body["count"] = json!(correlated.count);
        body["firstTimestamp"] = json!(correlated.first_timestamp.to_rfc3339());
        body["lastTimestamp"] = json!(correlated.last_timestamp.to_rfc3339());
        let (_, _, name, _) = involved;
        self.record_event(namespace, &body, &correlated, result.patch, name, reason)
            .await;
    }

    /// `recordEvent` (tools/record/event.go): Patch when the correlator saw
    /// this event before (`Count > 1`), falling back to Create when the Event
    /// no longer exists (`IsKeyNotFoundError`); otherwise Create. The patch is
    /// sent as `types.StrategicMergePatchType` (`EventExpansion.PatchWithEventNamespace`,
    /// kubernetes/typed/core/v1/event_expansion.go). On success
    /// the correlator is told the server state (`UpdateState`). Best-effort: a
    /// failure is logged and not retried (see the module docs).
    async fn record_event(
        &self,
        namespace: &str,
        body: &Value,
        correlated: &CorrelatorEvent,
        patch: Option<Vec<u8>>,
        involved_name: &str,
        reason: &str,
    ) {
        let collection = format!("/api/v1/namespaces/{}/events", namespace);
        let mut outcome: Option<anyhow::Result<Value>> = None;
        if correlated.count > 1 {
            if let Some(patch) = patch
                .as_deref()
                .and_then(|p| serde_json::from_slice::<Value>(p).ok())
            {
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
                self.correlator
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .update_state(&state);
            }
            // errors.IsAlreadyExists: "Server rejected event (will not retry!)" at V(5).
            Err(e) if is_already_exists(&e) => {
                tracing::debug!(
                    "event {reason} for {namespace}/{involved_name} already exists: {e:#}"
                );
            }
            Err(e) => {
                tracing::warn!(
                    "failed to record {reason} event for {namespace}/{involved_name}: {e:#}"
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api_status::is_conflict;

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
        ) -> (axum::http::StatusCode, String) {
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
                    r#"{"metadata":{"name":"p.1","resourceVersion":"1"},"count":1}"#.into(),
                );
            }
            log.lock().unwrap().push((method.to_string(), ct));
            if created {
                (
                    axum::http::StatusCode::OK,
                    r#"{"metadata":{"name":"p.1","resourceVersion":"2"},"count":2}"#.into(),
                )
            } else {
                (
                    axum::http::StatusCode::NOT_FOUND,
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

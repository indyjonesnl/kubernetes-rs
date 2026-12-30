//! Unit tests moved from `src/event_recorder.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use kubernetes_rs_common::event_correlator::{
        CorrelatorEvent, CorrelatorEventSource, CorrelatorEventType, CorrelatorObjectReference,
        EventCorrelator, RealClock,
    };
    pub use kubernetes_rs_common::resources::{
        Event, EventSeries, EventSource, EventType, ObjectReference,
    };
    pub use kubernetes_rs_common::Result;
    pub use kubernetes_rs_storage::Storage;
    pub use std::sync::atomic::{AtomicU64, Ordering};
    pub use std::sync::{Arc, Mutex};
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_storage::event_recorder::*;
    use kubernetes_rs_storage::MemoryStorage;

    fn obj_ref(name: &str, namespace: &str) -> ObjectReference {
        ObjectReference {
            kind: Some("Pod".to_string()),
            namespace: Some(namespace.to_string()),
            name: Some(name.to_string()),
            uid: Some(format!("{}-uid-0000", name)),
            api_version: Some("v1".to_string()),
            ..Default::default()
        }
    }

    fn source() -> EventSource {
        EventSource {
            component: "kubelet".to_string(),
            host: Some("node-1".to_string()),
        }
    }

    async fn stored(storage: &MemoryStorage, ns: &str, name: &str, reason: &str) -> Option<Event> {
        storage
            .list::<Event>(&format!("/registry/events/{ns}/"))
            .await
            .unwrap()
            .into_iter()
            .find(|e| e.reason == reason && e.involved_object.name.as_deref() == Some(name))
    }

    /// `getKey` (client-go tools/events/event_broadcaster.go) copies the whole
    /// related `ObjectReference` into the event key.
    #[tokio::test]
    async fn events_differing_only_in_a_related_field_are_distinct() {
        let storage = Arc::new(MemoryStorage::new());
        let recorder = EventRecorder::new(Arc::clone(&storage));
        let involved = obj_ref("victim", "default");
        for resource_version in ["1", "2"] {
            let details = EventDetails {
                related: Some(ObjectReference {
                    resource_version: Some(resource_version.to_string()),
                    ..obj_ref("preemptor", "default")
                }),
                ..Default::default()
            };
            recorder
                .event_with_details(&involved, EventType::Normal, "Preempted", "m", &details)
                .await
                .unwrap();
        }
        let events: Vec<Event> = storage.list("/registry/events/default/").await.unwrap();
        assert_eq!(events.len(), 2);
    }

    #[tokio::test]
    async fn recorded_events_expire_after_the_event_ttl() {
        let storage = Arc::new(MemoryStorage::new());
        let recorder = EventRecorder::new(Arc::clone(&storage)).with_event_ttl(1);
        let involved = obj_ref("web", "default");
        recorder
            .event(&involved, &source(), EventType::Normal, "Started", "m")
            .await
            .unwrap();
        assert!(stored(&storage, "default", "web", "Started")
            .await
            .is_some());
        // A recurrence rewrites the object and must re-arm the lease.
        recorder
            .event(&involved, &source(), EventType::Normal, "Started", "m")
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
        assert!(
            stored(&storage, "default", "web", "Started")
                .await
                .is_none(),
            "in-process events must carry the event TTL like API-written ones"
        );
    }

    #[tokio::test]
    async fn new_recorders_follow_the_process_event_ttl() {
        // Mutates the process-wide TTL only for the instant between set and
        // `new()` (restored immediately); no other test here waits on expiry.
        set_process_event_ttl(1);
        let storage = Arc::new(MemoryStorage::new());
        let recorder = EventRecorder::new(Arc::clone(&storage));
        set_process_event_ttl(DEFAULT_EVENT_TTL_SECONDS);
        let involved = obj_ref("ttl-web", "default");
        recorder
            .event(&involved, &source(), EventType::Normal, "Started", "m")
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
        assert!(
            stored(&storage, "default", "ttl-web", "Started")
                .await
                .is_none(),
            "a recorder built by EventRecorder::new must use the configured --event-ttl"
        );
    }

    /// `recordToSink` tries a write `maxTriesPerEvent` (12) times, 10s apart,
    /// then gives the event up and goes on with the next one.
    #[tokio::test(start_paused = true)]
    async fn queued_events_are_retried_up_to_the_limit() {
        let storage = Arc::new(MemoryStorage::new());
        let recorder = EventRecorder::new(Arc::clone(&storage));
        let obj = obj_ref("web", "default");
        let queue = || recorder.queue_event(&obj, &source(), EventType::Normal, "Killing", "m");
        let count = || async {
            stored(&storage, "default", "web", "Killing")
                .await
                .map(|e| e.count)
        };
        let wait = || tokio::time::sleep(std::time::Duration::from_secs(200));

        queue();
        wait().await;
        assert_eq!(count().await, Some(1));

        let ev = stored(&storage, "default", "web", "Killing").await.unwrap();
        let key = format!("/registry/events/default/{}", ev.metadata.name);

        // The eleventh retry still writes.
        storage.inject_get_errors(&key, 11);
        queue();
        wait().await;
        assert_eq!(count().await, Some(2));

        // Twelve failures give up.
        storage.inject_get_errors(&key, 12);
        queue();
        wait().await;
        assert_eq!(count().await, Some(2));

        queue();
        wait().await;
        assert_eq!(count().await, Some(4));

        // A conflict is `GuaranteedUpdate`'s to retry, inside the patch.
        storage.inject_conflicts(1);
        queue();
        wait().await;
        assert_eq!(count().await, Some(5));
    }

    /// A queued recorder's `AnnotatedEventf` returns before anything is
    /// written, and the sink task keeps the annotations.
    #[tokio::test]
    async fn a_queued_recorder_writes_after_returning() {
        let storage = Arc::new(MemoryStorage::new());
        let recorder = EventRecorder::new(Arc::clone(&storage)).queued();
        let annotations = std::collections::HashMap::from([("a".to_string(), "b".to_string())]);

        recorder
            .annotated_event(
                &obj_ref("web", "default"),
                &source(),
                EventType::Normal,
                "Killing",
                "m",
                annotations.clone(),
            )
            .await
            .unwrap();
        assert!(stored(&storage, "default", "web", "Killing")
            .await
            .is_none());

        let event = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if let Some(e) = stored(&storage, "default", "web", "Killing").await {
                    break e;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the queued event is written");
        assert_eq!(event.metadata.annotations, Some(annotations));
    }

    /// `TestUpdateExpiredEvent`: a patch of an event that is gone creates it.
    #[tokio::test]
    async fn a_repeat_of_a_deleted_event_is_created_again() {
        let storage = Arc::new(MemoryStorage::new());
        let recorder = EventRecorder::new(Arc::clone(&storage));
        let obj = obj_ref("web", "default");
        let source = source();
        let emit = || recorder.event(&obj, &source, EventType::Normal, "Killing", "m");

        emit().await.unwrap();
        let first = stored(&storage, "default", "web", "Killing").await.unwrap();
        let key = format!("/registry/events/default/{}", first.metadata.name);
        storage.delete(&key).await.unwrap();
        emit().await.unwrap();

        let again = stored(&storage, "default", "web", "Killing").await.unwrap();
        assert_eq!(again.metadata.name, first.metadata.name);
        assert_eq!(again.count, 2);
    }

    #[tokio::test]
    async fn first_emission_creates_event_with_source() {
        let storage = Arc::new(MemoryStorage::new());
        let recorder = EventRecorder::new(Arc::clone(&storage));

        recorder
            .event(
                &obj_ref("web", "default"),
                &source(),
                EventType::Normal,
                "Started",
                "Started container web",
            )
            .await
            .unwrap();

        let ev = stored(&storage, "default", "web", "Started")
            .await
            .expect("event should be created");
        assert_eq!(ev.reason, "Started");
        assert_eq!(ev.message, "Started container web");
        assert_eq!(ev.count, 1);
        assert_eq!(ev.source.component, "kubelet");
        assert_eq!(ev.source.host.as_deref(), Some("node-1"));
    }

    #[tokio::test]
    async fn recurrence_bumps_count() {
        let storage = Arc::new(MemoryStorage::new());
        let recorder = EventRecorder::new(Arc::clone(&storage));
        let obj = obj_ref("web", "default");

        recorder
            .event(&obj, &source(), EventType::Normal, "Pulled", "pulled v1")
            .await
            .unwrap();
        recorder
            .event(&obj, &source(), EventType::Normal, "Pulled", "pulled v1")
            .await
            .unwrap();

        let ev = stored(&storage, "default", "web", "Pulled").await.unwrap();
        assert_eq!(ev.count, 2, "second occurrence bumps count");
        assert_eq!(ev.message, "pulled v1");
        // `tools/record` never starts a series (event.go `recordEvent`).
        assert!(ev.series.is_none());
        assert_eq!(ev.reporting_component.as_deref(), Some("kubelet"));
        assert_eq!(ev.reporting_instance.as_deref(), Some("node-1"));
    }

    #[tokio::test]
    async fn spam_filter_caps_a_flood_at_the_burst_size() {
        // 40 identical emissions in a tight loop. The spam key excludes reason
        // and message, so all share one token bucket: burst is 25, refill is
        // 1/300s (negligible in <1s), so exactly the first 25 are accepted and
        // the rest are dropped. The 25 are isomorphic, so they collapse onto a
        // single Event whose count equals the burst.
        let storage = Arc::new(MemoryStorage::new());
        let recorder = EventRecorder::new(Arc::clone(&storage));
        let obj = obj_ref("noisy", "default");

        for _ in 0..40 {
            recorder
                .event(
                    &obj,
                    &source(),
                    EventType::Warning,
                    "BackOff",
                    "back-off restarting",
                )
                .await
                .unwrap();
        }

        let ev = stored(&storage, "default", "noisy", "BackOff")
            .await
            .unwrap();
        assert_eq!(
            ev.count, 25,
            "spam filter must cap the flood at burst=25, got {}",
            ev.count
        );
    }

    /// `record` names each event `<object>.<unix nanos>`; only isomorphic
    /// events (`getEventKey`) share one.
    #[tokio::test]
    async fn events_differing_in_message_are_stored_separately() {
        let storage = Arc::new(MemoryStorage::new());
        let recorder = EventRecorder::new(Arc::clone(&storage));
        let obj = obj_ref("web", "default");

        for message in ["a", "b", "a"] {
            recorder
                .event(&obj, &source(), EventType::Normal, "Pulled", message)
                .await
                .unwrap();
        }

        let mut events: Vec<Event> = storage.list("/registry/events/default/").await.unwrap();
        events.sort_by(|a, b| a.message.cmp(&b.message));
        let got: Vec<_> = events
            .iter()
            .map(|e| (e.message.as_str(), e.count))
            .collect();
        assert_eq!(got, [("a", 2), ("b", 1)]);
        assert!(events.iter().all(|e| e.metadata.name.starts_with("web.")));
    }
}

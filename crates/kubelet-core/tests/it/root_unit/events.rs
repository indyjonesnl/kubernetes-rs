//! Unit tests moved from `src/events.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use kubernetes_rs_common::resources::{EventType, ObjectReference, Pod};
    pub use kubernetes_rs_storage::{EventRecorder, Storage};
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_common::resources::{Event, PodSpec};
    use kubernetes_rs_common::types::{ObjectMeta, TypeMeta};
    use kubernetes_rs_kubelet_core::events::*;
    use kubernetes_rs_storage::{Storage, StorageBackend};
    use std::sync::Arc;

    /// The stored event for this object and reason; event names are unique per
    /// occurrence, so it is found by content.
    async fn recorded(
        storage: &StorageBackend,
        involved: &kubernetes_rs_common::resources::ObjectReference,
        reason: &str,
    ) -> Option<Event> {
        storage
            .list::<Event>("/registry/events/default/")
            .await
            .unwrap()
            .into_iter()
            .find(|e| {
                e.reason == reason
                    && e.involved_object.name == involved.name
                    && e.involved_object.field_path == involved.field_path
            })
    }

    fn make_pod(name: &str, namespace: &str, node: Option<&str>) -> Pod {
        Pod {
            type_meta: TypeMeta {
                kind: "Pod".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: {
                let mut m = ObjectMeta::new(name).with_namespace(namespace);
                m.uid = format!("{}-uid-abcdef01", name);
                m
            },
            spec: Some(PodSpec {
                node_name: node.map(|s| s.to_string()),
                ..Default::default()
            }),
            status: None,
        }
    }

    #[test]
    fn container_field_path_matches_upstream_form() {
        assert_eq!(container_field_path("web"), "spec.containers{web}");
    }

    #[test]
    fn container_reference_carries_field_path_and_uid() {
        let pod = make_pod("web", "default", Some("node-1"));
        let r = container_object_reference(&pod, "app");
        assert_eq!(r.field_path.as_deref(), Some("spec.containers{app}"));
        assert_eq!(r.kind.as_deref(), Some("Pod"));
        assert_eq!(r.name.as_deref(), Some("web"));
        assert_eq!(r.uid.as_deref(), Some("web-uid-abcdef01"));
    }

    #[tokio::test]
    async fn emit_writes_container_event_with_kubelet_source_and_field_path() {
        let storage = Arc::new(StorageBackend::new_memory());
        let recorder = EventRecorder::new(Arc::clone(&storage));
        let pod = make_pod("web", "default", Some("node-7"));

        emit_lifecycle_event(
            &recorder,
            &pod,
            Some("app"),
            STARTED_CONTAINER,
            EventType::Normal,
            "Started container app",
        )
        .await
        .unwrap();

        let obj = container_object_reference(&pod, "app");
        let ev: Event = recorded(&storage, &obj, STARTED_CONTAINER)
            .await
            .expect("event should be recorded");
        assert_eq!(ev.reason, "Started");
        assert_eq!(ev.source.component, "kubelet");
        assert_eq!(ev.source.host.as_deref(), Some("node-7"));
        assert_eq!(
            ev.involved_object.field_path.as_deref(),
            Some("spec.containers{app}")
        );
    }

    #[tokio::test]
    async fn emit_failed_pull_is_a_warning() {
        let storage = Arc::new(StorageBackend::new_memory());
        let recorder = EventRecorder::new(Arc::clone(&storage));
        let pod = make_pod("web", "default", None);

        emit_lifecycle_event(
            &recorder,
            &pod,
            Some("app"),
            FAILED_TO_PULL_IMAGE,
            EventType::Warning,
            "Failed to pull image \"nope:latest\"",
        )
        .await
        .unwrap();

        let obj = container_object_reference(&pod, "app");
        let ev: Event = recorded(&storage, &obj, FAILED_TO_PULL_IMAGE)
            .await
            .unwrap();
        assert_eq!(ev.event_type, EventType::Warning);
        assert!(ev.source.host.is_none(), "no node → no host");
    }

    /// #5790: an init container's events are not merged into the app
    /// container's (`getEventKey` includes the fieldPath and the message).
    #[tokio::test]
    async fn init_and_app_container_events_are_separate() {
        let storage = Arc::new(StorageBackend::new_memory());
        let recorder = EventRecorder::new(Arc::clone(&storage));
        let pod = make_pod("web", "default", Some("node-1"));

        for name in ["sidecar", "main", "sidecar"] {
            emit_lifecycle_event(
                &recorder,
                &pod,
                Some(name),
                CREATED_CONTAINER,
                EventType::Normal,
                &format!("Created container {name}"),
            )
            .await
            .unwrap();
        }

        for (name, count) in [("sidecar", 2), ("main", 1)] {
            let obj = container_object_reference(&pod, name);
            let ev = recorded(&storage, &obj, CREATED_CONTAINER)
                .await
                .expect("one event per container");
            assert_eq!(ev.message, format!("Created container {name}"));
            assert_eq!(ev.count, count);
        }
    }

    /// Go's `json.Marshal` HTML-escapes `<`, `>` and `&` in the resize event
    /// summary (found by the allocation Go oracle, `events-*` cases).
    #[test]
    fn resize_message_html_escapes_like_go_json_marshal() {
        let pod: Pod = serde_json::from_value(serde_json::json!({
            "metadata": {"name": "p", "uid": "u"},
            "spec": {"containers": [{"name": "c", "image": "i"}]}
        }))
        .unwrap();
        let msg = pod_resize_error_msg(&pod, 1, "a<b>c&d\u{2028}\u{2029}");
        assert!(
            msg.ends_with(r#""error":"a\u003cb\u003ec\u0026d\u2028\u2029"}"#),
            "{msg}"
        );
    }
}

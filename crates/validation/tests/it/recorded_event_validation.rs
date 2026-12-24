//! What the `tools/events` recorder builds must pass the strict
//! `events.k8s.io/v1` create validation (`ValidateEventCreate`,
//! pkg/apis/core/validation/events.go).

use kubernetes_rs_common::events_broadcaster::make_event;
use kubernetes_rs_common::resources::{EventType, ObjectReference};
use kubernetes_rs_validation::events::{validate_event_create, RequestVersion};

#[test]
fn recorded_events_pass_strict_validation() {
    // A namespaced regarding object, and a cluster-scoped one (kube-proxy's
    // Node events).
    for namespace in [Some("ns"), None] {
        let regarding = ObjectReference {
            kind: Some("Node".to_string()),
            namespace: namespace.map(str::to_string),
            name: Some("n".to_string()),
            api_version: Some("v1".to_string()),
            ..Default::default()
        };
        let event = make_event(
            regarding,
            None,
            EventType::Warning,
            "FailedScheduling",
            Some("Scheduling"),
            "note",
            Some("default-scheduler"),
            Some("default-scheduler-host"),
        );
        // What the api-server validates: the sent body converted back.
        let event = event.to_events_v1().into_core();
        let errs = validate_event_create(&event, RequestVersion::EventsV1);
        assert!(errs.is_empty(), "{errs:?}");
    }
}

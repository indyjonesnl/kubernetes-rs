//! A core/v1 Event has exactly the fields of `k8s.io/api/core/v1.Event`
//! (`staging/src/k8s.io/api/core/v1/types.go`): anything else, including the
//! events.k8s.io names `reportingController`, `note` and `regarding`, is an
//! unknown field, dropped on decode and warned about under
//! `fieldValidation=Warn` (#6444).

use axum::http::StatusCode;
use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::{json, Value};

const EVENTS: &str = "/api/v1/namespaces/default/events";
const UNKNOWN: [&str; 4] = ["reportingController", "note", "regarding", "bogusField"];

fn assert_only_core_fields(event: &Value) {
    for field in UNKNOWN {
        assert!(event.get(field).is_none(), "{field}: {event}");
    }
}

#[tokio::test]
async fn core_create_drops_and_warns_about_non_core_fields() {
    let api = TestApiServer::new();
    let body = json!({
        "apiVersion": "v1",
        "kind": "Event",
        "metadata": {"name": "e", "namespace": "default"},
        "involvedObject": {"kind": "Pod", "name": "p", "namespace": "default"},
        "reason": "Probe",
        "type": "Normal",
        "reportingController": "probe",
        "note": "n",
        "regarding": {"kind": "Pod", "name": "other"},
        "bogusField": "x",
    });
    let (status, headers, _, created) = api
        .send_full(
            "POST",
            &format!("{EVENTS}?fieldValidation=Warn"),
            Some("application/json"),
            None,
            Some(serde_json::to_vec(&body).unwrap()),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED);
    let warnings: Vec<&str> = headers
        .get_all("warning")
        .iter()
        .map(|v| v.to_str().unwrap())
        .collect();
    for field in UNKNOWN {
        let want = format!("unknown field \\\"{field}\\\"");
        assert!(
            warnings.iter().any(|w| w.contains(&want)),
            "{field}: {warnings:?}"
        );
    }
    assert_only_core_fields(&created);
    assert_ne!(created["reportingComponent"], "probe", "{created}");

    let (status, got) = api.send("GET", &format!("{EVENTS}/e"), None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_only_core_fields(&got);
}

/// `Convert_v1_Event_To_core_Event` (`pkg/apis/events/v1/conversion.go`) maps
/// `note` and `regarding` onto `message` and `involvedObject`; the core object
/// does not carry them a second time.
#[tokio::test]
async fn events_v1_create_reads_back_as_a_plain_core_event() {
    let api = TestApiServer::new();
    let body = json!({
        "apiVersion": "events.k8s.io/v1",
        "kind": "Event",
        "metadata": {"name": "v1", "namespace": "default"},
        "eventTime": "2026-09-08T10:05:00.123456Z",
        "reportingController": "probe",
        "reportingInstance": "probe-0",
        "action": "Probe",
        "reason": "Probe",
        "type": "Normal",
        "note": "hello",
        "regarding": {"kind": "Pod", "name": "p", "namespace": "default"},
    });
    let (status, _) = api
        .send(
            "POST",
            "/apis/events.k8s.io/v1/namespaces/default/events",
            Some("application/json"),
            Some(&body),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED);
    let (status, got) = api.send("GET", &format!("{EVENTS}/v1"), None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(got.get("note").is_none(), "{got}");
    assert!(got.get("regarding").is_none(), "{got}");
    assert_eq!(got["message"], "hello");
    assert_eq!(got["involvedObject"]["name"], "p");
    assert_eq!(got["reportingComponent"], "probe");
}

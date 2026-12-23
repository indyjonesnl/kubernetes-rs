use kubernetes_rs_client::events::build_event;

#[test]
fn build_event_shapes_a_v1_event_for_post() {
    let ev = build_event(
        "default",                              // namespace
        "FailedScheduling",                     // reason
        "0/2 nodes available",                  // message
        "Warning",                              // type
        ("Pod", "default", "web-1", "uid-123"), // involvedObject (kind, ns, name, uid)
        "default-scheduler",                    // reporting component / source
    );
    assert_eq!(ev["involvedObject"]["name"], "web-1");
    assert_eq!(ev["reason"], "FailedScheduling");
    assert_eq!(ev["metadata"]["namespace"], "default");
    assert!(ev["metadata"]["name"]
        .as_str()
        .unwrap()
        .starts_with("web-1."));
}

#[test]
fn build_event_name_is_stable_object_reason_uid() {
    // Mirrors storage's Event::generate_name: {name}.{reason_lc}.{uid_prefix(8)}.
    // Two emissions for the same (object, reason) must collapse onto one name
    // so the api-server deduplicates the recurrence.
    let a = build_event(
        "ns",
        "Scheduled",
        "first",
        "Normal",
        ("Pod", "ns", "web", "abcdef0123456789"),
        "default-scheduler",
    );
    let b = build_event(
        "ns",
        "Scheduled",
        "second",
        "Normal",
        ("Pod", "ns", "web", "abcdef0123456789"),
        "default-scheduler",
    );
    assert_eq!(a["metadata"]["name"], b["metadata"]["name"]);
    assert_eq!(a["metadata"]["name"], "web.scheduled.abcdef01");
}

#[test]
fn build_event_carries_source_component_and_count() {
    let ev = build_event(
        "default",
        "Scheduled",
        "Successfully assigned default/web to node-2",
        "Normal",
        ("Pod", "default", "web", "uid-xyz"),
        "default-scheduler",
    );
    assert_eq!(ev["source"]["component"], "default-scheduler");
    assert_eq!(ev["count"], 1);
    assert_eq!(ev["type"], "Normal");
    assert_eq!(ev["involvedObject"]["uid"], "uid-xyz");
}

#[test]
fn build_event_with_details_sets_action_and_reporting_identity() {
    let ev = kubernetes_rs_client::events::build_event_with_details(
        "default",
        "Scheduled",
        "Successfully assigned default/web-1 to n1",
        "Normal",
        ("Pod", "default", "web-1", "uid-123"),
        "default-scheduler",
        Some("Binding"),
        Some("default-scheduler-host"),
        Some(("Pod", "default", "preemptor", "uid-456")),
    );
    assert_eq!(ev["related"]["name"], "preemptor");
    assert_eq!(ev["related"]["uid"], "uid-456");
    assert_eq!(ev["action"], "Binding");
    assert_eq!(ev["reportingComponent"], "default-scheduler");
    assert_eq!(ev["reportingInstance"], "default-scheduler-host");
    let plain = build_event(
        "default",
        "R",
        "m",
        "Normal",
        ("Pod", "default", "p", "u"),
        "c",
    );
    assert!(plain.get("action").is_none());
}

#[tokio::test]
async fn correlator_spam_filter_drops_events_after_the_burst() {
    use kubernetes_rs_client::events::ClientEventRecorder;
    use kubernetes_rs_client::http::ApiClient;
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    // Count POSTs the fake server receives; every reply is 201.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let counter = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let c = counter.clone();
    tokio::spawn(async move {
        loop {
            let Ok((mut s, _)) = listener.accept().await else {
                return;
            };
            let c = c.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 16384];
                let _ = s.read(&mut buf).await;
                c.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let _ = s
                    .write_all(b"HTTP/1.1 201 Created\r\ncontent-type: application/json\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}")
                    .await;
            });
        }
    });
    let client =
        Arc::new(ApiClient::new(&format!("http://127.0.0.1:{port}"), false, None).unwrap());
    let rec = ClientEventRecorder::new(client, "default-scheduler");
    // Upstream spam filter: burst 25 per (source, object, type) (events_cache.go defaultSpamBurst).
    for i in 0..40 {
        rec.event(
            "ns",
            &format!("R{i}"),
            "m",
            "Normal",
            ("Pod", "ns", "web", "uid-1"),
        )
        .await;
    }
    assert_eq!(counter.load(std::sync::atomic::Ordering::SeqCst), 25);
}

/// Fake server that records every request head+body and replies 201 `{}`.
async fn capture_server() -> (u16, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let s2 = seen.clone();
    tokio::spawn(async move {
        loop {
            let Ok((mut s, _)) = listener.accept().await else {
                return;
            };
            let s2 = s2.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 16384];
                let n = s.read(&mut buf).await.unwrap_or(0);
                s2.lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&buf[..n]).to_string());
                let _ = s
                    .write_all(b"HTTP/1.1 201 Created\r\ncontent-type: application/json\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}")
                    .await;
            });
        }
    });
    (port, seen)
}

/// tools/record/event.go makeEvent/recordToSink: distinct messages below the
/// aggregation threshold are distinct Events (unique names), all Created.
#[tokio::test]
async fn distinct_messages_create_distinct_events() {
    use kubernetes_rs_client::events::ClientEventRecorder;
    use kubernetes_rs_client::http::ApiClient;
    let (port, seen) = capture_server().await;
    let client = std::sync::Arc::new(
        ApiClient::new(&format!("http://127.0.0.1:{port}"), false, None).unwrap(),
    );
    let rec = ClientEventRecorder::new(client, "default-scheduler");
    for i in 0..3 {
        rec.event(
            "ns",
            "FailedScheduling",
            &format!("msg {i}"),
            "Warning",
            ("Pod", "ns", "web", "uid-12345678"),
        )
        .await;
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    }
    let reqs = seen.lock().unwrap().clone();
    assert_eq!(reqs.len(), 3);
    let names: std::collections::HashSet<String> = reqs
        .iter()
        .map(|r| {
            let b = r.split("\r\n\r\n").nth(1).unwrap();
            let v: serde_json::Value = serde_json::from_str(b).unwrap();
            v["metadata"]["name"].as_str().unwrap().to_string()
        })
        .collect();
    assert_eq!(names.len(), 3, "{names:?}");
    assert!(reqs.iter().all(|r| r.starts_with("POST ")));
}

/// util.ValidateEventType: an unsupported type is dropped, not sent as Normal.
#[tokio::test]
async fn unsupported_event_type_is_not_recorded() {
    use kubernetes_rs_client::events::ClientEventRecorder;
    use kubernetes_rs_client::http::ApiClient;
    let (port, seen) = capture_server().await;
    let client = std::sync::Arc::new(
        ApiClient::new(&format!("http://127.0.0.1:{port}"), false, None).unwrap(),
    );
    let rec = ClientEventRecorder::new(client, "default-scheduler");
    rec.event("ns", "R", "m", "Bogus", ("Pod", "ns", "web", "u1"))
        .await;
    assert!(seen.lock().unwrap().is_empty());
}

/// Same event twice: the correlator's logger turns the second into a Patch of
/// the first Event (recordEvent updateExistingEvent), not a second Create.
#[tokio::test]
async fn repeated_event_is_patched() {
    use kubernetes_rs_client::events::ClientEventRecorder;
    use kubernetes_rs_client::http::ApiClient;
    let (port, seen) = capture_server().await;
    let client = std::sync::Arc::new(
        ApiClient::new(&format!("http://127.0.0.1:{port}"), false, None).unwrap(),
    );
    let rec = ClientEventRecorder::new(client, "default-scheduler");
    for _ in 0..2 {
        rec.event("ns", "R", "same", "Normal", ("Pod", "ns", "web", "u1"))
            .await;
    }
    let reqs = seen.lock().unwrap().clone();
    assert!(reqs[0].starts_with("POST "));
    assert!(reqs[1].starts_with("PATCH "), "{}", reqs[1]);
}

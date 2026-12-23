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
    rec.flush().await;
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
    rec.flush().await;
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
    rec.flush().await;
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
    rec.flush().await;
    let reqs = seen.lock().unwrap().clone();
    assert!(reqs[0].starts_with("POST "));
    assert!(reqs[1].starts_with("PATCH "), "{}", reqs[1]);
}

/// Answers the n-th request with `replies[n]` (the last one repeats);
/// `None` closes the connection without an answer, a transport error.
async fn scripted_server(
    replies: Vec<Option<u16>>,
) -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let requests = std::sync::Arc::new(AtomicUsize::new(0));
    let count = requests.clone();
    tokio::spawn(async move {
        loop {
            let Ok((mut s, _)) = listener.accept().await else {
                return;
            };
            let mut buf = vec![0u8; 16384];
            let _ = s.read(&mut buf).await;
            let n = count.fetch_add(1, Ordering::SeqCst);
            let Some(code) = replies[n.min(replies.len() - 1)] else {
                continue;
            };
            let reply = format!(
                "HTTP/1.1 {code} X\r\ncontent-type: application/json\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{{}}"
            );
            let _ = s.write_all(reply.as_bytes()).await;
        }
    });
    (url, requests)
}

/// Record one event against `replies` and return how many requests it took.
async fn requests_for(replies: Vec<Option<u16>>) -> usize {
    use kubernetes_rs_client::events::ClientEventRecorder;
    use kubernetes_rs_client::http::ApiClient;
    let (url, requests) = scripted_server(replies).await;
    let client = std::sync::Arc::new(ApiClient::new(&url, false, None).unwrap());
    let rec = ClientEventRecorder::new(client, "default-scheduler")
        .with_sleep_duration(std::time::Duration::from_millis(1));
    rec.event("ns", "R", "m", "Normal", ("Pod", "ns", "web", "u1"))
        .await;
    rec.flush().await;
    requests.load(std::sync::atomic::Ordering::SeqCst)
}

/// `recordToSink`: a write that gets no answer is retried.
#[tokio::test]
async fn transport_error_is_retried() {
    assert_eq!(requests_for(vec![None, None, Some(201)]).await, 3);
}

/// `maxTriesPerEvent` bounds the retries.
#[tokio::test]
async fn retries_stop_at_max_tries_per_event() {
    assert_eq!(requests_for(vec![None]).await, 12);
}

/// `recordEvent`: a `StatusError` means the server answered; no retry.
#[tokio::test]
async fn status_error_is_not_retried() {
    assert_eq!(requests_for(vec![Some(403)]).await, 1);
}

/// `event` only queues: an unreachable api-server does not block the caller.
#[tokio::test(start_paused = true)]
async fn event_does_not_wait_for_the_write() {
    use kubernetes_rs_client::events::ClientEventRecorder;
    use kubernetes_rs_client::http::ApiClient;
    let (url, requests) = scripted_server(vec![None]).await;
    let client = std::sync::Arc::new(ApiClient::new(&url, false, None).unwrap());
    let rec = ClientEventRecorder::new(client, "default-scheduler");
    rec.event("ns", "R", "m", "Normal", ("Pod", "ns", "web", "u1"))
        .await;
    assert_eq!(requests.load(std::sync::atomic::Ordering::SeqCst), 0);
}

/// Holds the first request until `release` is notified, then answers 201 to
/// every request.
async fn held_server() -> (
    String,
    std::sync::Arc<std::sync::atomic::AtomicUsize>,
    std::sync::Arc<tokio::sync::Notify>,
) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let requests = std::sync::Arc::new(AtomicUsize::new(0));
    let release = std::sync::Arc::new(tokio::sync::Notify::new());
    let (count, held) = (requests.clone(), release.clone());
    tokio::spawn(async move {
        loop {
            let Ok((mut s, _)) = listener.accept().await else {
                return;
            };
            let mut buf = vec![0u8; 16384];
            let _ = s.read(&mut buf).await;
            if count.fetch_add(1, Ordering::SeqCst) == 0 {
                held.notified().await;
            }
            let _ = s
                .write_all(b"HTTP/1.1 201 Created\r\ncontent-type: application/json\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}")
                .await;
        }
    });
    (url, requests, release)
}

/// An event about its own object, so neither the spam filter nor the
/// aggregator touches it.
async fn record_distinct(rec: &kubernetes_rs_client::events::ClientEventRecorder, i: usize) {
    let name = format!("p{i}");
    rec.event("ns", "R", "m", "Normal", ("Pod", "ns", &name, &name))
        .await;
}

/// `ActionOrDrop`: a burst the broadcaster has not yet distributed is bounded
/// by `incoming` (`maxQueuedEvents`); the rest is dropped.
#[tokio::test]
async fn incoming_queue_overflow_drops_events() {
    use kubernetes_rs_client::events::ClientEventRecorder;
    use kubernetes_rs_client::http::ApiClient;
    let (url, requests, release) = held_server().await;
    release.notify_one();
    let client = std::sync::Arc::new(ApiClient::new(&url, false, None).unwrap());
    let rec = ClientEventRecorder::new(client, "default-scheduler");
    // No await in here yields, so nothing is distributed during the burst.
    for i in 0..1500 {
        record_distinct(&rec, i).await;
    }
    rec.flush().await;
    assert_eq!(requests.load(std::sync::atomic::Ordering::SeqCst), 1000);
}

/// `distribute` with `DropIfChannelFull`: while the sink is busy its queue
/// keeps `maxQueuedEvents`, and `incoming` is drained and dropped.
#[tokio::test]
async fn watcher_queue_overflow_drops_events() {
    use kubernetes_rs_client::events::ClientEventRecorder;
    use kubernetes_rs_client::http::ApiClient;
    use std::sync::atomic::Ordering;
    let (url, requests, release) = held_server().await;
    let client = std::sync::Arc::new(ApiClient::new(&url, false, None).unwrap());
    let rec = ClientEventRecorder::new(client, "default-scheduler");
    record_distinct(&rec, 0).await;
    while requests.load(Ordering::SeqCst) == 0 {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    for chunk in 0..5 {
        for i in 0..500 {
            record_distinct(&rec, 1 + chunk * 500 + i).await;
        }
        // Let the broadcaster distribute this chunk.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    release.notify_one();
    rec.flush().await;
    // The one in flight plus a full watcher queue.
    assert_eq!(requests.load(Ordering::SeqCst), 1001);
}

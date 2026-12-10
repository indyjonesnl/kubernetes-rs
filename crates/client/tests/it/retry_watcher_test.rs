//! `RetryWatcher` (tools/watch/retrywatcher_test.go). `TestNewRetryWatcher`,
//! every row of `TestRetryWatcher` and `TestRetryWatcherToFinishWithUnreadEvents`
//! are ported below; the rows keep upstream's names. Not ported: "recovers if
//! watchClient returns nil watcher", because a nil watcher cannot be
//! expressed in Rust. The tests after those add bookmark handling.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use futures::stream::{self, BoxStream, StreamExt};
use kubernetes_rs_client::api_status::{
    from_status_object, has_status_cause, is_unauthorized, reason_and_code_for_error,
    ApiStatusError,
};
use kubernetes_rs_client::retry_watcher::RetryWatcher;
use kubernetes_rs_client::watch::WatchEvent;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

type Script = Vec<Result<WatchEvent<Value>>>;

fn obj(rv: &str) -> Value {
    json!({"metadata": {"name": "x", "resourceVersion": rv}})
}

#[allow(clippy::type_complexity)]
fn scripted(
    scripts: Vec<Script>,
) -> (
    Arc<Mutex<Vec<String>>>,
    impl Fn(
        String,
    ) -> std::future::Ready<
        Result<futures::stream::Iter<std::vec::IntoIter<Result<WatchEvent<Value>>>>>,
    >,
) {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let queue = Arc::new(Mutex::new(VecDeque::from(scripts)));
    let s = seen.clone();
    let f = move |rv: String| {
        s.lock().unwrap().push(rv);
        let next = queue.lock().unwrap().pop_front().unwrap_or_default();
        std::future::ready(Ok(futures::stream::iter(next)))
    };
    (seen, f)
}

// ---- the upstream table harness -------------------------------------------

/// One event of the simulated server: `makeTestEvent(rv)`, a `watch.Error`
/// carrying a Status, or a `watch.Error` whose object is no Status
/// (`unexpectedError`).
#[derive(Clone)]
enum Src {
    Added(u64),
    Status(u16, &'static str),
    Other,
}

/// What the consumer must receive: an Added object's resourceVersion, or an
/// error carrying this status code.
#[derive(Debug, PartialEq)]
enum Exp {
    Added(u64),
    Err(u16),
}

fn status(code: u16, reason: &str) -> kubernetes_rs_client::api_status::ApiStatusError {
    from_status_object(&json!({
        "kind": "Status", "code": code, "reason": reason, "message": "test"
    }))
    .unwrap()
}

/// `fromRV`: the server only sends objects with a newer resourceVersion, and
/// error events only once an object has been sent.
fn from_rv(rv: u64, source: &[Src]) -> Vec<Src> {
    let mut result: Vec<Src> = Vec::new();
    for ev in source {
        match ev {
            Src::Added(n) if *n <= rv => continue,
            Src::Status(..) | Src::Other if result.is_empty() => continue,
            _ => result.push(ev.clone()),
        }
    }
    result
}

/// `watch.NewProxyWatcher(closeAfterN(n, arrayToChannel(events)))`: forwards
/// `n` events then closes; with fewer than `n` available the watch stays
/// open and silent (the source channel is never closed). Without `n` the
/// buffered events are forwarded and the watch stays open.
fn stream_for(
    events: Vec<Src>,
    close_after: Option<usize>,
) -> BoxStream<'static, Result<WatchEvent<Value>>> {
    let total = events.len();
    let items: Vec<Result<WatchEvent<Value>>> = events
        .into_iter()
        .take(close_after.unwrap_or(usize::MAX))
        .map(|e| match e {
            Src::Added(n) => Ok(WatchEvent::Added(obj(&n.to_string()))),
            Src::Status(code, reason) => Err(status(code, reason).into()),
            Src::Other => Err(anyhow::anyhow!("unexpectedError")),
        })
        .collect();
    let closes = close_after.is_some_and(|n| total >= n);
    let s = stream::iter(items);
    if closes {
        s.boxed()
    } else {
        s.chain(stream::pending::<Result<WatchEvent<Value>>>())
            .boxed()
    }
}

/// A watch call: `(call index, requested resourceVersion)` to the outcome of
/// `WatchFunc`: an error, or the server's events and where the watch closes.
type Behaviour = Arc<dyn Fn(u32, u64) -> Result<(Vec<Src>, Option<usize>)> + Send + Sync>;

fn serve(events: Vec<Src>, close_after: Option<usize>) -> Behaviour {
    Arc::new(move |_, _| Ok((events.clone(), close_after)))
}

struct Case {
    name: &'static str,
    initial_rv: &'static str,
    behaviour: Behaviour,
    watch_count: u32,
    expected: Vec<Exp>,
}

async fn run_case(case: Case) {
    let counter = Arc::new(AtomicU32::new(0));
    let c = counter.clone();
    let behaviour = case.behaviour.clone();
    let watch = move |rv: String| {
        let call = c.fetch_add(1, Ordering::SeqCst);
        let rv: u64 = if rv.is_empty() {
            0
        } else {
            rv.parse().expect("numeric rv")
        };
        std::future::ready(behaviour(call, rv).map(|(ev, n)| stream_for(from_rv(rv, &ev), n)))
    };
    let mut rw =
        RetryWatcher::with_min_restart_delay(case.initial_rv, Duration::ZERO, watch).unwrap();

    let mut got = Vec::new();
    for _ in 0..case.expected.len() {
        let item = tokio::time::timeout(Duration::from_secs(10), rw.recv())
            .await
            .unwrap_or_else(|_| panic!("{}: timed out waiting for an event", case.name))
            .unwrap_or_else(|| {
                panic!(
                    "{}: expected an event, but the channel is closed",
                    case.name
                )
            });
        got.push(match item {
            Ok(WatchEvent::Added(o)) => Exp::Added(
                o["metadata"]["resourceVersion"]
                    .as_str()
                    .unwrap()
                    .parse()
                    .unwrap(),
            ),
            Ok(_) => panic!("{}: unexpected event kind", case.name),
            Err(e) => Exp::Err(reason_and_code_for_error(&e).1),
        });
    }

    // (Sanity check, best effort) no more events; a closed channel is fine.
    if let Ok(Some(extra)) = tokio::time::timeout(Duration::from_millis(10), rw.recv()).await {
        panic!(
            "{}: unexpected event after the expected ones: {:?}",
            case.name,
            extra.is_ok()
        );
    }

    // The last watch re-establishing is imminent but still a race: wait for it.
    let mut n = counter.load(Ordering::SeqCst);
    for _ in 0..1000 {
        n = counter.load(Ordering::SeqCst);
        if n == case.watch_count {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(n, case.watch_count, "{}: watcher starts", case.name);
    assert_eq!(got, case.expected, "{}", case.name);

    rw.stop();
    tokio::time::timeout(Duration::from_secs(10), rw.done())
        .await
        .unwrap_or_else(|_| panic!("{}: RetryWatcher did not stop", case.name));
}

#[tokio::test]
async fn new_retry_watcher_rejects_unsupported_initial_resource_versions() {
    for rv in ["", "0"] {
        let (_, f) = scripted(vec![]);
        let err = RetryWatcher::<Value>::new(rv, f).err().expect("must fail");
        assert!(
            err.to_string()
                .contains("is not supported due to issues with underlying WATCH"),
            "{rv:?}: {err}"
        );
    }
}

#[tokio::test]
async fn retry_watcher_table() {
    use Src::{Added, Other, Status};
    let close = |n| Some(n);
    let cases = vec![
        Case {
            name: "recovers if watchClient returns error",
            initial_rv: "1",
            behaviour: Arc::new(|call, _| {
                if call == 0 {
                    Err(anyhow::anyhow!("test error"))
                } else {
                    Ok((vec![Added(2)], None))
                }
            }),
            watch_count: 2,
            expected: vec![Exp::Added(2)],
        },
        Case {
            name: "works with empty initialRV",
            initial_rv: "1",
            behaviour: serve(vec![Added(2)], None),
            watch_count: 1,
            expected: vec![Exp::Added(2)],
        },
        Case {
            name: "works with initialRV set, skipping the preceding items but reading those directly following",
            initial_rv: "1",
            behaviour: serve(vec![Added(1), Added(2)], None),
            watch_count: 1,
            expected: vec![Exp::Added(2)],
        },
        Case {
            name: "works with initialRV set, skipping the preceding items with none following",
            initial_rv: "3",
            behaviour: serve(vec![Added(2)], None),
            watch_count: 1,
            expected: vec![],
        },
        Case {
            name: "fails on Gone (RV too old error)",
            initial_rv: "5",
            behaviour: serve(
                vec![Added(5), Added(6), Status(410, "Gone"), Added(7), Added(8)],
                None,
            ),
            watch_count: 1,
            expected: vec![Exp::Added(6), Exp::Err(410)],
        },
        Case {
            name: "fails on Forbidden",
            initial_rv: "5",
            behaviour: Arc::new(|_, _| Err(status(403, "Forbidden").into())),
            watch_count: 1,
            expected: vec![Exp::Err(403)],
        },
        Case {
            name: "fails on Unauthorized",
            initial_rv: "5",
            behaviour: Arc::new(|_, _| Err(status(401, "Unauthorized").into())),
            watch_count: 1,
            expected: vec![Exp::Err(401)],
        },
        Case {
            name: "recovers from timeout error",
            initial_rv: "5",
            behaviour: serve(vec![Added(6), Status(504, "Timeout"), Added(7)], None),
            watch_count: 2,
            expected: vec![Exp::Added(6), Exp::Added(7)],
        },
        Case {
            name: "recovers from internal server error",
            initial_rv: "5",
            behaviour: serve(vec![Added(6), Status(500, "InternalError"), Added(7)], None),
            watch_count: 2,
            expected: vec![Exp::Added(6), Exp::Added(7)],
        },
        Case {
            name: "recovers from unexpected error code",
            initial_rv: "5",
            behaviour: serve(vec![Added(6), Status(666, ""), Added(7)], None),
            watch_count: 2,
            expected: vec![Exp::Added(6), Exp::Added(7)],
        },
        Case {
            name: "recovers from unexpected error type",
            initial_rv: "5",
            behaviour: serve(vec![Added(6), Other, Added(7)], None),
            watch_count: 2,
            expected: vec![Exp::Added(6), Exp::Added(7)],
        },
        Case {
            name: "survives 1 closed watch and reads 1 item",
            initial_rv: "5",
            behaviour: serve(vec![Added(6)], close(1)),
            watch_count: 2,
            expected: vec![Exp::Added(6)],
        },
        Case {
            name: "survives 2 closed watches and reads 2 items",
            initial_rv: "4",
            behaviour: serve(vec![Added(5), Added(6)], close(1)),
            watch_count: 3,
            expected: vec![Exp::Added(5), Exp::Added(6)],
        },
        Case {
            name: "survives 2 closed watches and reads 2 items for nonconsecutive RVs",
            initial_rv: "4",
            behaviour: serve(vec![Added(5), Added(7)], close(1)),
            watch_count: 3,
            expected: vec![Exp::Added(5), Exp::Added(7)],
        },
        Case {
            name: "survives 2 closed watches and reads 2 items for nonconsecutive RVs starting at much lower RV",
            initial_rv: "2",
            behaviour: serve(vec![Added(5), Added(7)], close(1)),
            watch_count: 3,
            expected: vec![Exp::Added(5), Exp::Added(7)],
        },
        Case {
            name: "survives 4 closed watches and reads 4 items for nonconsecutive, spread RVs",
            initial_rv: "2",
            behaviour: serve(vec![Added(5), Added(6), Added(7), Added(11)], close(1)),
            watch_count: 5,
            expected: vec![Exp::Added(5), Exp::Added(6), Exp::Added(7), Exp::Added(11)],
        },
        Case {
            name: "survives 4 closed watches and reads 4 items for nonconsecutive, spread RVs and skips those with lower or equal RV",
            initial_rv: "2",
            behaviour: serve(
                vec![Added(1), Added(2), Added(5), Added(6), Added(7), Added(11)],
                close(1),
            ),
            watch_count: 5,
            expected: vec![Exp::Added(5), Exp::Added(6), Exp::Added(7), Exp::Added(11)],
        },
        Case {
            name: "survives 2 closed watches and reads 2+2+1 items skipping those with equal RV",
            initial_rv: "1",
            behaviour: serve(
                vec![Added(1), Added(2), Added(5), Added(6), Added(7), Added(11)],
                close(2),
            ),
            watch_count: 3,
            expected: vec![
                Exp::Added(2),
                Exp::Added(5),
                Exp::Added(6),
                Exp::Added(7),
                Exp::Added(11),
            ],
        },
    ];
    for case in cases {
        run_case(case).await;
    }
}

/// `TestRetryWatcherToFinishWithUnreadEvents`.
#[tokio::test]
async fn finishes_with_unread_events() {
    let (_, f) = scripted(vec![vec![Ok(WatchEvent::Added(obj("2")))]]);
    let mut rw = RetryWatcher::<Value>::new("1", f).unwrap();

    // Give the watcher a chance to get to sending events.
    tokio::time::sleep(Duration::from_millis(10)).await;

    rw.stop();
    // Verify a second stop does not cause a panic.
    rw.stop();

    tokio::time::timeout(Duration::from_secs(1), rw.done())
        .await
        .expect("The watcher failed to be closed in 1s");

    // RetryWatcher result channel should be closed, the unread event is gone.
    assert!(rw.recv().await.is_none(), "ResultChan is not closed");
}

/// `IsUnauthorized` (errors.go:661-670): the reason `Unauthorized`, or code 401
/// when the reason is not a known one; a known other reason wins over the code.
#[test]
fn is_unauthorized_follows_errors_go() {
    for (code, reason, want) in [
        (401, "Unauthorized", true),
        (401, "", true),
        (500, "Unauthorized", true),
        (401, "InternalError", false),
        (401, "Forbidden", false),
        (403, "Forbidden", false),
    ] {
        let err: anyhow::Error = status(code, reason).into();
        assert_eq!(is_unauthorized(&err), want, "{code} {reason:?}");
    }
    assert!(!is_unauthorized(&anyhow::anyhow!("not a status")));
}

/// The watch call failing with a 401 whose reason is a known other one is not
/// an authentication failure: the watcher retries; with an unknown reason it
/// is, and the status is forwarded.
#[tokio::test]
async fn unauthorized_stops_only_for_unauthorized_status() {
    run_case(Case {
        name: "401 with a known other reason retries",
        initial_rv: "5",
        behaviour: Arc::new(|call, _| {
            if call == 0 {
                Err(status(401, "InternalError").into())
            } else {
                Ok((vec![Src::Added(6)], None))
            }
        }),
        watch_count: 2,
        expected: vec![Exp::Added(6)],
    })
    .await;
    run_case(Case {
        name: "401 with an unknown reason stops",
        initial_rv: "5",
        behaviour: Arc::new(|_, _| Err(status(401, "").into())),
        watch_count: 1,
        expected: vec![Exp::Err(401)],
    })
    .await;
}

/// A one-route HTTP server answering every request with `code` and `body`;
/// returns its URL and the number of requests it saw.
async fn serve_status(code: u16, body: &'static str) -> (String, Arc<AtomicU32>) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let hits = Arc::new(AtomicU32::new(0));
    let h = hits.clone();
    tokio::spawn(async move {
        loop {
            let (mut s, _) = l.accept().await.unwrap();
            h.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let _ = s.read(&mut buf).await;
                let r = format!(
                    "HTTP/1.1 {code} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = s.write_all(r.as_bytes()).await;
            });
        }
    });
    (format!("http://{addr}"), hits)
}

/// The real watch path: `watch_stream` over `ApiClient::get_stream`. A 401 or
/// 403 on the watch request must reach `doReceive` as a typed status
/// (`Request.Watch` -> `transformResponse`, rest/request.go), so the watcher
/// forwards it and stops (retrywatcher.go:112-143) instead of retrying forever.
#[tokio::test]
async fn watch_stream_401_and_403_stop_the_watcher() {
    use kubernetes_rs_client::http::ApiClient;
    let unauthorized = r#"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"Unauthorized","reason":"Unauthorized","code":401}"#;
    for (code, body) in [(401, unauthorized), (403, "nope")] {
        let (url, hits) = serve_status(code, body).await;
        let client = Arc::new(ApiClient::new(&url, false, None).unwrap());
        let mut rw = RetryWatcher::<Value>::with_min_restart_delay(
            "5",
            Duration::from_millis(5),
            move |rv: String| {
                let client = client.clone();
                async move {
                    let s = kubernetes_rs_client::watch::watch_stream::<Value>(
                        &client,
                        "/api/v1/pods",
                        Some(&rv),
                    )
                    .await?;
                    Ok(s.boxed())
                }
            },
        )
        .unwrap();
        let err = tokio::time::timeout(Duration::from_secs(3), rw.recv())
            .await
            .unwrap_or_else(|_| panic!("{code}: the watcher kept retrying instead of stopping"))
            .unwrap_or_else(|| panic!("{code}: closed without forwarding the status"))
            .err()
            .unwrap_or_else(|| panic!("{code}: expected the status as an error"));
        assert_eq!(reason_and_code_for_error(&err).1, code, "{err:#}");
        assert!(rw.recv().await.is_none(), "{code}: still running");
        assert_eq!(hits.load(Ordering::SeqCst), 1, "{code}: watch was retried");
    }
}

/// A missing resourceVersion aborts with a NewInternalError Status
/// (retrywatcher.go:203-211): 500 / InternalError.
#[tokio::test]
async fn missing_resource_version_is_an_internal_error_status() {
    let (_, f) = scripted(vec![vec![Ok(WatchEvent::Added(json!({"metadata": {}})))]]);
    let mut rw = RetryWatcher::with_min_restart_delay("10", Duration::from_millis(5), f).unwrap();
    let err = rw.recv().await.unwrap().err().unwrap();
    assert_eq!(
        reason_and_code_for_error(&err),
        ("InternalError".to_string(), 500)
    );
    assert!(err.to_string().contains("retryWatcher:"), "{err}");
    // NewInternalError (errors.go:387-397): one cause with a message and no
    // type; there is no UnexpectedServerResponse cause.
    assert!(!has_status_cause(&err, "UnexpectedServerResponse"));
    let s = err.downcast_ref::<ApiStatusError>().unwrap();
    assert_eq!(s.causes, [""]);
    assert_eq!(
        s.cause_messages,
        ["retryWatcher: object doesn't support resourceVersion"]
    );
    assert!(rw.recv().await.is_none());
}

/// A bookmark reduced to its resourceVersion advances the RV and is not
/// delivered, like a full bookmark.
#[tokio::test]
async fn resource_version_only_bookmark_advances_without_delivery() {
    let (seen, f) = scripted(vec![
        vec![Ok(WatchEvent::BookmarkResourceVersion("12".to_string()))],
        vec![Ok(WatchEvent::Modified(obj("13")))],
    ]);
    let mut rw = RetryWatcher::with_min_restart_delay("10", Duration::from_millis(5), f).unwrap();
    assert!(matches!(rw.recv().await, Some(Ok(WatchEvent::Modified(_)))));
    assert_eq!(&seen.lock().unwrap()[..2], ["10", "12"]);
}

#[tokio::test]
async fn restarts_from_last_resource_version_and_hides_bookmarks() {
    let (seen, f) = scripted(vec![
        vec![
            Ok(WatchEvent::Added(obj("11"))),
            Ok(WatchEvent::Bookmark(obj("12"))),
        ],
        vec![Ok(WatchEvent::Modified(obj("13")))],
    ]);
    let mut rw = RetryWatcher::with_min_restart_delay("10", Duration::from_millis(5), f).unwrap();
    assert!(matches!(rw.recv().await, Some(Ok(WatchEvent::Added(_)))));
    assert!(matches!(rw.recv().await, Some(Ok(WatchEvent::Modified(_)))));
    let seen = seen.lock().unwrap().clone();
    assert_eq!(&seen[..2], ["10", "12"]);
}

#[tokio::test]
async fn gone_is_forwarded_and_stops() {
    let gone = from_status_object(&json!({
        "kind": "Status", "code": 410, "reason": "Expired", "message": "too old resource version"
    }))
    .unwrap();
    let (_, f) = scripted(vec![vec![Err(gone.into())]]);
    let mut rw = RetryWatcher::with_min_restart_delay("10", Duration::from_millis(5), f).unwrap();
    let err = rw.recv().await.unwrap().err().unwrap();
    assert_eq!(
        kubernetes_rs_client::api_status::reason_and_code_for_error(&err).1,
        410
    );
    assert!(rw.recv().await.is_none());
}

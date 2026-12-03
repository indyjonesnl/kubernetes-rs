//! `RetryWatcher` (tools/watch/retrywatcher_test.go): restarts from the last
//! resourceVersion, swallows bookmarks, stops on 410.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use kubernetes_rs_client::api_status::from_status_object;
use kubernetes_rs_client::retry_watcher::RetryWatcher;
use kubernetes_rs_client::watch::WatchEvent;
use serde_json::{json, Value};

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

#[tokio::test]
async fn rejects_unsupported_initial_resource_versions() {
    for rv in ["", "0"] {
        let (_, f) = scripted(vec![]);
        assert!(RetryWatcher::<Value>::new(rv, f).is_err());
    }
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

#[tokio::test]
async fn object_without_resource_version_aborts() {
    let (_, f) = scripted(vec![vec![Ok(WatchEvent::Added(json!({"metadata": {}})))]]);
    let mut rw = RetryWatcher::with_min_restart_delay("10", Duration::from_millis(5), f).unwrap();
    assert!(rw.recv().await.unwrap().is_err());
    assert!(rw.recv().await.is_none());
}

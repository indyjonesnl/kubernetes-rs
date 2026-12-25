//! WatchList stream collector (reflector.go watchList / handleListWatch).

use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_client::reflector::{ApiListWatch, ListWatch, Reflector};
use kubernetes_rs_client::watch_list::{
    handle_list_watch, is_initial_events_end, watch_list_query,
};
use serde_json::json;
use serde_json::Value;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[test]
fn query_matches_reflector_options() {
    assert_eq!(
        watch_list_query(400),
        "allowWatchBookmarks=true&resourceVersionMatch=NotOlderThan&sendInitialEvents=true&timeoutSeconds=400"
    );
}

#[test]
fn only_annotated_bookmark_ends_initial_events() {
    assert!(is_initial_events_end(
        &json!({"metadata": {"annotations": {"k8s.io/initial-events-end": "true"}}})
    ));
    assert!(!is_initial_events_end(
        &json!({"metadata": {"annotations": {"k8s.io/initial-events-end": "false"}}})
    ));
    assert!(!is_initial_events_end(&json!({"metadata": {}})));
}

async fn serve(lines: Vec<serde_json::Value>) -> (String, tokio::task::JoinHandle<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    let h = tokio::spawn(async move {
        let (mut s, _) = listener.accept().await.unwrap();
        let mut buf = vec![0u8; 8192];
        let n = s.read(&mut buf).await.unwrap();
        let req = String::from_utf8_lossy(&buf[..n])
            .lines()
            .next()
            .unwrap()
            .to_string();
        let body: String = lines.iter().map(|l| format!("{l}\n")).collect();
        s.write_all(
            format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
        req
    });
    (base, h)
}

fn pod(name: &str, rv: &str) -> serde_json::Value {
    json!({"metadata": {"namespace": "ns", "name": name, "resourceVersion": rv}})
}

fn key(o: &Value) -> String {
    o["metadata"]["name"]
        .as_str()
        .unwrap_or_default()
        .to_string()
}

fn list_watch(base: &str) -> ApiListWatch {
    let client = Arc::new(ApiClient::new(base, false, None).unwrap());
    ApiListWatch::new(client, "/api/v1/pods")
}

fn end_bookmark(rv: &str) -> Value {
    json!({"type": "BOOKMARK", "object": {"metadata": {"resourceVersion": rv, "annotations": {"k8s.io/initial-events-end": "true"}}}})
}

#[tokio::test]
async fn collects_initial_state_until_the_annotated_bookmark() {
    let (base, req) = serve(vec![
        json!({"type": "ADDED", "object": pod("a", "1")}),
        json!({"type": "ADDED", "object": pod("b", "2")}),
        json!({"type": "DELETED", "object": pod("a", "3")}),
        end_bookmark("4"),
    ])
    .await;
    let lw = list_watch(&base);
    let mut stream = ListWatch::<Value>::watch_list(&lw, Some("5".into()))
        .await
        .unwrap()
        .unwrap();
    let (items, rv) = handle_list_watch(&mut stream, &key).await.unwrap().unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["metadata"]["name"], "b");
    assert_eq!(rv, "4");
    let req = req.await.unwrap();
    assert!(req.contains("sendInitialEvents=true"), "{req}");
    assert!(req.contains("resourceVersion=5"), "{req}");
}

#[tokio::test]
async fn stream_closed_before_bookmark_is_retried_or_very_short() {
    let (base, _) = serve(vec![json!({"type": "ADDED", "object": pod("a", "1")})]).await;
    let lw = list_watch(&base);
    let mut stream = ListWatch::<Value>::watch_list(&lw, None)
        .await
        .unwrap()
        .unwrap();
    assert!(handle_list_watch(&mut stream, &key)
        .await
        .unwrap()
        .is_none());

    let (base, _) = serve(vec![]).await;
    let lw = list_watch(&base);
    let mut stream = ListWatch::<Value>::watch_list(&lw, None)
        .await
        .unwrap()
        .unwrap();
    assert!(handle_list_watch(&mut stream, &key).await.is_err());
}

/// The reflector takes its initial state from the watch-list stream and goes on
/// reading the same watch: the server answers one request only.
#[tokio::test]
async fn reflector_syncs_by_watch_list_and_reuses_the_watch() {
    let (base, req) = serve(vec![
        json!({"type": "ADDED", "object": pod("a", "1")}),
        end_bookmark("2"),
        json!({"type": "ADDED", "object": pod("b", "3")}),
    ])
    .await;
    let r = Reflector::new(Arc::new(list_watch(&base)), key);
    r.sync_once().await.unwrap();
    let mut names: Vec<String> = r.store().items().iter().map(key).collect();
    names.sort();
    assert_eq!(names, ["a", "b"]);
    assert_eq!(r.last_sync_resource_version(), "3");
    assert!(req.await.unwrap().contains("sendInitialEvents=true"));
}

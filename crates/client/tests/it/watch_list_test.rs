//! WatchList stream collector (reflector.go watchList / handleListWatch).

use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_client::watch_list::{is_initial_events_end, watch_list, watch_list_query};
use serde_json::json;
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

#[tokio::test]
async fn collects_initial_state_until_the_annotated_bookmark() {
    let (base, req) = serve(vec![
        json!({"type": "ADDED", "object": pod("a", "1")}),
        json!({"type": "ADDED", "object": pod("b", "2")}),
        json!({"type": "DELETED", "object": pod("a", "3")}),
        json!({"type": "BOOKMARK", "object": {"metadata": {"resourceVersion": "4", "annotations": {"k8s.io/initial-events-end": "true"}}}}),
    ])
    .await;
    let client = ApiClient::new(&base, false, None).unwrap();
    let r = watch_list(&client, "/api/v1/pods", Some("5"), 300)
        .await
        .unwrap();
    assert_eq!(r.items.len(), 1);
    assert_eq!(r.items[0]["metadata"]["name"], "b");
    assert_eq!(r.resource_version, "4");
    let req = req.await.unwrap();
    assert!(req.contains("sendInitialEvents=true"), "{req}");
    assert!(req.contains("resourceVersion=5"), "{req}");
}

#[tokio::test]
async fn stream_closed_before_bookmark_is_an_error() {
    let (base, _) = serve(vec![json!({"type": "ADDED", "object": pod("a", "1")})]).await;
    let client = ApiClient::new(&base, false, None).unwrap();
    assert!(watch_list(&client, "/api/v1/pods", None, 300)
        .await
        .is_err());
}

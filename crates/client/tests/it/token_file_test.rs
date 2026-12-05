//! `Config.BearerTokenFile` (transport/token_source.go, round_trippers.go
//! `NewBearerAuthWithRefreshRoundTripper`): a rotated token file is picked up.

use kubernetes_rs_client::config::ClientConfig;
use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_client::token_source::{CachingTokenSource, FileTokenSource};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// Answers every request with `{}` and reports its `Authorization` header.
async fn server() -> (String, tokio::sync::mpsc::UnboundedReceiver<Option<String>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        loop {
            let (mut sock, _) = listener.accept().await.unwrap();
            let tx = tx.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                let n = sock.read(&mut buf).await.unwrap();
                let head = String::from_utf8_lossy(&buf[..n]).to_string();
                let auth = head.lines().find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    k.eq_ignore_ascii_case("authorization")
                        .then(|| v.trim().to_string())
                });
                let _ = tx.send(auth);
                let resp = "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}";
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });
    (url, rx)
}

#[tokio::test]
async fn rotated_token_file_is_sent_on_the_next_request() {
    let dir = tempfile::tempdir().unwrap();
    let f = dir.path().join("token");
    std::fs::write(&f, "old\n").unwrap();
    let (url, mut seen) = server().await;
    // A zero period makes every request re-read the file.
    let source = CachingTokenSource::with_parts(
        Arc::new(FileTokenSource::new(&f, Duration::ZERO)),
        Duration::ZERO,
        Box::new(Instant::now),
    );
    let c = ApiClient::new(&url, false, Some("initial".into()))
        .unwrap()
        .with_token_source(Arc::new(source));
    let _: serde_json::Value = c.get("/x").await.unwrap();
    assert_eq!(seen.recv().await.unwrap().as_deref(), Some("Bearer old"));
    std::fs::write(&f, "new\n").unwrap();
    let _: serde_json::Value = c.get("/x").await.unwrap();
    assert_eq!(seen.recv().await.unwrap().as_deref(), Some("Bearer new"));
}

#[tokio::test]
async fn unreadable_token_file_falls_back_to_the_fixed_token() {
    let dir = tempfile::tempdir().unwrap();
    let f = dir.path().join("token");
    std::fs::write(&f, "file-tok").unwrap();
    let (url, mut seen) = server().await;
    let c = ApiClient::new(&url, false, Some("fixed".into()))
        .unwrap()
        .with_bearer_token_file(&f)
        .unwrap();
    std::fs::remove_file(&f).unwrap();
    // The cached copy is still fresh, so remove the cache too by using a
    // zero-period source over the now-missing file.
    let source = CachingTokenSource::with_parts(
        Arc::new(FileTokenSource::new(&f, Duration::ZERO)),
        Duration::ZERO,
        Box::new(Instant::now),
    );
    let c = c.with_token_source(Arc::new(source));
    let _: serde_json::Value = c.get("/x").await.unwrap();
    assert_eq!(seen.recv().await.unwrap().as_deref(), Some("Bearer fixed"));
}

#[test]
fn bearer_token_file_with_no_token_reads_the_file_at_construction() {
    let dir = tempfile::tempdir().unwrap();
    let f = dir.path().join("token");
    // missing file and no bearer token: construction fails (round_trippers.go:303-308)
    assert!(ApiClient::new("http://x", false, None)
        .unwrap()
        .with_bearer_token_file(&f)
        .is_err());
    std::fs::write(&f, " tok \n").unwrap();
    let c = ApiClient::new("http://x", false, None)
        .unwrap()
        .with_bearer_token_file(&f)
        .unwrap();
    assert_eq!(c.get_token().map(String::as_str), Some("tok"));
}

#[test]
fn in_cluster_config_sets_bearer_token_file() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("token"), "t").unwrap();
    let c = ClientConfig::in_cluster_from(dir.path(), Some("10.0.0.1".into()), None).unwrap();
    assert_eq!(c.bearer_token_file, Some(dir.path().join("token")));
}

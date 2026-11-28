//! `ApiClient::get_stream` turns a non-2xx watch response into a typed
//! `StatusError` (rest/request.go `Request.Watch` -> `transformResponse`),
//! and retries 429 + `Retry-After` like every other verb.

use kubernetes_rs_client::api_status;
use kubernetes_rs_client::http::ApiClient;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

async fn serve(responses: Vec<(u16, &'static str, &'static str)>) -> (String, Arc<AtomicUsize>) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    tokio::spawn(async move {
        loop {
            let (mut s, _) = l.accept().await.unwrap();
            let n = h.fetch_add(1, Ordering::SeqCst);
            let (code, hdr, body) = responses[n.min(responses.len() - 1)];
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let _ = s.read(&mut buf).await;
                let r = format!(
                    "HTTP/1.1 {code} X\r\n{hdr}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = s.write_all(r.as_bytes()).await;
            });
        }
    });
    (format!("http://{addr}"), hits)
}

fn unwrap_err(r: Result<reqwest::Response, kubernetes_rs_client::http::GetError>) -> anyhow::Error {
    match r {
        Ok(_) => panic!("expected error"),
        Err(kubernetes_rs_client::http::GetError::Other(e)) => e,
        Err(e) => panic!("unexpected {e}"),
    }
}

#[tokio::test]
async fn http_retry_watch_gone_is_typed_status_error() {
    let body = r#"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"too old resource version","reason":"Expired","code":410}"#;
    let (url, _) = serve(vec![(410, "", body)]).await;
    let c = ApiClient::new(&url, false, None).unwrap();
    let err = unwrap_err(c.get_stream("/api/v1/pods?watch=true").await);
    assert!(api_status::is_resource_expired(&err) || api_status::is_gone(&err));
}

#[tokio::test]
async fn http_retry_watch_forbidden_without_status_body_uses_generic_reason() {
    let (url, _) = serve(vec![(403, "", "nope")]).await;
    let c = ApiClient::new(&url, false, None).unwrap();
    let err = unwrap_err(c.get_stream("/x").await);
    assert!(api_status::is_forbidden(&err), "{err:#}");
}

#[tokio::test]
async fn http_retry_watch_retries_429_with_retry_after() {
    let (url, hits) = serve(vec![(429, "Retry-After: 0\r\n", "{}"), (200, "", "")]).await;
    let c = ApiClient::new(&url, false, None).unwrap();
    assert!(c.get_stream("/x").await.is_ok());
    assert_eq!(hits.load(Ordering::SeqCst), 2);
}

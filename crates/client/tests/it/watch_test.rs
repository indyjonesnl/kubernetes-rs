use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_client::watch::{parse_watch_line, watch_stream, WatchEvent};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[test]
fn parses_added_modified_deleted_bookmark() {
    let added: WatchEvent<serde_json::Value> =
        parse_watch_line(r#"{"type":"ADDED","object":{"metadata":{"name":"a"}}}"#).unwrap();
    assert!(matches!(added, WatchEvent::Added(_)));
    let modified: WatchEvent<serde_json::Value> =
        parse_watch_line(r#"{"type":"MODIFIED","object":{}}"#).unwrap();
    assert!(matches!(modified, WatchEvent::Modified(_)));
    let deleted: WatchEvent<serde_json::Value> =
        parse_watch_line(r#"{"type":"DELETED","object":{}}"#).unwrap();
    assert!(matches!(deleted, WatchEvent::Deleted(_)));
    let bookmark: WatchEvent<serde_json::Value> =
        parse_watch_line(r#"{"type":"BOOKMARK","object":{"metadata":{"resourceVersion":"7"}}}"#)
            .unwrap();
    assert!(matches!(bookmark, WatchEvent::Bookmark(_)));
}

#[test]
fn rejects_garbage_line() {
    assert!(parse_watch_line::<serde_json::Value>("not json").is_err());
}

#[test]
fn error_envelope_surfaces_status_body() {
    // The api-server delivers compacted-RV failures as an in-stream ERROR
    // envelope (HTTP 200): {type:"ERROR", object:Status{code:410,
    // reason:"Expired", message:"too old resource version: X (Y)"}}.
    // parse_watch_line surfaces it as an ApiStatusError (apierrors.FromObject):
    // Display is the Status message (StatusError.Error()), the reason and
    // code are reachable through the api_status predicates.
    let line = r#"{"type":"ERROR","object":{"kind":"Status","status":"Failure","reason":"Expired","message":"too old resource version: 5 (100)","code":410}}"#;
    let err = parse_watch_line::<serde_json::Value>(line).unwrap_err();
    assert!(kubernetes_rs_client::api_status::is_resource_expired(&err));
    assert_eq!(err.to_string(), "too old resource version: 5 (100)");
}

/// A resourceVersion is opaque to clients and travels as an encoded query
/// parameter (`Request.URL`, client-go `rest/request.go:581`
/// `query.Encode()`): no byte of it may end the value or start another.
#[tokio::test]
async fn watch_encodes_the_resource_version() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut req = Vec::new();
        let mut chunk = [0u8; 1024];
        while !req.windows(4).any(|w| w == b"\r\n\r\n") {
            let n = sock.read(&mut chunk).await.unwrap();
            assert_ne!(n, 0, "request cut short");
            req.extend_from_slice(&chunk[..n]);
        }
        sock.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        String::from_utf8(req).unwrap()
    });
    let client = ApiClient::new(&base, true, None).unwrap();
    let _stream = watch_stream::<serde_json::Value>(&client, "/api/v1/pods", Some("a&b=c+d %"))
        .await
        .unwrap();
    let req = server.await.unwrap();
    assert_eq!(
        req.lines().next().unwrap(),
        "GET /api/v1/pods?watch=true&resourceVersion=a%26b%3Dc%2Bd+%25 HTTP/1.1"
    );
}

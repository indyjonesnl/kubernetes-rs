//! `http.ServeContent` as the OpenAPI handlers use it (Go `net/http/fs.go`).

use std::time::{Duration, UNIX_EPOCH};

use axum::http::{header, HeaderMap, HeaderName, StatusCode};
use axum::response::Response;
use kubernetes_rs_apiserver_handlers_openapi::serve_content::{last_modified, serve_content};

/// `Sun, 06 Nov 1994 08:49:37 GMT`, plus a sub-second part.
const AT: &str = "Sun, 06 Nov 1994 08:49:37 GMT";
const LATER: &str = "Sun, 06 Nov 1994 08:49:38 GMT";
const EARLIER: &str = "Sun, 06 Nov 1994 08:49:36 GMT";

fn serve(request: &[(HeaderName, &str)]) -> Response {
    let mut headers = HeaderMap::new();
    for (name, value) in request {
        headers.insert(name.clone(), value.parse().unwrap());
    }
    let modified = UNIX_EPOCH + Duration::from_millis(784_111_777_500);
    serve_content(&headers, "abc", modified, || {
        ("application/json", b"0123456789".to_vec())
    })
}

async fn body(response: Response) -> String {
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    String::from_utf8(bytes.to_vec()).unwrap()
}

#[tokio::test]
async fn a_document_carries_last_modified() {
    let response = serve(&[]);
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[header::LAST_MODIFIED], AT);
    assert_eq!(response.headers()[header::ETAG], "\"abc\"");
    assert_eq!(response.headers()[header::ACCEPT_RANGES], "bytes");
    assert_eq!(body(response).await, "0123456789");
}

#[test]
fn preconditions_follow_check_preconditions() {
    let status = |request: &[(HeaderName, &str)]| serve(request).status();
    for at in [AT, LATER] {
        let response = serve(&[(header::IF_MODIFIED_SINCE, at)]);
        assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
        assert!(!response.headers().contains_key(header::LAST_MODIFIED));
        assert!(!response.headers().contains_key(header::CONTENT_TYPE));
    }
    for stale in [EARLIER, "not a date"] {
        assert_eq!(
            status(&[(header::IF_MODIFIED_SINCE, stale)]),
            StatusCode::OK
        );
    }
    // If-None-Match wins over If-Modified-Since.
    assert_eq!(
        status(&[
            (header::IF_NONE_MATCH, "\"other\""),
            (header::IF_MODIFIED_SINCE, AT)
        ]),
        StatusCode::OK
    );
    assert_eq!(
        status(&[(header::IF_NONE_MATCH, "\"other\", W/\"abc\"")]),
        StatusCode::NOT_MODIFIED
    );
    assert_eq!(
        status(&[(header::IF_MATCH, "\"other\"")]),
        StatusCode::PRECONDITION_FAILED
    );
    assert_eq!(
        status(&[(header::IF_UNMODIFIED_SINCE, EARLIER)]),
        StatusCode::PRECONDITION_FAILED
    );
}

#[tokio::test]
async fn ranges_follow_parse_range() {
    let response = serve(&[(header::RANGE, "bytes=2-4")]);
    assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(response.headers()[header::CONTENT_RANGE], "bytes 2-4/10");
    assert_eq!(body(response).await, "234");

    let response = serve(&[(header::RANGE, "bytes=-3")]);
    assert_eq!(body(response).await, "789");

    let response = serve(&[(header::RANGE, "bytes=20-")]);
    assert_eq!(response.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(response.headers()[header::CONTENT_RANGE], "bytes */10");

    let response = serve(&[(header::RANGE, "bytes=2-4"), (header::IF_RANGE, "\"old\"")]);
    assert_eq!(response.status(), StatusCode::OK);
}

#[test]
fn last_modified_changes_only_with_the_content() {
    let first = last_modified("/openapi/test", "a");
    std::thread::sleep(Duration::from_millis(10));
    assert_eq!(last_modified("/openapi/test", "a"), first);
    assert!(last_modified("/openapi/test", "b") > first);
}

#[test]
fn a_failed_precondition_keeps_etag_and_last_modified() {
    for request in [
        (header::IF_MATCH, "\"other\""),
        (header::IF_UNMODIFIED_SINCE, EARLIER),
    ] {
        let response = serve(&[request]);
        assert_eq!(response.status(), StatusCode::PRECONDITION_FAILED);
        assert_eq!(response.headers()[header::ETAG], "\"abc\"");
        assert_eq!(response.headers()[header::LAST_MODIFIED], AT);
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
    }
    let response = serve(&[(header::IF_NONE_MATCH, "\"abc\"")]);
    assert!(!response.headers().contains_key(header::CONTENT_TYPE));
    assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
    assert!(!response.headers().contains_key(header::LAST_MODIFIED));
}

#[tokio::test]
async fn if_range_takes_the_modification_date() {
    let response = serve(&[(header::RANGE, "bytes=2-4"), (header::IF_RANGE, AT)]);
    assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
    for stale in [EARLIER, LATER] {
        let response = serve(&[(header::RANGE, "bytes=2-4"), (header::IF_RANGE, stale)]);
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(body(response).await, "0123456789");
    }
}

#[tokio::test]
async fn several_malformed_and_empty_ranges() {
    let response = serve(&[(header::RANGE, "bytes=0-1,4-5")]);
    assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
    let content_type = response.headers()[header::CONTENT_TYPE]
        .to_str()
        .unwrap()
        .to_string();
    let boundary = content_type
        .strip_prefix("multipart/byteranges; boundary=")
        .unwrap();
    let part = |range: &str, data: &str| {
        format!("--{boundary}\r\nContent-Range: bytes {range}/10\r\nContent-Type: application/json\r\n\r\n{data}")
    };
    let expected = format!(
        "{}\r\n{}\r\n--{boundary}--\r\n",
        part("0-1", "01"),
        part("4-5", "45")
    );
    assert_eq!(body(response).await, expected);

    for malformed in ["lines=1-2", "bytes=a-b", "bytes=4-2", "bytes=--1"] {
        let response = serve(&[(header::RANGE, malformed)]);
        assert_eq!(response.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(body(response).await, "invalid range\n");
    }
    // Only separators: no range.
    let response = serve(&[(header::RANGE, "bytes=, ,")]);
    assert_eq!(response.status(), StatusCode::OK);
}

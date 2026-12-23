//! Ports of `apimachinery/pkg/util/net/http_test.go` (TestParseWarningHeader,
//! TestParseWarningHeaders) and `client-go/rest/warnings_test.go`
//! (TestWarningWriter / default handler). Non-UTF-8 byte cases cannot be
//! expressed with `&str` and are not ported.

use kubernetes_rs_client::warnings::*;
use std::sync::{Arc, Mutex};

/// Tests that replace the process-wide default handler hold this for their
/// whole body, so concurrent tests do not see each other's handler.
static DEFAULT_HANDLER_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn wh(code: i32, text: &str) -> WarningHeader {
    WarningHeader {
        code,
        agent: "-".into(),
        text: text.into(),
    }
}

#[test]
fn warnings_parse_header_errors() {
    let cases = [
        ("", "fewer than 3 segments"),
        ("A B", "fewer than 3 segments"),
        (r#"1 - "text""#, "not 3 digits"),
        (r#"A - "text""#, "not 3 digits"),
        (
            r#"  299 - "text\"\\\a\b\c"  "Tue, 15 Nov 1994 08:12:31 GMT "#,
            "unterminated date segment",
        ),
        (
            r#"  299 - "text\"\\\a\b\c"  "Tue, 15 Nov 1994 08:12:31 GMT" other"#,
            "unexpected token after warn-date",
        ),
        ("  299 agent\u{0}name \"text\"", "invalid agent"),
        ("  299 - \"text\u{0}\"content", "invalid text"),
    ];
    for (h, want) in cases {
        let e = parse_warning_header(h).unwrap_err();
        assert!(e.contains(want), "{h:?}: {e} !~ {want}");
    }
}

#[test]
fn warnings_parse_header_ok() {
    let cases: Vec<(&str, WarningHeader, &str)> = vec![
        (r#"299 - "text""#, wh(299, "text"), ""),
        (r#"299 - "text\"\\\a\b\c""#, wh(299, r#"text"\abc"#), ""),
        (r#"321 - "text""#, wh(321, "text"), ""),
        (
            r#"299 - "=?iso-8859-1?q?this=20is=20some=20text?=""#,
            wh(299, "this is some text"),
            "",
        ),
        (
            r#"299 - "=?UTF-8?B?VGhpcyBpcyBhIGhvcnNleTog8J+Qjg==?= And =?UTF-8?B?VGhpcyBpcyBhIGhvcnNleTog8J+Qjg==?=""#,
            wh(
                299,
                "This is a horsey: \u{1f40e} And This is a horsey: \u{1f40e}",
            ),
            "",
        ),
        (
            r#"299 - "=?UTF-8?Q?This is a \"horsey\": =F0=9F=90=8E?=""#,
            wh(299, "This is a \"horsey\": \u{1f40e}"),
            "",
        ),
        (
            r#"299 - "=?UTF-9?Q?This is a horsey: =F0=9F=90=8E?=""#,
            wh(299, "=?UTF-9?Q?This is a horsey: =F0=9F=90=8E?="),
            "",
        ),
        (r#"  299 - "text\"\\\a\b\c"  "#, wh(299, r#"text"\abc"#), ""),
        (
            r#"  299 - "text\"\\\a\b\c"  "Tue, 15 Nov 1994 08:12:31 GMT" "#,
            wh(299, r#"text"\abc"#),
            "",
        ),
        (
            r#"  299 - "text\"\\\a\b\c"  "Tue, 15 Nov 1994 08:12:31 GMT" , "#,
            wh(299, r#"text"\abc"#),
            "",
        ),
        (
            r#"  299 - "text\"\\\a\b\c"  , "#,
            wh(299, r#"text"\abc"#),
            "",
        ),
        (
            r#"  299 - "text\"\\\a\b\c"  "Tue, 15 Nov 1994 08:12:31 GMT" , remainder "#,
            wh(299, r#"text"\abc"#),
            "remainder",
        ),
        (
            r#"  299 - "text\"\\\a\b\c"  ,remainder text,second remainder"#,
            wh(299, r#"text"\abc"#),
            "remainder text,second remainder",
        ),
        (
            " 299 - \"Test of I\u{f1}t\u{eb}rn\u{e2}ti\u{f4}n\u{e0}liz\u{e6}ti\u{f8}n,\u{1f49d}\" ",
            wh(
                299,
                "Test of I\u{f1}t\u{eb}rn\u{e2}ti\u{f4}n\u{e0}liz\u{e6}ti\u{f8}n,\u{1f49d}",
            ),
            "",
        ),
    ];
    for (h, want, rem) in cases {
        let (got, r) = parse_warning_header(h).unwrap_or_else(|e| panic!("{h:?}: {e}"));
        assert_eq!(got, want, "{h:?}");
        assert_eq!(r, rem, "{h:?}");
    }
}

#[test]
fn warnings_parse_headers_multi_with_error() {
    let (none, errs) = parse_warning_headers(&[]);
    assert!(none.is_empty() && errs.is_empty());
    let headers: Vec<String> = [
        r#"299 - "warning 1.1",299 - "warning 1.2""#,
        r#"299 - "warning 2", 299 - "warning unquoted"#,
        r#" 299 - "warning 3.1" ,  299 - "warning 3.2" "#,
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    let (got, errs) = parse_warning_headers(&headers);
    assert_eq!(
        got,
        vec![
            wh(299, "warning 1.1"),
            wh(299, "warning 1.2"),
            wh(299, "warning 2"),
            wh(299, "warning 3.1"),
            wh(299, "warning 3.2"),
        ]
    );
    assert_eq!(
        errs,
        vec!["invalid warning header: invalid quoted string: missing closing quote"]
    );
}

#[derive(Clone, Default)]
struct Buf(Arc<Mutex<Vec<u8>>>);
impl std::io::Write for Buf {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[test]
fn warnings_writer_dedupe_color_and_count() {
    let buf = Buf::default();
    let w = WarningWriter::new(
        buf.clone(),
        WarningWriterOptions {
            deduplicate: true,
            color: false,
        },
    );
    w.handle_warning_header(299, "-", "a");
    w.handle_warning_header(299, "-", "a");
    w.handle_warning_header(299, "-", "b");
    w.handle_warning_header(199, "-", "ignored");
    w.handle_warning_header(299, "-", "");
    assert_eq!(w.warning_count(), 2);
    assert_eq!(
        String::from_utf8(buf.0.lock().unwrap().clone()).unwrap(),
        "Warning: a\nWarning: b\n"
    );

    let buf = Buf::default();
    let w = WarningWriter::new(
        buf.clone(),
        WarningWriterOptions {
            deduplicate: false,
            color: true,
        },
    );
    w.handle_warning_header(299, "-", "a");
    w.handle_warning_header(299, "-", "a");
    assert_eq!(w.warning_count(), 2);
    assert_eq!(
        String::from_utf8(buf.0.lock().unwrap().clone()).unwrap(),
        "\u{1b}[33;1mWarning:\u{1b}[0m a\n\u{1b}[33;1mWarning:\u{1b}[0m a\n"
    );
}

#[test]
fn warnings_handle_warnings_feeds_handler() {
    let buf = Buf::default();
    let w = WarningWriter::new(buf.clone(), WarningWriterOptions::default());
    let parsed = handle_warnings(&[r#"299 - "x", 299 - "y""#.to_string()], Some(&w));
    assert_eq!(parsed.len(), 2);
    assert_eq!(w.warning_count(), 2);
    // NoWarnings discards.
    handle_warnings(&[r#"299 - "x""#.to_string()], Some(&NoWarnings));
}

// TestDefaultWarningHandler: a default exists; it can be replaced and cleared.
#[test]
fn warnings_default_handler_set_and_clear() {
    let _g = DEFAULT_HANDLER_LOCK.blocking_lock();
    assert!(get_default_warning_handler().is_some());
    let buf = Buf::default();
    let w = Arc::new(WarningWriter::new(
        buf.clone(),
        WarningWriterOptions::default(),
    ));
    set_default_warning_handler(Some(w.clone()));
    handle_warnings(&[r#"299 - "via default""#.to_string()], None);
    assert_eq!(w.warning_count(), 1);
    set_default_warning_handler(None);
    assert!(get_default_warning_handler().is_none());
    set_default_warning_handler(Some(Arc::new(WarningLogger)));
}

/// request.go:842 `handleWarnings(resp.Header, r.warningHandler)`: `Warning`
/// response headers reach the client's handler, deduplicated by the writer.
#[tokio::test]
async fn response_warning_headers_reach_the_client_handler() {
    use kubernetes_rs_client::http::ApiClient;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        loop {
            let (mut sock, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                let _ = sock.read(&mut buf).await;
                let resp = "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\nwarning: 299 - \"v1 Foo is deprecated\"\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}";
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });

    struct Collect(Arc<Mutex<Vec<(i32, String)>>>);
    impl WarningHandler for Collect {
        fn handle_warning_header(&self, code: i32, _agent: &str, text: &str) {
            self.0.lock().unwrap().push((code, text.to_string()));
        }
    }
    let seen = Arc::new(Mutex::new(Vec::new()));
    let c = ApiClient::new(&url, false, None)
        .unwrap()
        .with_warning_handler(Arc::new(Collect(seen.clone())));
    let _: serde_json::Value = c.get("/x").await.unwrap();
    assert_eq!(
        *seen.lock().unwrap(),
        vec![(299, "v1 Foo is deprecated".to_string())]
    );
}

/// A one-response-per-connection server returning `status` with the given
/// raw extra header lines.
async fn spawn_warning_server(status: &'static str, headers: &'static str) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        loop {
            let (mut sock, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                let _ = sock.read(&mut buf).await;
                let resp = format!(
                    "HTTP/1.1 {status}\r\ncontent-type: application/json\r\n{headers}content-length: 2\r\nconnection: close\r\n\r\n{{}}"
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });
    url
}

/// `handleWarnings` runs for every response, whatever its status
/// (request.go:842 is before the status switch), and for every `Warning`
/// header line; the deduplicating writer counts distinct messages across
/// requests.
#[tokio::test]
async fn warnings_on_error_responses_multiple_headers_and_dedupe() {
    use kubernetes_rs_client::http::ApiClient;
    let url = spawn_warning_server(
        "404 Not Found",
        "warning: 299 - \"first\"\r\nwarning: 299 - \"second\", 299 - \"first\"\r\n",
    )
    .await;
    let buf = Buf::default();
    let w = Arc::new(WarningWriter::new(
        buf.clone(),
        WarningWriterOptions {
            deduplicate: true,
            color: false,
        },
    ));
    let c = ApiClient::new(&url, false, None)
        .unwrap()
        .with_warning_handler(w.clone());
    assert!(c.get::<serde_json::Value>("/x").await.is_err());
    assert!(c.get::<serde_json::Value>("/x").await.is_err());
    assert_eq!(w.warning_count(), 2);
    assert_eq!(
        String::from_utf8(buf.0.lock().unwrap().clone()).unwrap(),
        "Warning: first\nWarning: second\n"
    );
}

/// With no client handler the process default receives the warnings.
#[tokio::test]
async fn warnings_reach_the_default_handler_without_a_client_handler() {
    let _g = DEFAULT_HANDLER_LOCK.lock().await;
    use kubernetes_rs_client::http::ApiClient;
    let url = spawn_warning_server("200 OK", "warning: 299 - \"via default\"\r\n").await;
    let buf = Buf::default();
    let w = Arc::new(WarningWriter::new(
        buf.clone(),
        WarningWriterOptions::default(),
    ));
    set_default_warning_handler(Some(w.clone()));
    let c = ApiClient::new(&url, false, None).unwrap();
    let _: serde_json::Value = c.get("/x").await.unwrap();
    assert_eq!(w.warning_count(), 1);
    set_default_warning_handler(Some(Arc::new(WarningLogger)));
}

/// `Request.Watch` hands the watch response's `Warning` headers to
/// `handleWarnings` too (client-go `rest/request.go`).
#[tokio::test]
async fn warnings_on_watch_responses_reach_the_handler() {
    use kubernetes_rs_client::http::ApiClient;
    use kubernetes_rs_client::watch::watch_stream;

    struct Collect(Arc<Mutex<Vec<String>>>);
    impl WarningHandler for Collect {
        fn handle_warning_header(&self, _code: i32, _agent: &str, text: &str) {
            self.0.lock().unwrap().push(text.to_string());
        }
    }
    let url = spawn_warning_server("200 OK", "warning: 299 - \"watch is deprecated\"\r\n").await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let client = ApiClient::new(&url, false, None)
        .unwrap()
        .with_warning_handler(Arc::new(Collect(seen.clone())));

    let _stream = watch_stream::<serde_json::Value>(&client, "/api/v1/pods", None)
        .await
        .unwrap();

    assert_eq!(
        *seen.lock().unwrap(),
        vec!["watch is deprecated".to_string()]
    );
}

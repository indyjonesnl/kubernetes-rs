//! A syntax error anywhere in a request body wins over a typed-decode error from
//! an earlier member (an invalid base64 `[]byte` value). Go's `json.Unmarshal`
//! runs `checkValid` over the whole document before decoding any value
//! (vendor/sigs.k8s.io/json/internal/golang/encoding/json/decode.go:106).

use axum::http::StatusCode;
use kubernetes_rs_test_support::harness::TestApiServer;

const SECRET: &str =
    r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"s"},"data":{"k":"abcd="},"extra":}"#;
const CONFIGMAP: &str = r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"c"},"binaryData":{"k":"abcd="},"extra":}"#;
const SECRET_OK: &str =
    r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"s"},"data":{"k":"Zm9v"}}"#;
const CONFIGMAP_OK: &str =
    r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"c"},"binaryData":{"k":"Zm9v"}}"#;

async fn body_msg(
    srv: &TestApiServer,
    method: &str,
    uri: &str,
    body: &str,
) -> (StatusCode, String) {
    let (status, raw, _) = srv
        .send_bytes(
            method,
            uri,
            Some("application/json"),
            Some(body.as_bytes().to_vec()),
        )
        .await;
    (status, String::from_utf8_lossy(&raw).into_owned())
}

#[tokio::test]
async fn later_syntax_error_beats_earlier_bad_base64_on_create_and_update() {
    let srv = TestApiServer::new();
    for (kind, bad, ok, coll, name) in [
        ("Secret", SECRET, SECRET_OK, "secrets", "s"),
        ("ConfigMap", CONFIGMAP, CONFIGMAP_OK, "configmaps", "c"),
    ] {
        let base = format!("/api/v1/namespaces/default/{coll}");
        let (st, msg) = body_msg(&srv, "POST", &base, bad).await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{kind} create: {msg}");
        assert!(!msg.contains("illegal base64"), "{kind} create: {msg}");

        let (st, msg) = body_msg(&srv, "POST", &base, ok).await;
        assert_eq!(st, StatusCode::CREATED, "{kind} seed: {msg}");

        let (st, msg) = body_msg(&srv, "PUT", &format!("{base}/{name}"), bad).await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{kind} update: {msg}");
        assert!(!msg.contains("illegal base64"), "{kind} update: {msg}");

        // Without the syntax error the base64 error is still reported.
        let only_b64 = bad.replace(r#","extra":}"#, "}");
        let (st, msg) = body_msg(&srv, "PUT", &format!("{base}/{name}"), &only_b64).await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{kind} update b64: {msg}");
        assert!(msg.contains("illegal base64"), "{kind} update b64: {msg}");
    }
}

#[tokio::test]
async fn invalid_utf8_after_bad_base64_still_reports_base64() {
    let srv = TestApiServer::new();
    let mut body =
        br#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"s"},"data":{"k":"abcd="},"x":""#
            .to_vec();
    body.push(0xff);
    body.extend_from_slice(br#""}"#);
    let (st, raw, _) = srv
        .send_bytes(
            "POST",
            "/api/v1/namespaces/default/secrets",
            Some("application/json"),
            Some(body),
        )
        .await;
    let msg = String::from_utf8_lossy(&raw);
    assert_eq!(st, StatusCode::BAD_REQUEST, "{msg}");
    assert!(msg.contains("illegal base64"), "{msg}");
}

/// Go's scanner only checks the syntax of a \uXXXX escape; `unquote` then
/// replaces an unpaired surrogate with U+FFFD (decode.go `unquoteBytes`), so
/// it is not an error and the earlier bad base64 value is still reported.
#[tokio::test]
async fn unpaired_surrogate_after_bad_base64_still_reports_base64() {
    let srv = TestApiServer::new();
    let base = "/api/v1/namespaces/default/secrets";
    let (st, msg) = body_msg(&srv, "POST", base, SECRET_OK).await;
    assert_eq!(st, StatusCode::CREATED, "seed: {msg}");
    for escape in [r"\ud800", r"\udfff"] {
        let body = format!(
            r#"{{"apiVersion":"v1","kind":"Secret","metadata":{{"name":"s"}},"data":{{"k":"abcd="}},"extra":"{escape}"}}"#
        );
        for (method, url) in [("POST", base.to_string()), ("PUT", format!("{base}/s"))] {
            let (st, msg) = body_msg(&srv, method, &url, &body).await;
            assert_eq!(st, StatusCode::BAD_REQUEST, "{method} {escape}: {msg}");
            assert!(msg.contains("illegal base64"), "{method} {escape}: {msg}");
        }
    }
}

#[tokio::test]
async fn unpaired_surrogate_alone_is_accepted() {
    let srv = TestApiServer::new();
    let body = r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"s","annotations":{"a":"\ud800x","b":"\ud83d\ude00","c":"\\ud800"}}}"#;
    let (st, msg) = body_msg(&srv, "POST", "/api/v1/namespaces/default/secrets", body).await;
    assert_eq!(st, StatusCode::CREATED, "{msg}");
}

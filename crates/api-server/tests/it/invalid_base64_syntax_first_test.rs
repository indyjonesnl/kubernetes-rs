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

/// The body is decoded once into the typed object upstream (create.go:133), so
/// a value shadowed by a later duplicate key is still decoded: its error is
/// reported under every `fieldValidation`.
#[tokio::test]
async fn bad_base64_shadowed_by_a_duplicate_key_is_reported() {
    let srv = TestApiServer::new();
    let body = r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"s"},"data":{"k":"!","k":"Zm9v"}}"#;
    for query in ["", "?fieldValidation=Strict", "?fieldValidation=Ignore"] {
        let url = format!("/api/v1/namespaces/default/secrets{query}");
        let (st, msg) = body_msg(&srv, "POST", &url, body).await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{query}: {msg}");
        assert!(msg.contains("illegal base64"), "{query}: {msg}");
    }
    // A duplicate with no decode error keeps the last value, warned by default.
    let ok = r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"s"},"data":{"k":"Zm9v","k":"YmFy"}}"#;
    let (st, msg) = body_msg(&srv, "POST", "/api/v1/namespaces/default/secrets", ok).await;
    assert_eq!(st, StatusCode::CREATED, "{msg}");
    assert!(msg.contains(r#""k":"YmFy""#), "{msg}");
}

/// A repeated struct field does not end the upstream decode: shadowed values
/// elsewhere, and the shadowed field itself, still report their errors.
#[tokio::test]
async fn a_duplicated_struct_field_does_not_hide_shadowed_errors() {
    let srv = TestApiServer::new();
    let url = "/api/v1/namespaces/default/secrets";
    let body = r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"a","name":"s"},"data":{"k":"!","k":"Zm9v"}}"#;
    let (st, msg) = body_msg(&srv, "POST", url, body).await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{msg}");
    assert!(msg.contains("illegal base64"), "{msg}");

    let body = r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":1,"name":"s"}}"#;
    let (st, msg) = body_msg(&srv, "POST", url, body).await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{msg}");

    // Nothing wrong in the shadowed members: the last ones win.
    let body = r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"a","name":"s"},"data":{"k":"Zm9v","k":"YmFy"}}"#;
    let (st, msg) = body_msg(&srv, "POST", url, body).await;
    assert_eq!(st, StatusCode::CREATED, "{msg}");
}

/// The first bad value in document order is the one reported, also when the
/// member that wins is bad too.
#[tokio::test]
async fn the_first_bad_value_in_document_order_is_reported() {
    let srv = TestApiServer::new();
    let url = "/api/v1/namespaces/default/secrets";
    for body in [
        r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"s"},"data":{"k":"Zm9v!","k":"!"}}"#,
        r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"s"},"data":{"z":"Zm9v!","a":"!","a":"Zm9v"}}"#,
    ] {
        let (st, msg) = body_msg(&srv, "POST", url, body).await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{msg}");
        assert!(msg.contains("input byte 4"), "{msg}");
    }
}

/// A repeated struct member decodes into what the earlier one built, a map
/// keeps its other keys, and `null` leaves a struct alone (decode.go
/// `object`, `literalStore`).
#[tokio::test]
async fn repeated_members_merge_as_in_go() {
    let srv = TestApiServer::new();
    let body = r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"s","labels":{"a":"1","b":"1"}},"metadata":{"labels":{"b":"2"}},"metadata":null,"data":{"x":"Zm9v"},"data":{"y":"YmFy"}}"#;
    let (st, msg) = body_msg(&srv, "POST", "/api/v1/namespaces/default/secrets", body).await;
    assert_eq!(st, StatusCode::CREATED, "{msg}");
    let created: serde_json::Value = serde_json::from_str(&msg).unwrap();
    assert_eq!(created["metadata"]["name"], "s", "{msg}");
    assert_eq!(created["metadata"]["labels"]["a"], "1", "{msg}");
    assert_eq!(created["metadata"]["labels"]["b"], "2", "{msg}");
    assert_eq!(created["data"]["x"], "Zm9v", "{msg}");
    assert_eq!(created["data"]["y"], "YmFy", "{msg}");
}

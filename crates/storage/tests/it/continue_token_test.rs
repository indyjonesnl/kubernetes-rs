//! `storage.EncodeContinue` / `DecodeContinue` (apiserver/pkg/storage/continue.go),
//! ported from `continue_test.go` `Test_decodeContinue`. The key prefix is `""`
//! here: our start keys are already relative to the resource prefix.

use base64::Engine;
use kubernetes_rs_storage::{decode_default_token, encode_default_token};

fn encode_or_die(version: &str, rv: i64, start: &str) -> String {
    let json = serde_json::json!({"v": version, "rv": rv, "start": start});
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(serde_json::to_vec(&json).unwrap())
}

#[test]
fn valid_and_root() {
    let t = decode_default_token(&encode_or_die("meta.k8s.io/v1", 1, "key")).unwrap();
    assert_eq!((t.start_key.as_str(), t.compacted_at), ("key", Some(1)));
    let t = decode_default_token(&encode_or_die("meta.k8s.io/v1", 1, "/")).unwrap();
    assert_eq!((t.start_key.as_str(), t.compacted_at), ("", Some(1)));
}

#[test]
fn errors_match_upstream() {
    let cases: [(&str, i64, &str, &str); 8] = [
        (
            "",
            1,
            "key",
            "server does not recognize this encoded version",
        ),
        (
            "v1",
            1,
            "key",
            "server does not recognize this encoded version",
        ),
        (
            "meta.k8s.io/v1",
            0,
            "key",
            "incorrect encoded start resourceVersion",
        ),
        ("meta.k8s.io/v1", 1, "", "encoded start key empty"),
        (
            "meta.k8s.io/v1",
            1,
            "../key",
            "continue key is not valid: ../key",
        ),
        (
            "meta.k8s.io/v1",
            1,
            "./key",
            "continue key is not valid: ./key",
        ),
        ("meta.k8s.io/v1", 1, "./../key", "continue key is not valid"),
        (
            "meta.k8s.io/v1",
            1,
            "key/../..",
            "continue key is not valid",
        ),
    ];
    for (v, rv, start, want) in cases {
        let e = decode_default_token(&encode_or_die(v, rv, start)).unwrap_err();
        assert!(e.to_string().contains(want), "{v:?} {start:?}: {e}");
    }
    assert!(decode_default_token("%%%").is_err());
    assert!(decode_default_token("c1:42:default/foo").is_err());
}

#[test]
fn round_trip_and_wire_shape() {
    let tok = encode_default_token("default/foo", 42);
    let raw = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(&tok)
        .unwrap();
    assert_eq!(
        String::from_utf8(raw).unwrap(),
        r#"{"v":"meta.k8s.io/v1","rv":42,"start":"default/foo"}"#
    );
    let d = decode_default_token(&tok).unwrap();
    assert_eq!(
        (d.start_key.as_str(), d.compacted_at),
        ("default/foo", Some(42))
    );
    // the -1 "inconsistent" token survives (only rv == 0 is invalid)
    let d = decode_default_token(&encode_default_token("a", -1)).unwrap();
    assert_eq!(d.compacted_at, Some(-1));
}

/// Go's `json.Unmarshal` decodes `null` into the zero value, so a null field
/// reaches the same errors as an absent one (continue.go DecodeContinue).
#[test]
fn json_null_fields_decode_to_zero_value() {
    let enc = |v: &str| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(v.as_bytes());
    let err = |v: &str| decode_default_token(&enc(v)).unwrap_err().to_string();
    assert!(err(r#"{"v":null,"rv":1,"start":"key"}"#)
        .contains("server does not recognize this encoded version"));
    assert!(err(r#"{"v":"meta.k8s.io/v1","rv":null,"start":"key"}"#)
        .contains("incorrect encoded start resourceVersion"));
    assert!(
        err(r#"{"v":"meta.k8s.io/v1","rv":1,"start":null}"#).contains("encoded start key empty")
    );
}

fn raw(json: &str) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(json)
}

/// `DecodeContinue` uses `json.Unmarshal` (continue.go:56): names fold case,
/// the last duplicate wins, `null` is a no-op, unknown fields are ignored.
#[test]
fn decodes_as_go_encoding_json() {
    for json in [
        r#"{"V":"meta.k8s.io/v1","RV":42,"START":"k"}"#,
        r#"{"v":"v0","rv":1,"start":"a","v":"meta.k8s.io/v1","Rv":42,"\u017ftart":"k"}"#,
        r#"{"v":"meta.k8s.io/v1","rv":42,"start":"k","rv":null,"V":null,"x":[{"y":1}]}"#,
    ] {
        let t = decode_default_token(&raw(json)).unwrap_or_else(|e| panic!("{json}: {e}"));
        assert_eq!(
            (t.start_key.as_str(), t.compacted_at),
            ("k", Some(42)),
            "{json}"
        );
    }
}

#[test]
fn rejects_what_go_encoding_json_rejects() {
    for json in [
        "[]",
        "1",
        r#"{"v":"meta.k8s.io/v1","rv":1.0,"start":"k"}"#,
        r#"{"v":"meta.k8s.io/v1","rv":"1","start":"k"}"#,
        r#"{"v":"meta.k8s.io/v1","rv":1,"start":"k"}{}"#,
    ] {
        let err = decode_default_token(&raw(json)).unwrap_err().to_string();
        assert!(err.contains("continue key is not valid: "), "{json}: {err}");
    }
    // A `null` document leaves the zero struct: an empty version.
    let err = decode_default_token(&raw("null")).unwrap_err().to_string();
    assert!(
        err.contains("does not recognize this encoded version"),
        "{err}"
    );
}

/// `unquoteBytes` turns invalid UTF-8 and unpaired surrogates into U+FFFD.
#[test]
fn replaces_invalid_text_as_go_does() {
    let start_of = |json: &[u8]| {
        let token = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(json);
        decode_default_token(&token).unwrap().start_key
    };
    let with_start = |start: &[u8]| {
        let head: &[u8] = br#"{"v":"meta.k8s.io/v1","rv":1,"start":""#;
        start_of(&[head, start, br#""}"#].concat())
    };
    assert_eq!(with_start(b"a\xff\xfeb"), "a\u{fffd}\u{fffd}b");
    assert_eq!(with_start(br"a\ud800b"), "a\u{fffd}b");
    assert_eq!(with_start(br"\udc00\ud800"), "\u{fffd}\u{fffd}");
    assert_eq!(with_start(br"\ud800\ud83d\ude00"), "\u{fffd}\u{1f600}");
    // An escaped backslash does not start an escape.
    assert_eq!(with_start(br"\\ud800"), r"\ud800");
}

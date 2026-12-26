//! `extract_rv_from_json`, which reads the resourceVersion of a raw watch event.

use kubernetes_rs_apiserver_handlers_core::watch::extract_rv_from_json;

/// Test that extract_rv_from_json extracts resourceVersion from valid JSON.
#[test]
fn test_extract_rv_from_valid_json() {
    let json = r#"{"metadata":{"name":"test","resourceVersion":"42"}}"#;
    assert_eq!(extract_rv_from_json(json), Some("42".to_string()));
}

/// Test that extract_rv_from_json returns None for empty JSON.
#[test]
fn test_extract_rv_from_empty_json() {
    assert_eq!(extract_rv_from_json(""), None);
}

/// Test that extract_rv_from_json returns None for JSON without resourceVersion.
#[test]
fn test_extract_rv_from_json_without_rv() {
    let json = r#"{"metadata":{"name":"test"}}"#;
    assert_eq!(extract_rv_from_json(json), None);
}

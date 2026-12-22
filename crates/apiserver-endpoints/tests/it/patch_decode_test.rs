//! The strategic merge patch body is decoded into a `map[string]interface{}`
//! before it is applied (apiserver patch.go:559-570 `strategicPatchObject`):
//! a body that is not a JSON object is a 400, and `null` decodes to a nil map
//! (an empty patch), so the stored object is returned unchanged.

use kubernetes_rs_apiserver_core::patch::PatchType;
use kubernetes_rs_apiserver_endpoints::endpoints::handlers::patch::decode_patch_document;
use kubernetes_rs_common::Error;
use serde_json::json;
use std::collections::HashMap;

fn decode(body: &str) -> kubernetes_rs_common::Result<serde_json::Value> {
    decode_patch_document(
        &HashMap::new(),
        &PatchType::StrategicMergePatch,
        body.as_bytes(),
    )
}

#[test]
fn strategic_patch_that_is_not_an_object_is_a_bad_request() {
    for body in ["[1]", "1", "\"x\"", "true"] {
        assert!(
            matches!(decode(body), Err(Error::BadRequest(_))),
            "{body}: {:?}",
            decode(body)
        );
    }
}

#[test]
fn strategic_null_patch_is_an_empty_patch() {
    assert_eq!(decode("null").unwrap(), json!({}));
}

#[test]
fn strategic_object_patch_decodes_as_is() {
    assert_eq!(decode(r#"{"a":1}"#).unwrap(), json!({"a": 1}));
}

#[test]
fn json_and_merge_patch_bodies_are_not_narrowed() {
    for pt in [PatchType::JsonPatch, PatchType::JsonMergePatch] {
        assert_eq!(
            decode_patch_document(&HashMap::new(), &pt, b"[1]").unwrap(),
            json!([1])
        );
    }
}

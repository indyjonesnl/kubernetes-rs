//! #1667: the request-decode cascade (`decode_k8s_protobuf_request_body`) must
//! decode a real DaemonSet-controller ControllerRevision POST into the CR
//! wrapper — not hoist the inner DaemonSet from `data.raw` to the top level.
//! (decode_k8s_resource alone is correct; the bug is the cascade preferring an
//! extract that digs into the nested k8s\0-Unknown inside data.raw.)
use kubernetes_rs_middleware::decode_k8s_protobuf_request_body;

#[test]
fn controllerrevision_request_decodes_with_data() {
    let body = include_bytes!("../fixtures/controllerrevision_daemonset_post.bin");
    let json = decode_k8s_protobuf_request_body(body).expect("decodes");
    let v: serde_json::Value = serde_json::from_slice(&json).expect("decoded JSON");
    assert_eq!(
        v.pointer("/kind").and_then(|k| k.as_str()),
        Some("ControllerRevision"),
        "must decode the ControllerRevision, not the inner DaemonSet (got kind={:?})",
        v.pointer("/kind")
    );
    assert!(v.pointer("/data").is_some(), "data must be present");
}

// `Serializer.Decode` error cases (apimachinery/pkg/runtime/serializer/protobuf/
// protobuf_test.go, protobuf.go:115-137) as the request path sees them.

#[test]
fn request_body_empty_data_is_an_error() {
    assert_eq!(
        decode_k8s_protobuf_request_body(b""),
        Err("empty data".into())
    );
}

#[test]
fn request_body_without_prefix_is_an_error_not_an_empty_object() {
    let err = decode_k8s_protobuf_request_body(&[0x00, 0x01, 0x02, 0x03, 0x04]).unwrap_err();
    assert_eq!(
        err,
        "provided data does not appear to be a protobuf message, expected prefix [107 56 115 0]"
    );
    // Too short to hold the prefix.
    assert!(decode_k8s_protobuf_request_body(b"k8s").is_err());
}

#[test]
fn request_body_with_only_the_prefix_is_empty_body() {
    assert_eq!(
        decode_k8s_protobuf_request_body(b"k8s\0"),
        Err("empty body".into())
    );
}

#[test]
fn request_body_with_malformed_unknown_is_an_error() {
    // Truncated length-delimited field (field 1, claims 5 bytes, has 1).
    assert_eq!(
        decode_k8s_protobuf_request_body(b"k8s\0\x0a\x05a"),
        Err("unexpected EOF".into())
    );
    // Illegal wire type 6.
    assert_eq!(
        decode_k8s_protobuf_request_body(b"k8s\0\x0e"),
        Err("proto: illegal wireType 6".into())
    );
    // Truncated varint.
    assert_eq!(
        decode_k8s_protobuf_request_body(b"k8s\0\x08\x80"),
        Err("unexpected EOF".into())
    );
}

#[test]
fn request_body_garbage_inside_a_valid_envelope_is_not_stored_as_empty() {
    // Valid Unknown (TypeMeta{v1, NoSuchKind}, raw = junk): nothing can decode it.
    let tm = b"\x0a\x02v1\x12\x0aNoSuchKind";
    let mut body = b"k8s\0".to_vec();
    body.push(0x0a);
    body.push(tm.len() as u8);
    body.extend_from_slice(tm);
    body.extend_from_slice(&[0x12, 0x03, 0xff, 0xff, 0xff]);
    assert!(decode_k8s_protobuf_request_body(&body).is_err());
}

fn envelope(api_version: &str, kind: &str, raw: &[u8]) -> Vec<u8> {
    let mut tm = vec![0x0a, api_version.len() as u8];
    tm.extend_from_slice(api_version.as_bytes());
    tm.extend_from_slice(&[0x12, kind.len() as u8]);
    tm.extend_from_slice(kind.as_bytes());
    let mut body = b"k8s\0".to_vec();
    body.extend_from_slice(&[0x0a, tm.len() as u8]);
    body.extend_from_slice(&tm);
    body.extend_from_slice(&[0x12, raw.len() as u8]);
    body.extend_from_slice(raw);
    body
}

#[test]
fn request_body_surfaces_the_generated_unmarshal_error_of_a_known_kind() {
    // Pod.metadata (field 1) claims 5 bytes, has 1.
    assert_eq!(
        decode_k8s_protobuf_request_body(&envelope("v1", "Pod", &[0x0a, 0x05, b'a'])),
        Err("unexpected EOF".into())
    );
    // Pod.metadata sent as a varint.
    assert_eq!(
        decode_k8s_protobuf_request_body(&envelope("v1", "Pod", &[0x08, 0x01])),
        Err("proto: wrong wireType = 0 for field Metadata".into())
    );
    // Error inside a nested leaf (ObjectMeta.labels entry with wire type 6).
    assert_eq!(
        decode_k8s_protobuf_request_body(&envelope("v1", "Pod", &[0x0a, 0x03, 0x5a, 0x01, 0x0e])),
        Err("proto: illegal wireType 6".into())
    );
}

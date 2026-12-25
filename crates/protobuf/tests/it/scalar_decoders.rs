//! `Time` / `MicroTime` unmarshalling (`meta/v1/time_proto.go`,
//! `micro_time_proto.go`) and Go field names in wire type errors.

use kubernetes_rs_protobuf::ProtoRegistry;
use serde_json::json;

fn ld(field: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![(field << 3) | 2, body.len() as u8];
    out.extend_from_slice(body);
    out
}

/// `ObjectMeta.creationTimestamp` (field 8) holding `timestamp`.
fn created(timestamp: &[u8]) -> serde_json::Value {
    ProtoRegistry::new()
        .decode_message_checked("ObjectMeta", &ld(8, timestamp))
        .unwrap()
        .unwrap()["creationTimestamp"]
        .clone()
}

#[test]
fn time_is_zero_only_when_empty_and_drops_nanos() {
    assert_eq!(created(&[]), json!(null));
    // Seconds = 0, set explicitly: `time.Unix(0, 0)`, not the zero time.
    assert_eq!(created(&[0x08, 0x00]), json!("1970-01-01T00:00:00Z"));
    // Seconds = 1, Nanos = 5: nanos are ignored.
    assert_eq!(
        created(&[0x08, 0x01, 0x10, 0x05]),
        json!("1970-01-01T00:00:01Z")
    );
}

#[test]
fn wire_type_error_uses_the_go_field_name() {
    // ObjectMeta.uid (field 5) sent as a varint.
    let error = ProtoRegistry::new()
        .decode_message_checked("ObjectMeta", &[0x28, 0x01])
        .unwrap_err();
    assert_eq!(error.0, "proto: wrong wireType = 0 for field UID");
}

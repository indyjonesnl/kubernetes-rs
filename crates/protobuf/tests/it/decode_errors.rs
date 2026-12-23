//! P2-4: the schema decoder rejects what the generated `Unmarshal` of a Go message
//! rejects (`io.ErrUnexpectedEOF` = "unexpected EOF", "proto: illegal wireType N",
//! "illegal tag 0") instead of returning the part it had parsed.
use kubernetes_rs_protobuf::{DecodeError, PROTO_REGISTRY};

fn err(msg_type: &str, data: &[u8]) -> String {
    PROTO_REGISTRY
        .decode_message_checked(msg_type, data)
        .expect_err("malformed input must be an error")
        .to_string()
}

#[test]
fn truncated_length_delimited_field_is_unexpected_eof() {
    // ObjectMeta.name (field 1) claims 5 bytes, has 1.
    assert_eq!(err("ObjectMeta", &[0x0a, 0x05, b'a']), "unexpected EOF");
}

/// Tags for the unknown field 99 (`99 << 3 | wire`, two-byte varint).
const fn f99(wire: u8) -> [u8; 2] {
    let tag = 99u16 << 3 | wire as u16;
    [(tag & 0x7f) as u8 | 0x80, (tag >> 7) as u8]
}

#[test]
fn truncated_varint_and_fixed_values_are_unexpected_eof() {
    let [a, b] = f99(0);
    assert_eq!(err("ObjectMeta", &[a, b, 0x80]), "unexpected EOF");
    let [a, b] = f99(5);
    assert_eq!(err("ObjectMeta", &[a, b, 0x01, 0x02]), "unexpected EOF");
    let [a, b] = f99(1);
    assert_eq!(err("ObjectMeta", &[a, b, 0x01, 0x02]), "unexpected EOF");
    assert_eq!(err("ObjectMeta", &[0x80]), "unexpected EOF");
}

#[test]
fn unknown_wire_type_is_illegal_wire_type() {
    // Unknown field, wire types 6 and 7 (skipGenerated default arm).
    for w in [6u8, 7] {
        let [a, b] = f99(w);
        assert_eq!(
            err("ObjectMeta", &[a, b]),
            format!("proto: illegal wireType {w}")
        );
    }
    // Known field with wire type 6: the generated Unmarshal's per-field check.
    assert_eq!(
        err("ObjectMeta", &[0x0e]),
        "proto: wrong wireType = 6 for field Name"
    );
}

#[test]
fn known_field_with_wrong_wire_type_is_rejected() {
    // ObjectMeta.name (1, string) as varint: generated.pb.go ObjectMeta.Unmarshal.
    assert_eq!(
        err("ObjectMeta", &[0x08, 0x01]),
        "proto: wrong wireType = 0 for field Name"
    );
    // ObjectMeta.generation (7, int64) as length-delimited.
    assert_eq!(
        err("ObjectMeta", &[0x3a, 0x00]),
        "proto: wrong wireType = 2 for field Generation"
    );
    // Fixed-width on a string field.
    assert_eq!(
        err("ObjectMeta", &[0x0d, 1, 2, 3, 4]),
        "proto: wrong wireType = 5 for field Name"
    );
}

#[test]
fn end_group_tag_at_message_level_is_rejected() {
    // Checked before the field number (wiretype end group for non-group).
    assert_eq!(
        err("ObjectMeta", &[0x0c]),
        "proto: ObjectMeta: wiretype end group for non-group"
    );
    let [a, b] = f99(4);
    assert_eq!(
        err("ObjectMeta", &[a, b]),
        "proto: ObjectMeta: wiretype end group for non-group"
    );
}

#[test]
fn unknown_groups_are_skipped_including_nested() {
    let [s, s2] = f99(3);
    let [e, e2] = f99(4);
    // start, nested start, varint inside, end, end, then name="a".
    let data = [s, s2, s, s2, 0x08, 0x01, e, e2, e, e2, 0x0a, 0x01, b'a'];
    let v = PROTO_REGISTRY
        .decode_message_checked("ObjectMeta", &data)
        .unwrap()
        .unwrap();
    assert_eq!(v["name"], "a");
}

#[test]
fn unterminated_or_unbalanced_groups_are_errors() {
    let [s, s2] = f99(3);
    let [e, e2] = f99(4);
    // Group never closed: skipGenerated falls out of the loop.
    assert_eq!(err("ObjectMeta", &[s, s2, 0x08, 0x01]), "unexpected EOF");
    // Two opens, one close.
    assert_eq!(err("ObjectMeta", &[s, s2, s, s2, e, e2]), "unexpected EOF");
    // A stray end-group inside an unknown group's skipped body is fine only
    // when it matches; an extra one at message level is the non-group error.
    assert_eq!(
        err("ObjectMeta", &[s, s2, e, e2, e, e2]),
        "proto: ObjectMeta: wiretype end group for non-group"
    );
}

#[test]
fn varint_overflow_is_distinct_from_unexpected_eof() {
    // Eleven continuation bytes: shift reaches 64 -> ErrIntOverflowGenerated.
    let ten = [0xffu8; 10];
    assert_eq!(err("ObjectMeta", &ten), "proto: integer overflow");
    // Overflow in an unknown varint field's value.
    let [a, b] = f99(0);
    let mut v = vec![a, b];
    v.extend_from_slice(&ten);
    assert_eq!(err("ObjectMeta", &v), "proto: integer overflow");
    // Overflow in a length prefix.
    let mut v = vec![0x0a];
    v.extend_from_slice(&ten);
    assert_eq!(err("ObjectMeta", &v), "proto: integer overflow");
    // Nine continuation bytes then EOF is a truncation, not an overflow.
    assert_eq!(err("ObjectMeta", &[0xff; 9]), "unexpected EOF");
}

#[test]
fn negative_length_is_invalid_length() {
    // Length 2^63 does not fit a Go int: ErrInvalidLengthGenerated.
    let mut v = vec![0x0a];
    v.extend_from_slice(&[0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01]);
    assert_eq!(
        err("ObjectMeta", &v),
        "proto: negative length found during unmarshaling"
    );
}

#[test]
fn map_entries_follow_the_generated_unmarshal() {
    // ObjectMeta.labels is field 11. Entry {1: "k", 2: "v", unknown fixed32}:
    // the generated map loop skipGenerated's the unknown field (not an error).
    let entry = [0x0a, 1, b'k', 0x12, 1, b'v', 0x2d, 1, 2, 3, 4];
    let mut data = vec![0x5a, entry.len() as u8];
    data.extend_from_slice(&entry);
    let v = PROTO_REGISTRY
        .decode_message_checked("ObjectMeta", &data)
        .unwrap()
        .unwrap();
    assert_eq!(v["labels"]["k"], "v");
    // Entry field number 0 goes down the skip path too: skipGenerated reads
    // tag 0x00 (varint) then its value.
    let entry = [0x0a, 1, b'k', 0x00, 0x05];
    let mut data = vec![0x5a, entry.len() as u8];
    data.extend_from_slice(&entry);
    let v = PROTO_REGISTRY
        .decode_message_checked("ObjectMeta", &data)
        .unwrap()
        .unwrap();
    assert_eq!(v["labels"]["k"], "");
    // A truncated unknown field inside the entry is unexpected EOF.
    let entry = [0x0a, 1, b'k', 0x2d, 1, 2];
    let mut data = vec![0x5a, entry.len() as u8];
    data.extend_from_slice(&entry);
    assert_eq!(err("ObjectMeta", &data), "unexpected EOF");
    // Entry key with a varint wire type is still read as a length prefix
    // (no wire type check on key/value upstream): 0x08 0x01 -> 1-byte key.
    let entry = [0x08, 0x01, b'z'];
    let mut data = vec![0x5a, entry.len() as u8];
    data.extend_from_slice(&entry);
    let v = PROTO_REGISTRY
        .decode_message_checked("ObjectMeta", &data)
        .unwrap()
        .unwrap();
    assert_eq!(v["labels"]["z"], "");
}

#[test]
fn field_number_zero_is_an_illegal_tag() {
    assert_eq!(
        err("ObjectMeta", &[0x00, 0x00]),
        "proto: ObjectMeta: illegal tag 0 (wire type 0)"
    );
    // Upstream prints the whole tag varint as the "wire type".
    assert_eq!(
        err("ObjectMeta", &[0x05]),
        "proto: ObjectMeta: illegal tag 0 (wire type 5)"
    );
}

#[test]
fn errors_inside_nested_messages_propagate() {
    // Pod.metadata (field 1) holds a truncated ObjectMeta.
    assert_eq!(
        err("Pod", &[0x0a, 0x03, 0x0a, 0x05, b'a']),
        "unexpected EOF"
    );
}

#[test]
fn well_formed_messages_and_unknown_types_are_not_errors() {
    let ok = PROTO_REGISTRY
        .decode_message_checked("ObjectMeta", &[0x0a, 0x01, b'a'])
        .unwrap()
        .unwrap();
    assert_eq!(ok["name"], "a");
    assert_eq!(
        PROTO_REGISTRY.decode_message_checked("NoSuchType", &[0xff]),
        Ok(None)
    );
    assert_eq!(
        PROTO_REGISTRY.decode_message("ObjectMeta", &[0x0e]),
        None,
        "the Option form reports malformed input as None"
    );
    let _: DecodeError = DecodeError("x".into());
}

// Leaf helpers (map entries, Timestamp) follow the same generated-Unmarshal rules
// (k8s.io/apimachinery/pkg/apis/meta/v1/generated.pb.go Timestamp.Unmarshal, ObjectMeta labels loop).

#[test]
fn truncated_map_entry_is_unexpected_eof() {
    // ObjectMeta.labels (field 11) entry: key claims 5 bytes, has 1.
    assert_eq!(
        err("ObjectMeta", &[0x5a, 0x03, 0x0a, 0x05, b'a']),
        "unexpected EOF"
    );
    // entry cut inside a varint tag.
    assert_eq!(err("ObjectMeta", &[0x5a, 0x01, 0x80]), "unexpected EOF");
}

#[test]
fn illegal_wire_type_inside_map_entry_and_bytes_map_entry() {
    // Unknown field 3 inside the entry with wire type 6 (skipGenerated).
    assert_eq!(
        err("ObjectMeta", &[0x5a, 0x01, 0x1e]),
        "proto: illegal wireType 6"
    );
    // Secret.data (field 2) bytes-map entry with wire type 7.
    assert_eq!(
        err("Secret", &[0x12, 0x01, 0x1f]),
        "proto: illegal wireType 7"
    );
}

#[test]
fn timestamp_leaf_errors_surface() {
    // ObjectMeta.creationTimestamp (field 8): seconds varint truncated.
    assert_eq!(
        err("ObjectMeta", &[0x42, 0x02, 0x08, 0x80]),
        "unexpected EOF"
    );
    // field number zero inside the Timestamp.
    assert_eq!(
        err("ObjectMeta", &[0x42, 0x02, 0x00, 0x00]),
        "proto: Timestamp: illegal tag 0 (wire type 0)"
    );
    // Timestamp.seconds (field 1) with wire type 3: generated check.
    assert_eq!(
        err("ObjectMeta", &[0x42, 0x01, 0x0b]),
        "proto: wrong wireType = 3 for field Seconds"
    );
    // unknown field 3 with wire type 6 goes through skipGenerated.
    assert_eq!(
        err("ObjectMeta", &[0x42, 0x01, 0x1e]),
        "proto: illegal wireType 6"
    );
}

#[test]
fn well_formed_leaf_messages_still_decode() {
    let v = PROTO_REGISTRY
        .decode_message_checked(
            "ObjectMeta",
            &[0x5a, 0x06, 0x0a, 0x01, b'a', 0x12, 0x01, b'b'],
        )
        .unwrap()
        .unwrap();
    assert_eq!(v["labels"]["a"], "b");
}

/// The `runtime.Unknown` envelope goes through `Unknown.Unmarshal`
/// (runtime/generated.pb.go), not a lenient hand parse.
#[test]
fn the_envelope_is_decoded_as_unknown_unmarshal_does() {
    let envelope = |body: &[u8]| {
        let mut data = b"k8s\0".to_vec();
        data.extend_from_slice(body);
        PROTO_REGISTRY
            .try_decode_k8s_resource(&data)
            .expect_err("malformed envelope")
            .to_string()
    };
    assert_eq!(envelope(&[]), "empty body");
    // TypeMeta (1) as varint.
    assert_eq!(
        envelope(&[0x08, 0x01]),
        "proto: wrong wireType = 0 for field TypeMeta"
    );
    assert_eq!(
        envelope(&[0x02, 0x00]),
        "proto: Unknown: illegal tag 0 (wire type 2)"
    );
    // A Raw length that exceeds the buffer.
    assert_eq!(envelope(&[0x12, 0x05, 0x00]), "unexpected EOF");
}

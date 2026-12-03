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

#[test]
fn truncated_varint_and_fixed_values_are_unexpected_eof() {
    // generation (field 7, varint) cut inside the varint.
    assert_eq!(err("ObjectMeta", &[0x38, 0x80]), "unexpected EOF");
    // unknown fields 15 as fixed32 / fixed64 without enough bytes.
    assert_eq!(err("ObjectMeta", &[0x7d, 0x01, 0x02]), "unexpected EOF");
    assert_eq!(err("ObjectMeta", &[0x79, 0x01, 0x02]), "unexpected EOF");
    assert_eq!(err("ObjectMeta", &[0x80]), "unexpected EOF");
}

#[test]
fn unknown_wire_type_is_illegal_wire_type() {
    // unknown field 15, wire type 6.
    assert_eq!(err("ObjectMeta", &[0x7e]), "proto: illegal wireType 6");
}

#[test]
fn field_number_zero_is_an_illegal_tag() {
    assert_eq!(
        err("ObjectMeta", &[0x00, 0x00]),
        "proto: ObjectMeta: illegal tag 0 (wire type 0)"
    );
}

#[test]
fn wrong_wire_type_for_a_known_field_is_rejected() {
    // ObjectMeta.name (field 1, string) sent as a varint.
    assert_eq!(
        err("ObjectMeta", &[0x08, 0x01]),
        "proto: wrong wireType = 0 for field Name"
    );
    // ObjectMeta.generation (field 7, int64) sent length-delimited.
    assert_eq!(
        err("ObjectMeta", &[0x3a, 0x01, 0x01]),
        "proto: wrong wireType = 2 for field Generation"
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
        PROTO_REGISTRY.decode_message("ObjectMeta", &[0x7e]),
        None,
        "the Option form reports malformed input as None"
    );
    let _: DecodeError = DecodeError("x".into());
}

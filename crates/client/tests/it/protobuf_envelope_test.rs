//! `Serializer.Decode` envelope handling (protobuf.go, protobuf_test.go).

use kubernetes_rs_client::protobuf_envelope::{
    decode_unknown, encode_unknown, Unknown, PROTO_ENCODING_PREFIX,
};

#[test]
fn roundtrips_unknown() {
    let u = Unknown {
        api_version: "v1".into(),
        kind: "Pod".into(),
        raw: vec![1, 2, 3, 0xff],
        content_encoding: String::new(),
        content_type: "application/vnd.kubernetes.protobuf".into(),
    };
    let bytes = encode_unknown(&u);
    assert_eq!(&bytes[..4], PROTO_ENCODING_PREFIX);
    assert_eq!(decode_unknown(&bytes).unwrap(), u);
}

#[test]
fn upstream_error_strings() {
    assert_eq!(decode_unknown(&[]).unwrap_err().to_string(), "empty data");
    assert_eq!(
        decode_unknown(b"{\"kind\":\"Pod\"}")
            .unwrap_err()
            .to_string(),
        "provided data does not appear to be a protobuf message, expected prefix [107, 56, 115, 0]"
    );
    assert_eq!(
        decode_unknown(&PROTO_ENCODING_PREFIX)
            .unwrap_err()
            .to_string(),
        "empty body"
    );
}

#[test]
fn truncated_message_is_an_error_not_a_panic() {
    let mut b = encode_unknown(&Unknown {
        raw: vec![0; 10],
        ..Default::default()
    });
    b.truncate(b.len() - 3);
    assert!(decode_unknown(&b).is_err());
}

#[test]
fn unknown_fields_are_skipped() {
    let mut b = PROTO_ENCODING_PREFIX.to_vec();
    b.extend_from_slice(&[0x28, 0x07]); // field 5 varint
    b.extend_from_slice(&[0x12, 0x01, 0x09]); // raw = [9]
    assert_eq!(decode_unknown(&b).unwrap().raw, vec![9]);
}

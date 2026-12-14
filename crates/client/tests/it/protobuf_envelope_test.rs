//! `Serializer.Decode` / `Encode` envelope handling (protobuf.go,
//! generated.pb.go `runtime.Unknown`). Byte-for-byte comparison with the real
//! upstream code is `crates/protobuf/tests/it/oracle_protoenvelope.rs`.

use kubernetes_rs_client::protobuf_envelope::{
    decode_unknown, encode_unknown, Unknown, CONTENT_TYPE_PROTOBUF, PROTO_ENCODING_PREFIX,
};

#[test]
fn roundtrips_unknown() {
    let u = Unknown {
        api_version: b"v1".to_vec(),
        kind: b"Pod".to_vec(),
        raw: Some(vec![1, 2, 3, 0xff]),
        content_encoding: vec![],
        content_type: CONTENT_TYPE_PROTOBUF.as_bytes().to_vec(),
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
        "provided data does not appear to be a protobuf message, expected prefix [107 56 115 0]"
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
        raw: Some(vec![0; 10]),
        ..Default::default()
    });
    b.truncate(b.len() - 3);
    assert!(decode_unknown(&b).is_err());
}

// generated Unmarshal: known fields must be length-delimited, field number
// zero is an illegal tag, unknown fields (including groups) are skipped by
// skipGenerated.
#[test]
fn known_field_wire_types_tag_zero_and_unknown_groups() {
    let with = |tail: &[u8]| [&PROTO_ENCODING_PREFIX[..], tail].concat();
    assert_eq!(
        decode_unknown(&with(&[0x08, 0x01]))
            .unwrap_err()
            .to_string(),
        "proto: wrong wireType = 0 for field TypeMeta"
    );
    assert_eq!(
        decode_unknown(&with(&[0x02, 0x00]))
            .unwrap_err()
            .to_string(),
        "proto: Unknown: illegal tag 0 (wire type 2)"
    );
    assert_eq!(
        decode_unknown(&with(&[0x0a, 0x02, 0x08, 0x01]))
            .unwrap_err()
            .to_string(),
        "proto: wrong wireType = 0 for field APIVersion"
    );
    assert_eq!(
        decode_unknown(&with(&[0x2c])).unwrap_err().to_string(),
        "proto: Unknown: wiretype end group for non-group"
    );
    // Unknown field 5 as a group, then raw = [9].
    let u = decode_unknown(&with(&[0x2b, 0x08, 0x01, 0x2c, 0x12, 0x01, 0x09])).unwrap();
    assert_eq!(u.raw, Some(vec![9]));
}

#[test]
fn unknown_fields_are_skipped() {
    let mut b = PROTO_ENCODING_PREFIX.to_vec();
    b.extend_from_slice(&[0x28, 0x07]); // field 5 varint
    b.extend_from_slice(&[0x12, 0x01, 0x09]); // raw = [9]
    assert_eq!(decode_unknown(&b).unwrap().raw, Some(vec![9]));
}

// generated MarshalToSizedBuffer: TypeMeta (both strings), ContentEncoding and
// ContentType are always written; Raw only when non-nil.
#[test]
fn encoding_preserves_field_presence() {
    let mut want = PROTO_ENCODING_PREFIX.to_vec();
    want.extend_from_slice(&[0x0a, 0x04, 0x0a, 0x00, 0x12, 0x00, 0x1a, 0x00, 0x22, 0x00]);
    assert_eq!(encode_unknown(&Unknown::default()), want);

    let mut with_empty_raw = want.clone();
    with_empty_raw.splice(10..10, [0x12, 0x00]);
    let u = Unknown {
        raw: Some(vec![]),
        ..Default::default()
    };
    assert_eq!(encode_unknown(&u), with_empty_raw);
    assert_eq!(decode_unknown(&with_empty_raw).unwrap().raw, Some(vec![]));
    assert_eq!(decode_unknown(&want).unwrap().raw, None);
}

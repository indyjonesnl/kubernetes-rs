//! Unit tests moved from `src/cbor.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use ciborium::value::Value as CborValue;
    pub use serde_json::Value as JsonValue;
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_middleware::cbor::*;
    use serde_json::json;

    /// Round-trip a representative ConfigMap shape through CBOR and JSON
    /// to prove the codec preserves the wire-visible structure. Mirrors
    /// the upstream cbor serializer's `TestRoundtrip` in
    /// `staging/src/k8s.io/apimachinery/pkg/runtime/serializer/cbor/cbor_test.go`.
    #[test]
    fn test_roundtrip_configmap() {
        let original = json!({
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {
                "name": "cbor-cm",
                "namespace": "default",
            },
            "data": {
                "key": "value",
                "another": "entry",
            }
        });

        let cbor = encode_json_to_cbor(&original).expect("encode");
        let back = decode_cbor_to_json(&cbor).expect("decode");
        assert_eq!(back, original);
    }

    /// `null` is a valid CBOR major-type 7 value. The codec must
    /// preserve it during a pure round-trip so the JSON `null` literal
    /// is not destroyed when a CRD chooses to use it for "field cleared"
    /// semantics.
    #[test]
    fn test_roundtrip_null() {
        let value = JsonValue::Null;
        let cbor = encode_json_to_cbor(&value).expect("encode");
        let back = decode_cbor_to_json(&cbor).expect("decode");
        assert_eq!(back, value);
    }

    /// Integer ranges that fit in i64 must round-trip without going
    /// through floats. K8s uses int64 for several spec fields
    /// (e.g. `metadata.generation`, `spec.replicas`).
    #[test]
    fn test_roundtrip_large_integer() {
        let value = json!({"big": i64::MAX, "small": i64::MIN});
        let cbor = encode_json_to_cbor(&value).expect("encode");
        let back = decode_cbor_to_json(&cbor).expect("decode");
        assert_eq!(back, value);
    }

    /// Arrays of objects (Container[], Toleration[]) are a hot path for
    /// K8s resources — make sure they round-trip element-by-element.
    #[test]
    fn test_roundtrip_array_of_objects() {
        let value = json!({
            "containers": [
                {"name": "c1", "image": "busybox"},
                {"name": "c2", "image": "nginx", "ports": [{"containerPort": 80}]},
            ]
        });
        let cbor = encode_json_to_cbor(&value).expect("encode");
        let back = decode_cbor_to_json(&cbor).expect("decode");
        assert_eq!(back, value);
    }

    /// Malformed bytes produce a `Decode` error — not a panic, not a
    /// silent empty object.
    #[test]
    fn test_decode_malformed_errors() {
        // 0xff is a "break" stop code outside any indefinite-length item.
        let err = decode_cbor_to_json(&[0xff]).expect_err("must reject malformed CBOR");
        match err {
            CborError::Decode(_) => {}
            other => panic!("expected Decode error, got {:?}", other),
        }
    }

    /// Maps with non-string keys cannot survive a JSON round-trip and
    /// must be reported as `Transcode` errors so the caller can return
    /// 400 with a useful message.
    #[test]
    fn test_decode_non_string_key_errors() {
        // Map with one entry: key = unsigned 1, value = unsigned 2.
        // CBOR: 0xa1 (map of 1) 0x01 (uint 1) 0x02 (uint 2).
        let bytes = [0xa1, 0x01, 0x02];
        let err = decode_cbor_to_json(&bytes).expect_err("must reject maps with non-string keys");
        match err {
            CborError::Transcode(_) => {}
            other => panic!("expected Transcode error, got {:?}", other),
        }
    }

    #[test]
    fn test_is_cbor_content_type() {
        assert!(is_cbor_content_type("application/cbor"));
        assert!(is_cbor_content_type("application/CBOR"));
        assert!(is_cbor_content_type("application/cbor; charset=utf-8"));
        assert!(is_cbor_content_type("application/apply-patch+cbor"));
        assert!(!is_cbor_content_type("application/json"));
        assert!(!is_cbor_content_type("application/vnd.kubernetes.protobuf"));
        assert!(!is_cbor_content_type(""));
    }

    /// An untagged byte string is how upstream encodes a string; a `[]byte`
    /// is under tag 22 and reads back as base64
    /// (`serializer/cbor/internal/modes/decode.go`).
    #[test]
    fn test_byte_strings() {
        let decode = |b: &[u8]| decode_cbor_to_json(b).expect("decode");
        assert_eq!(decode(&[0x42, b'h', b'i']), json!("hi"));
        // {h'6b': 22(h'01020304')}
        let bytes = [0xa1, 0x41, b'k', 0xd6, 0x44, 0x01, 0x02, 0x03, 0x04];
        assert_eq!(decode(&bytes), json!({"k": "AQIDBA=="}));
        // {"k": 1, h'6b': 2}
        let duplicate = [0xa2, 0x61, b'k', 0x01, 0x41, b'k', 0x02];
        assert!(decode_cbor_to_json(&duplicate).is_err());
    }

    /// `serializer.encode` (`cbor.go`): the self-described tag, then strings
    /// and field names as byte strings.
    #[test]
    fn test_encode_matches_upstream_wire_form() {
        assert_eq!(
            encode_json_to_cbor(&json!({"a": "b"})).expect("encode"),
            [0xd9, 0xd9, 0xf7, 0xa1, 0x41, b'a', 0x41, b'b']
        );
    }

    /// A watch item is a self-described `WatchEvent` whose object is a
    /// self-described item too (`RawExtension.MarshalCBOR`).
    #[test]
    fn test_encode_watch_event() {
        let mut expected = vec![0xd9, 0xd9, 0xf7, 0xa2];
        expected.extend(b"\x44type\x45ADDED\x46object\xd9\xd9\xf7\xa0");
        assert_eq!(
            encode_watch_event("ADDED", &json!({})).expect("encode"),
            expected
        );
    }

    fn hex(s: &str) -> Vec<u8> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).expect("hex"))
            .collect()
    }

    /// The output of Go's `modes.Encode` (release-1.35, through
    /// `serializer/cbor/direct.Marshal`), behind the self-described tag.
    fn go(encoded: &str) -> Vec<u8> {
        hex(&format!("d9d9f7{encoded}"))
    }

    /// `ShortestFloat: cbor.ShortestFloat16` and the integer widths.
    #[test]
    fn test_numbers_encode_as_go() {
        for (value, expected) in [
            (json!(0.0), "f90000"),
            (json!(-0.0), "f98000"),
            (json!(1.0), "f93c00"),
            (json!(1.5), "f93e00"),
            (json!(65504.0), "f97bff"),
            (json!(65505.0), "fa477fe100"),
            (json!(100000.0), "fa47c35000"),
            (json!(0.1), "fb3fb999999999999a"),
            (json!(5.960464477539063e-8), "f90001"),
            (json!(3.4028234663852886e38), "fa7f7fffff"),
            (json!(1e300), "fb7e37e43c8800759c"),
            (json!(-4.1), "fbc010666666666666"),
            (json!(f64::from(0.1f32)), "fa3dcccccd"),
            (json!(0), "00"),
            (json!(24), "1818"),
            (json!(256), "190100"),
            (json!(65536), "1a00010000"),
            (json!(4294967296_i64), "1b0000000100000000"),
            (json!(i64::MAX), "1b7fffffffffffffff"),
            (json!(-25), "3818"),
            (json!(i64::MIN), "3b7fffffffffffffff"),
        ] {
            assert_eq!(
                encode_json_to_cbor(&value).expect("encode"),
                go(expected),
                "{value}"
            );
        }
    }

    /// Keys in bytewise order, `nil` as null, and in an unstructured object a
    /// `data` map is text like any other.
    #[test]
    fn test_unstructured_encodes_as_go() {
        let value = json!({
            "bb": "x",
            "a": [null, true, false, 1, 1.5],
            "c": {},
            "data": {"k": "AQI="},
        });
        assert_eq!(
            encode_json_to_cbor(&value).expect("encode"),
            go("a4416185f6f5f401f93e004163a042626241784464617461a1416b444151493d")
        );
    }

    /// `ByteSliceLaterFormat: cbor.ByteSliceLaterFormatBase64`: typed
    /// `[]byte` fields are raw bytes under tag 22.
    #[test]
    fn test_byte_fields_encode_as_go() {
        let secret = json!({
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": {"name": "s"},
            "data": {"k": "AQI=", "e": ""},
        });
        let expected = go(
            "a44464617461a24165d640416bd6420102446b696e6446536563726574486d6574616461\
             7461a1446e616d6541734a61706956657273696f6e427631",
        );
        assert_eq!(encode_json_to_cbor(&secret).expect("encode"), expected);
        assert_eq!(decode_cbor_to_json(&expected).expect("decode"), secret);

        let config_map =
            json!({"apiVersion": "v1", "kind": "ConfigMap", "binaryData": {"k": "/w=="}});
        let has = |value: &JsonValue, needle: &[u8]| {
            let out = encode_json_to_cbor(value).expect("encode");
            out.windows(needle.len()).any(|w| w == needle)
        };
        assert!(has(&config_map, &[0xd6, 0x41, 0xff]));
        // A list's items are typed by the list; another group's kind of the
        // same name is not.
        let list =
            json!({"apiVersion": "v1", "kind": "SecretList", "items": [{"data": {"k": "/w=="}}]});
        assert!(has(&list, &[0xd6, 0x41, 0xff]));
        let custom =
            json!({"apiVersion": "example.com/v1", "kind": "Secret", "data": {"k": "/w=="}});
        assert!(!has(&custom, &[0xd6, 0x41, 0xff]));
        // A tag asking for another text encoding does not apply to `[]byte`.
        let mut tagged = go("a34464617461a1416bd541ff446b696e6446536563726574");
        tagged.extend(hex("4a61706956657273696f6e427631"));
        assert_eq!(
            decode_cbor_to_json(&tagged).expect("decode")["data"]["k"],
            json!("/w==")
        );
    }

    /// What Go's `modes.Decode` makes of each input.
    #[test]
    fn test_decodes_as_go() {
        for (input, expected) in [
            (
                "c07819323032302d30312d30325430333a30343a30352b30313a3030",
                json!("2020-01-02T03:04:05+01:00"),
            ),
            (
                "c07818323032302d30312d30325430333a30343a30352e3530305a",
                json!("2020-01-02T03:04:05.5Z"),
            ),
            (
                "c07823323032302d30312d30325430333a30343a30352e3030303030303030312d30323a3330",
                json!("2020-01-02T03:04:05.000000001-02:30"),
            ),
            ("c11a5e0d5d25", json!("2020-01-02T03:01:57Z")),
            ("c1fb41d7835749400000", json!("2020-01-02T03:01:57Z")),
            ("c1fbbff8000000000000", json!("1969-12-31T23:59:58.5Z")),
            ("c1f93e00", json!("1970-01-01T00:00:01.5Z")),
            ("c120", json!("1969-12-31T23:59:59Z")),
            ("d9d9f7d9d9f701", json!(1)),
            ("d9d9f7a14161d9d9f701", json!({"a": 1})),
            ("a1f601", json!({"": 1})),
            ("d682420102a1416b420304", json!(["AQI=", {"aw==": "AwQ="}])),
            ("d542fbff", json!("-_8")),
            ("d742fbff", json!("fbff")),
            ("d6d542fbff", json!("-_8")),
            ("d601", json!(1)),
            ("d8646161", json!("a")),
            ("41ff", json!("\u{fffd}")),
            ("9f7f61616162ffff", json!(["ab"])),
        ] {
            assert_eq!(
                decode_cbor_to_json(&hex(input)).expect(input),
                expected,
                "{input}"
            );
        }
    }

    /// The inputs Go rejects, up to the limits of `DecOptions`.
    #[test]
    fn test_rejects_what_go_rejects() {
        for input in [
            "",
            "0101",
            "c001",
            "c16161",
            "c24101",
            "f7",
            "f0",
            "f97e00",
            "f97c00",
            "1bffffffffffffffff",
            "3bffffffffffffffff",
            "a2616101416102",
            "61ff",
            "ff",
        ] {
            assert!(decode_cbor_to_json(&hex(input)).is_err(), "{input}");
        }
        let nested = |head: &str, n: usize| hex(&format!("{}01", head.repeat(n)));
        assert!(decode_cbor_to_json(&nested("81", 64)).is_ok());
        assert!(decode_cbor_to_json(&nested("81", 65)).is_err());
        assert!(decode_cbor_to_json(&nested("d864", 65)).is_ok());
        assert!(decode_cbor_to_json(&nested("d864", 66)).is_err());
        let array = |n: u16| {
            let mut out = vec![0x99];
            out.extend(n.to_be_bytes());
            out.resize(out.len() + usize::from(n), 1);
            out
        };
        assert!(decode_cbor_to_json(&array(1024)).is_ok());
        assert!(decode_cbor_to_json(&array(1025)).is_err());
        let mut indefinite = vec![0x9f];
        indefinite.resize(1026, 1);
        indefinite.push(0xff);
        assert!(decode_cbor_to_json(&indefinite).is_err());
    }
}

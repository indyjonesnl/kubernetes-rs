//! Storage codec: `k8s\0` protobuf envelope round trip, JSON fallback for
//! kinds without a schema, and recognizer-style sniffing on read
//! (`recognizer.go`, `protobuf.go` `Serializer.doEncode`).

use kubernetes_rs_storage::codec::{
    decode_from_storage, encode_for_storage, StorageMediaType, MEDIA_TYPE_PROTOBUF,
};
use serde_json::{json, Value};

#[test]
fn media_type_parse() {
    assert_eq!(StorageMediaType::default(), StorageMediaType::Json);
    assert_eq!(
        StorageMediaType::parse(MEDIA_TYPE_PROTOBUF),
        Ok(StorageMediaType::Protobuf)
    );
    assert_eq!(
        StorageMediaType::parse("application/yaml"),
        Ok(StorageMediaType::Yaml)
    );
    assert!(StorageMediaType::parse("text/plain").is_err());
}

#[test]
fn json_is_identity() {
    let j = br#"{"apiVersion":"v1","kind":"ConfigMap"}"#;
    assert_eq!(encode_for_storage(StorageMediaType::Json, j), j.to_vec());
}

#[test]
fn configmap_roundtrips_through_protobuf() {
    let cm = json!({
        "apiVersion": "v1", "kind": "ConfigMap",
        "metadata": {"name": "c", "namespace": "ns"},
        "data": {"k": "v"}
    });
    let bytes = serde_json::to_vec(&cm).unwrap();
    let stored = encode_for_storage(StorageMediaType::Protobuf, &bytes);
    assert_eq!(&stored[..4], b"k8s\0");
    let back: Value = serde_json::from_slice(&decode_from_storage(&stored).unwrap()).unwrap();
    assert_eq!(back["kind"], "ConfigMap");
    assert_eq!(back["metadata"]["name"], "c");
    assert_eq!(back["data"]["k"], "v");
}

#[test]
fn unknown_kind_falls_back_to_json_and_json_is_sniffed() {
    let cr = br#"{"apiVersion":"example.com/v1","kind":"Widget","spec":{"a":1}}"#;
    let stored = encode_for_storage(StorageMediaType::Protobuf, cr);
    assert_eq!(stored, cr.to_vec());
    assert_eq!(decode_from_storage(&stored).unwrap(), cr.to_vec());
}

#[test]
fn yaml_roundtrips_and_is_sniffed() {
    let cm = br#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"c"}}"#;
    let stored = encode_for_storage(StorageMediaType::Yaml, cm);
    assert!(!stored.starts_with(b"{"));
    let back: Value = serde_json::from_slice(&decode_from_storage(&stored).unwrap()).unwrap();
    assert_eq!(back["metadata"]["name"], "c");
}

#[test]
fn object_with_field_the_schema_lacks_is_stored_as_json() {
    // Hand-written registry schemas can lack a field; storing protobuf would
    // silently drop it, so the codec keeps JSON for that object.
    let cm = br#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"c"},"bogusField":"x"}"#;
    let stored = encode_for_storage(StorageMediaType::Protobuf, cm);
    assert_eq!(stored, cm.to_vec());
}

#[test]
fn unknown_zero_valued_fields_are_stored_as_json() {
    // An unknown field holding a zero value must still force the JSON
    // fallback: omitting it from the protobuf form would lose it.
    for bogus in [
        json!(false),
        json!(0),
        json!(null),
        json!(""),
        json!([]),
        json!({}),
        json!({"nested": {}}),
        json!({"nested": [], "flag": false}),
    ] {
        let cm = json!({
            "apiVersion": "v1", "kind": "ConfigMap",
            "metadata": {"name": "c"}, "bogusField": bogus
        });
        let bytes = serde_json::to_vec(&cm).unwrap();
        let stored = encode_for_storage(StorageMediaType::Protobuf, &bytes);
        if bogus.is_null() {
            // `null` and an absent key are the same JSON.
            assert_eq!(&stored[..4], b"k8s\0", "{bogus}");
        } else {
            assert_eq!(stored, bytes, "{bogus}");
        }
    }
}

#[test]
fn large_integers_survive_exactly_or_fall_back_to_json() {
    // 2^53 and 2^53 + 1 are the same f64; a lossy round trip must not pass.
    for n in [9007199254740992i64, 9007199254740993, i64::MAX] {
        let cm = json!({
            "apiVersion": "v1", "kind": "ConfigMap",
            "metadata": {"name": "c", "generation": n}
        });
        let bytes = serde_json::to_vec(&cm).unwrap();
        let stored = encode_for_storage(StorageMediaType::Protobuf, &bytes);
        let back: Value = serde_json::from_slice(&decode_from_storage(&stored).unwrap()).unwrap();
        assert_eq!(back["metadata"]["generation"], json!(n), "{n}");
    }
}

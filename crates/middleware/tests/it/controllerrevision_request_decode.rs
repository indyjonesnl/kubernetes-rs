//! #1667: the request-decode cascade (`decode_k8s_protobuf_request_body`) must
//! decode a real DaemonSet-controller ControllerRevision POST into the CR
//! wrapper — not hoist the inner DaemonSet from `data.raw` to the top level.
//! (decode_k8s_resource alone is correct; the bug is the cascade preferring an
//! extract that digs into the nested k8s\0-Unknown inside data.raw.)
use kubernetes_rs_middleware::{
    decode_k8s_protobuf_request_body, decode_k8s_protobuf_request_body_with_default,
};
use kubernetes_rs_protobuf::DefaultGvk;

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
    // Illegal wire type 6 on an unknown field (field 5), via skipGenerated.
    assert_eq!(
        decode_k8s_protobuf_request_body(b"k8s\0\x2e"),
        Err("proto: illegal wireType 6".into())
    );
    // Truncated varint value of an unknown field.
    assert_eq!(
        decode_k8s_protobuf_request_body(b"k8s\0\x28\x80"),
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

// ---- `runtime.Unknown.Unmarshal` (runtime/generated.pb.go:452) edge cases.
// Upstream has no hand-written tests for the generated decoder, so each case
// below is derived from the generated code itself; the expected strings are
// the ones that code produces.

fn unk(body: &[u8]) -> Result<Vec<u8>, String> {
    let mut b = b"k8s\0".to_vec();
    b.extend_from_slice(body);
    decode_k8s_protobuf_request_body(&b)
}

#[test]
fn json_body_with_protobuf_content_type_is_rejected() {
    // Serializer.Decode: no `k8s\0` prefix -> error; there is no JSON passthrough.
    let want =
        "provided data does not appear to be a protobuf message, expected prefix [107 56 115 0]";
    assert_eq!(
        decode_k8s_protobuf_request_body(b"{\"kind\":\"Pod\"}"),
        Err(want.into())
    );
    assert_eq!(decode_k8s_protobuf_request_body(b"[1]"), Err(want.into()));
}

#[test]
fn unknown_known_fields_must_be_length_delimited() {
    // case 1..4: `wireType != 2` -> "proto: wrong wireType = %d for field %s".
    for (tag, name) in [
        (0x08u8, "TypeMeta"),
        (0x10, "Raw"),
        (0x18, "ContentEncoding"),
        (0x20, "ContentType"),
    ] {
        assert_eq!(
            unk(&[tag, 0x01]),
            Err(format!("proto: wrong wireType = 0 for field {name}"))
        );
    }
    // Same for a fixed32 (wire type 5) Raw.
    assert_eq!(
        unk(&[0x15, 0, 0, 0, 0]),
        Err("proto: wrong wireType = 5 for field Raw".into())
    );
}

#[test]
fn unknown_nested_type_meta_is_validated() {
    // TypeMeta{field 1 as varint}: TypeMeta.Unmarshal rejects it.
    assert_eq!(
        unk(&[0x0a, 0x02, 0x08, 0x01]),
        Err("proto: wrong wireType = 0 for field APIVersion".into())
    );
    // Field 2 (Kind) as varint.
    assert_eq!(
        unk(&[0x0a, 0x02, 0x10, 0x01]),
        Err("proto: wrong wireType = 0 for field Kind".into())
    );
    // Nested end group.
    assert_eq!(
        unk(&[0x0a, 0x01, 0x0c]),
        Err("proto: TypeMeta: wiretype end group for non-group".into())
    );
}

#[test]
fn unknown_end_group_and_illegal_tag() {
    assert_eq!(
        unk(&[0x2c]),
        Err("proto: Unknown: wiretype end group for non-group".into())
    );
    // Field 0, wire type 2: message prints the whole tag as the wire type.
    assert_eq!(
        unk(&[0x02, 0x00]),
        Err("proto: Unknown: illegal tag 0 (wire type 2)".into())
    );
}

#[test]
fn unknown_fields_are_skipped_including_valid_groups() {
    // Unknown field 5 as a group: start (0x2b) .. end (0x2c) is skipGenerated-valid.
    // The body then has no decodable kind, so it fails later, but NOT in the
    // wire-format walk.
    let err = unk(&[0x2b, 0x08, 0x01, 0x2c]).unwrap_err();
    assert!(
        !err.starts_with("proto:") && err != "unexpected EOF",
        "valid group must be skipped, got {err:?}"
    );
    // Nested groups.
    let err = unk(&[0x2b, 0x2b, 0x2c, 0x2c]).unwrap_err();
    assert!(
        !err.starts_with("proto:") && err != "unexpected EOF",
        "{err:?}"
    );
    // Unterminated group -> io.ErrUnexpectedEOF.
    assert_eq!(unk(&[0x2b, 0x08, 0x01]), Err("unexpected EOF".into()));
    // End group inside skip with depth 0 is caught before skip (non-group).
    assert_eq!(
        unk(&[0x2b, 0x2c, 0x2c]),
        Err("proto: Unknown: wiretype end group for non-group".into())
    );
}

#[test]
fn unknown_varint_overflow_matches_generated_code() {
    let ten = |last: u8| {
        let mut v = vec![0x28u8]; // field 5 varint
        v.extend_from_slice(&[0xff; 9]);
        v.push(last);
        v
    };
    // The tenth byte is not range-checked by the generated decoder: 0x7f is
    // accepted (high bits shifted out), the field is then skipped.
    let err = unk(&ten(0x7f)).unwrap_err();
    assert!(
        !err.starts_with("proto:") && err != "unexpected EOF",
        "{err:?}"
    );
    // An eleventh continuation byte overflows (`shift >= 64`).
    let mut v = vec![0x28u8];
    v.extend_from_slice(&[0xff; 10]);
    v.push(0x01);
    assert_eq!(unk(&v), Err("proto: integer overflow".into()));
    // Same in the tag varint.
    let mut v = vec![0xffu8; 10];
    v.push(0x01);
    assert_eq!(unk(&v), Err("proto: integer overflow".into()));
}

#[test]
fn unknown_negative_and_oversized_lengths() {
    // Length varint = 2^63 -> negative `int` -> ErrInvalidLengthGenerated
    // (Raw, field 2).
    let mut v = vec![0x12u8];
    v.extend_from_slice(&[0x80; 9]);
    v.push(0x01);
    assert_eq!(
        unk(&v),
        Err("proto: negative length found during unmarshaling".into())
    );
    // Length beyond the buffer -> io.ErrUnexpectedEOF.
    assert_eq!(unk(&[0x12, 0x05, 0x01]), Err("unexpected EOF".into()));
    // Fixed64 / fixed32 unknown fields running past the end.
    assert_eq!(unk(&[0x29, 0x01]), Err("unexpected EOF".into()));
    assert_eq!(unk(&[0x2d, 0x01]), Err("unexpected EOF".into()));
}

#[test]
fn undecodable_body_reports_the_underlying_decode_error() {
    // Valid Unknown, kind not in the scheme: unmarshalToObject's
    // notRegisteredErr text, not a generic message.
    let tm = b"\x0a\x02v1\x12\x0aNoSuchKind";
    let mut body = vec![0x0a, tm.len() as u8];
    body.extend_from_slice(tm);
    body.extend_from_slice(&[0x12, 0x03, 0xff, 0xff, 0xff]);
    let err = unk(&body).unwrap_err();
    assert!(
        err.contains("no kind \"NoSuchKind\" is registered for version \"v1\""),
        "{err}"
    );
    // Missing kind: runtime.NewMissingKindErr.
    let err = unk(&[0x0a, 0x04, 0x0a, 0x02, b'v', b'1']).unwrap_err();
    assert!(err.starts_with("Object 'Kind' is missing in '"), "{err}");
}

fn envelope(api_version: &str, kind: &str, raw: &[u8], extra: &[u8]) -> Vec<u8> {
    let mut tm = vec![0x0a, api_version.len() as u8];
    tm.extend_from_slice(api_version.as_bytes());
    tm.extend_from_slice(&[0x12, kind.len() as u8]);
    tm.extend_from_slice(kind.as_bytes());
    let mut b = b"k8s\0".to_vec();
    b.extend_from_slice(&[0x0a, tm.len() as u8]);
    b.extend_from_slice(&tm);
    if !raw.is_empty() {
        b.extend_from_slice(&[0x12, raw.len() as u8]);
        b.extend_from_slice(raw);
    }
    b.extend_from_slice(extra);
    b
}

const POD_JSON: &[u8] = br#"{"apiVersion":"v1","kind":"Pod","metadata":{"name":"x"}}"#;

#[test]
fn json_embedded_in_an_unknown_field_is_not_the_resource() {
    // Valid Unknown (no Raw) plus unknown field 5 carrying Pod JSON: Go skips
    // field 5 and decodes an empty Raw; the JSON must never be hoisted.
    let mut extra = vec![0x2a, POD_JSON.len() as u8];
    extra.extend_from_slice(POD_JSON);
    let out = decode_k8s_protobuf_request_body(&envelope("v1", "NoSuchKind", &[], &extra));
    assert!(out.is_err(), "got {:?}", out.map(String::from_utf8));
    // Same with a registered kind: the result may only come from native Raw
    // (empty => zero Pod), never from the embedded JSON.
    if let Ok(json) = decode_k8s_protobuf_request_body(&envelope("v1", "Pod", &[], &extra)) {
        let v: serde_json::Value = serde_json::from_slice(&json).unwrap();
        assert!(v.pointer("/metadata/name").is_none(), "{v}");
    }
}

#[test]
fn json_in_unknown_raw_is_not_a_decoded_resource() {
    // `unmarshalToObject` expects native protobuf in Raw. For a registered
    // kind the JSON bytes must not come back verbatim.
    if let Ok(json) = decode_k8s_protobuf_request_body(&envelope("v1", "Pod", POD_JSON, &[])) {
        assert_ne!(json, POD_JSON.to_vec(), "JSON Raw must not bypass decoding");
    }
    // For an unregistered kind there is nothing to decode it with.
    let out = decode_k8s_protobuf_request_body(&envelope("v1", "NoSuchKind", POD_JSON, &[]));
    assert!(out.is_err(), "got {:?}", out.map(String::from_utf8));
}

// ---- Serializer.Decode's `gvk` default (`copyKindDefaults`, protobuf.go:292).

fn pod_scope() -> DefaultGvk {
    DefaultGvk {
        group: String::new(),
        version: "v1".into(),
        kind: "Pod".into(),
    }
}

/// A native-protobuf `Pod{metadata: {name: "x"}}`.
fn pod_raw() -> Vec<u8> {
    vec![0x0a, 0x03, 0x0a, 0x01, b'x']
}

#[test]
fn empty_type_meta_takes_the_request_scope_kind() {
    let body = envelope("", "", &pod_raw(), &[]);
    // No scope: Serializer.Decode with a nil gvk reports the missing kind.
    let err = decode_k8s_protobuf_request_body(&body).unwrap_err();
    assert!(err.starts_with("Object 'Kind' is missing in '"), "{err}");
    // With the scope kind (handlers/create.go:127) it decodes as that kind.
    let json = decode_k8s_protobuf_request_body_with_default(&body, Some(&pod_scope())).unwrap();
    let v: serde_json::Value = serde_json::from_slice(&json).unwrap();
    assert_eq!(v["kind"], "Pod");
    assert_eq!(v["apiVersion"], "v1");
    assert_eq!(v["metadata"]["name"], "x");
}

#[test]
fn scope_version_fills_only_an_empty_version() {
    let apps = DefaultGvk {
        group: "apps".into(),
        version: "v1".into(),
        kind: "Deployment".into(),
    };
    // kind present, apiVersion empty: version (and group) come from the scope,
    // the envelope's kind is kept.
    let body = envelope("", "Pod", &pod_raw(), &[]);
    let json = decode_k8s_protobuf_request_body_with_default(&body, Some(&apps)).unwrap();
    let v: serde_json::Value = serde_json::from_slice(&json).unwrap();
    assert_eq!(
        (v["apiVersion"].as_str(), v["kind"].as_str()),
        (Some("apps/v1"), Some("Pod"))
    );
    // A non-empty envelope version is never overridden.
    let body = envelope("v1", "Pod", &pod_raw(), &[]);
    let json = decode_k8s_protobuf_request_body_with_default(&body, Some(&apps)).unwrap();
    let v: serde_json::Value = serde_json::from_slice(&json).unwrap();
    assert_eq!(v["apiVersion"], "v1");
    // Scope without a version leaves the version missing.
    let no_version = DefaultGvk {
        group: String::new(),
        version: String::new(),
        kind: "Pod".into(),
    };
    let err = decode_k8s_protobuf_request_body_with_default(
        &envelope("", "", &pod_raw(), &[]),
        Some(&no_version),
    )
    .unwrap_err();
    assert!(
        err.starts_with("Object 'apiVersion' is missing in '"),
        "{err}"
    );
}

// ---- unmarshalToObject: the generated Unmarshal errors of known fields.

fn pod_with(raw: &[u8]) -> Result<Vec<u8>, String> {
    decode_k8s_protobuf_request_body(&envelope("v1", "Pod", raw, &[]))
}

#[test]
fn known_field_wire_type_mismatches_are_rejected() {
    // string: ObjectMeta.name (1) as varint.
    assert_eq!(
        pod_with(&[0x0a, 0x02, 0x08, 0x01]),
        Err("proto: wrong wireType = 0 for field Name".into())
    );
    // message: Pod.spec (2) as fixed32.
    assert_eq!(
        pod_with(&[0x15, 0, 0, 0, 0]),
        Err("proto: wrong wireType = 5 for field Spec".into())
    );
    // scalar int64: ObjectMeta.generation (7) length-delimited.
    assert_eq!(
        pod_with(&[0x0a, 0x03, 0x3a, 0x01, 0x00]),
        Err("proto: wrong wireType = 2 for field Generation".into())
    );
    // map: ObjectMeta.labels (11) as varint.
    assert_eq!(
        pod_with(&[0x0a, 0x02, 0x58, 0x01]),
        Err("proto: wrong wireType = 0 for field Labels".into())
    );
    // repeated message: PodSpec.containers (2) as varint.
    assert_eq!(
        pod_with(&[0x12, 0x02, 0x10, 0x01]),
        Err("proto: wrong wireType = 0 for field Containers".into())
    );
}

#[test]
fn known_field_malformed_encodings_are_rejected() {
    // Length past the end of the message: io.ErrUnexpectedEOF.
    assert_eq!(pod_with(&[0x0a, 0x09, 0x0a]), Err("unexpected EOF".into()));
    // Truncated varint inside a nested message.
    assert_eq!(
        pod_with(&[0x0a, 0x02, 0x38, 0x80]),
        Err("unexpected EOF".into())
    );
    // Eleventh varint byte: ErrIntOverflowGenerated.
    let mut raw = vec![0x0a, 0x0c, 0x38];
    raw.extend_from_slice(&[0xff; 10]);
    raw.push(0x01);
    assert_eq!(pod_with(&raw), Err("proto: integer overflow".into()));
    // Field number 0 in a nested message.
    assert_eq!(
        pod_with(&[0x0a, 0x02, 0x00, 0x00]),
        Err("proto: ObjectMeta: illegal tag 0 (wire type 0)".into())
    );
    // The well-formed body still decodes.
    assert!(pod_with(&pod_raw()).is_ok());
}

// ---- DELETE bodies default to meta.k8s.io/v1 DeleteOptions
// (handlers/delete.go:103 single, :280 collection).

#[test]
fn delete_options_with_empty_type_meta_decode_with_the_delete_default() {
    let scope = DefaultGvk {
        group: "meta.k8s.io".into(),
        version: "v1".into(),
        kind: "DeleteOptions".into(),
    };
    // DeleteOptions{gracePeriodSeconds: 7} (field 1, varint).
    let raw = [0x08, 0x07];
    let body = envelope("", "", &raw, &[]);
    assert!(decode_k8s_protobuf_request_body(&body).is_err());
    let json = decode_k8s_protobuf_request_body_with_default(&body, Some(&scope)).unwrap();
    let v: serde_json::Value = serde_json::from_slice(&json).unwrap();
    assert_eq!(v["kind"], "DeleteOptions");
    assert_eq!(v["apiVersion"], "meta.k8s.io/v1");
    assert_eq!(v["gracePeriodSeconds"], 7);
}

// ---- the special messages that bypass the schema decoder: IntOrString,
// Quantity, Time/MicroTime (Timestamp) and RawExtension.

fn ld(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut v = vec![tag];
    let mut n = body.len();
    loop {
        let b = (n & 0x7f) as u8;
        n >>= 7;
        if n == 0 {
            v.push(b);
            break;
        }
        v.push(b | 0x80);
    }
    v.extend_from_slice(body);
    v
}

/// Service{spec: {ports: [{targetPort: <ios>}]}}.
fn service_with_target_port(ios: &[u8]) -> Result<Vec<u8>, String> {
    let port = ld(0x22, ios);
    let spec = ld(0x0a, &port);
    let raw = ld(0x12, &spec);
    decode_k8s_protobuf_request_body(&envelope("v1", "Service", &raw, &[]))
}

/// Deployment{spec: {strategy: {rollingUpdate: {maxUnavailable: <ios>}}}}.
fn deployment_with_max_unavailable(ios: &[u8]) -> Result<Vec<u8>, String> {
    let ru = ld(0x0a, ios);
    let strategy = ld(0x12, &ru);
    let spec = ld(0x22, &strategy);
    let raw = ld(0x12, &spec);
    decode_k8s_protobuf_request_body(&envelope("apps/v1", "Deployment", &raw, &[]))
}

/// Pod{spec: {containers: [{resources: {limits: {"cpu": <quantity>}}}]}}.
fn pod_with_cpu_limit(quantity: &[u8]) -> Result<Vec<u8>, String> {
    let mut entry = ld(0x0a, b"cpu");
    entry.extend(ld(0x12, quantity));
    let resources = ld(0x0a, &entry);
    let container = ld(0x42, &resources);
    let spec = ld(0x12, &container);
    let raw = ld(0x12, &spec);
    pod_with(&raw)
}

/// Pod{metadata: {creationTimestamp: <timestamp>}}.
fn pod_with_creation_timestamp(ts: &[u8]) -> Result<Vec<u8>, String> {
    let meta = ld(0x42, ts);
    pod_with(&ld(0x0a, &meta))
}

fn ten_byte_overflow(tag: u8) -> Vec<u8> {
    let mut v = vec![tag];
    v.extend_from_slice(&[0xff; 10]);
    v.push(0x01);
    v
}

#[test]
fn malformed_int_or_string_is_rejected_in_service_and_deployment() {
    // field 1 (Type, varint) as length-delimited.
    let wrong = [0x0a, 0x00];
    for r in [
        service_with_target_port(&wrong),
        deployment_with_max_unavailable(&wrong),
    ] {
        assert_eq!(r, Err("proto: wrong wireType = 2 for field Type".into()));
    }
    // IntVal as fixed32, StrVal as varint.
    assert_eq!(
        service_with_target_port(&[0x15, 0, 0, 0, 0]),
        Err("proto: wrong wireType = 5 for field IntVal".into())
    );
    assert_eq!(
        deployment_with_max_unavailable(&[0x18, 0x01]),
        Err("proto: wrong wireType = 0 for field StrVal".into())
    );
    // Truncated varint, overflow, bad length, illegal tag, end group.
    assert_eq!(
        service_with_target_port(&[0x10, 0x80]),
        Err("unexpected EOF".into())
    );
    assert_eq!(
        service_with_target_port(&ten_byte_overflow(0x10)),
        Err("proto: integer overflow".into())
    );
    assert_eq!(
        service_with_target_port(&[0x1a, 0x05, b'a']),
        Err("unexpected EOF".into())
    );
    assert_eq!(
        service_with_target_port(&[0x00, 0x00]),
        Err("proto: IntOrString: illegal tag 0 (wire type 0)".into())
    );
    assert_eq!(
        service_with_target_port(&[0x0c]),
        Err("proto: IntOrString: wiretype end group for non-group".into())
    );
    // A well-formed one still decodes.
    let ok = service_with_target_port(&[0x08, 0x01, 0x1a, 0x02, b'h', b'i']).unwrap();
    let v: serde_json::Value = serde_json::from_slice(&ok).unwrap();
    assert_eq!(v["spec"]["ports"][0]["targetPort"], "hi");
}

#[test]
fn malformed_quantity_is_rejected_inside_a_pod() {
    // The string field (1) as varint.
    assert_eq!(
        pod_with_cpu_limit(&[0x08, 0x01]),
        Err("proto: wrong wireType = 0 for field String_".into())
    );
    // Truncated varint of an unknown field, then overflow, then bad length.
    assert_eq!(
        pod_with_cpu_limit(&[0x10, 0x80]),
        Err("unexpected EOF".into())
    );
    assert_eq!(
        pod_with_cpu_limit(&ten_byte_overflow(0x10)),
        Err("proto: integer overflow".into())
    );
    assert_eq!(
        pod_with_cpu_limit(&[0x0a, 0x05, b'1']),
        Err("unexpected EOF".into())
    );
    assert_eq!(
        pod_with_cpu_limit(&[0x00]),
        Err("proto: Quantity: illegal tag 0 (wire type 0)".into())
    );
    let ok = pod_with_cpu_limit(&[0x0a, 0x04, b'1', b'0', b'0', b'm']).unwrap();
    let v: serde_json::Value = serde_json::from_slice(&ok).unwrap();
    assert_eq!(
        v["spec"]["containers"][0]["resources"]["limits"]["cpu"],
        "100m"
    );
}

#[test]
fn malformed_time_is_rejected_inside_a_pod() {
    // Seconds (1) as length-delimited, Nanos (2) as fixed64.
    assert_eq!(
        pod_with_creation_timestamp(&[0x0a, 0x00]),
        Err("proto: wrong wireType = 2 for field Seconds".into())
    );
    assert_eq!(
        pod_with_creation_timestamp(&[0x11, 0, 0, 0, 0, 0, 0, 0, 0]),
        Err("proto: wrong wireType = 1 for field Nanos".into())
    );
    assert_eq!(
        pod_with_creation_timestamp(&[0x08, 0x80]),
        Err("unexpected EOF".into())
    );
    assert_eq!(
        pod_with_creation_timestamp(&ten_byte_overflow(0x08)),
        Err("proto: integer overflow".into())
    );
    assert_eq!(
        pod_with_creation_timestamp(&[0x00]),
        Err("proto: Timestamp: illegal tag 0 (wire type 0)".into())
    );
    let ok = pod_with_creation_timestamp(&[0x08, 0x80, 0xa4, 0xfa, 0xd1, 0x06]).unwrap();
    let v: serde_json::Value = serde_json::from_slice(&ok).unwrap();
    assert!(v["metadata"]["creationTimestamp"].is_string());
}

#[test]
fn malformed_raw_extension_is_rejected_in_a_controller_revision() {
    let cr = |data: &[u8]| {
        let raw = ld(0x12, data);
        decode_k8s_protobuf_request_body(&envelope("apps/v1", "ControllerRevision", &raw, &[]))
    };
    assert_eq!(
        cr(&[0x08, 0x01]),
        Err("proto: wrong wireType = 0 for field Raw".into())
    );
    assert_eq!(cr(&[0x0a, 0x09, b'{']), Err("unexpected EOF".into()));
    assert_eq!(
        cr(&[0x00]),
        Err("proto: RawExtension: illegal tag 0 (wire type 0)".into())
    );
    let ok = cr(&[0x0a, 0x07, b'{', b'"', b'a', b'"', b':', b'1', b'}']).unwrap();
    let v: serde_json::Value = serde_json::from_slice(&ok).unwrap();
    assert_eq!(v["data"]["a"], 1);
}

// ---- an empty DELETE body is not decoded (handlers/delete.go:95 single,
// :272 collection: `if len(body) > 0`), through the real middleware.

mod through_router {
    use super::*;
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode};
    use axum::routing::any;
    use axum::Router;
    use http_body_util::BodyExt;
    use kubernetes_rs_middleware::{normalize_content_type_middleware, RequestScopeGvk};
    use tower::ServiceExt;

    const PB: &str = "application/vnd.kubernetes.protobuf";

    /// Echoes `<content-type>|<body>` of what the handler sees.
    async fn send(
        method: Method,
        uri: &str,
        body: Vec<u8>,
        scope: Option<DefaultGvk>,
    ) -> (StatusCode, String) {
        let app = Router::new()
            .route(
                "/*rest",
                any(|req: Request<Body>| async move {
                    let ct = req
                        .headers()
                        .get("content-type")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_string();
                    let b = req.into_body().collect().await.unwrap().to_bytes();
                    format!("{ct}|{}", String::from_utf8_lossy(&b))
                }),
            )
            .layer(axum::middleware::from_fn(normalize_content_type_middleware))
            .layer(axum::middleware::from_fn(
                move |mut req: Request<Body>, next: axum::middleware::Next| {
                    let scope = scope.clone();
                    async move {
                        if let Some(s) = scope {
                            req.extensions_mut().insert(RequestScopeGvk(s));
                        }
                        next.run(req).await
                    }
                },
            ));
        let resp = app
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .header("content-type", PB)
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = resp.status();
        let b = resp.into_body().collect().await.unwrap().to_bytes();
        (status, String::from_utf8_lossy(&b).into_owned())
    }

    fn delete_scope() -> Option<DefaultGvk> {
        Some(DefaultGvk {
            group: "meta.k8s.io".into(),
            version: "v1".into(),
            kind: "DeleteOptions".into(),
        })
    }

    #[tokio::test]
    async fn empty_delete_body_is_not_decoded() {
        // Single and collection DELETE, protobuf Content-Type, no body.
        for uri in ["/api/v1/namespaces/x/pods/p", "/api/v1/namespaces/x/pods"] {
            let (status, body) = send(Method::DELETE, uri, Vec::new(), delete_scope()).await;
            assert_eq!(status, StatusCode::OK, "{uri}: {body}");
            assert_eq!(body, "application/json|", "{uri}");
        }
    }

    #[tokio::test]
    async fn non_empty_delete_body_gets_the_delete_options_default() {
        let env = envelope("", "", &[0x08, 0x07], &[]);
        let (status, body) = send(
            Method::DELETE,
            "/api/v1/namespaces/x/pods/p",
            env,
            delete_scope(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let json = body.strip_prefix("application/json|").expect(&body);
        let v: serde_json::Value = serde_json::from_str(json).unwrap();
        assert_eq!(v["kind"], "DeleteOptions");
        assert_eq!(v["gracePeriodSeconds"], 7);
    }

    #[tokio::test]
    async fn empty_post_and_put_bodies_are_still_rejected() {
        for m in [Method::POST, Method::PUT] {
            let (status, body) = send(m, "/api/v1/namespaces/x/pods", Vec::new(), None).await;
            assert_eq!(status, StatusCode::BAD_REQUEST);
            assert!(body.contains("empty data"), "{body}");
        }
    }
}

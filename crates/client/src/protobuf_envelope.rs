//! The Kubernetes protobuf wire envelope (`k8s\0` + `runtime.Unknown`) for
//! client-go protobuf support (`Serializer.Decode` / `Encode` of
//! `runtime/serializer/protobuf/protobuf.go`).
//!
//! The implementation lives in [`kubernetes_rs_protobuf::envelope`] so the
//! client and the api-server share one generated-`Unmarshal` walker
//! (`skipGenerated`, wire-type and field-number checks) instead of two wire
//! parsers. Content negotiation, per-kind message decoding and the
//! `Accept` header are in [`crate::content`].

pub use kubernetes_rs_protobuf::envelope::{
    decode_unknown, encode_unknown, Unknown, CONTENT_TYPE_PROTOBUF, PROTO_ENCODING_PREFIX,
};
pub use kubernetes_rs_protobuf::DecodeError;

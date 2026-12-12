# protoenvelope oracle

| | |
|---|---|
| Upstream | `k8s.io/apimachinery/pkg/runtime/serializer/protobuf` `Serializer.Decode` (into a `*runtime.Unknown`) and `Serializer.Encode` (of a `*runtime.Unknown`), which run the generated `runtime.Unknown` / `TypeMeta` `Unmarshal` and `MarshalTo` of `runtime/generated.pb.go` |
| Upstream tests | `runtime/serializer/protobuf/protobuf_test.go`, `runtime/types_proto.go` users |
| Pin | `UPSTREAM` (release-1.35 + exact commit) |
| Regenerate | `bash conformance/oracle/regen.sh protoenvelope` (Go) |
| Rust under test | `crates/protobuf/src/envelope.rs` (re-exported by `crates/client/src/protobuf_envelope.rs`) |
| Rust test | `crates/protobuf/tests/it/oracle_protoenvelope.rs` |

## Inputs
`gen_cases.py` (seeded): prefix and framing errors, valid messages, every wire
type on every known field of `Unknown` and `TypeMeta`, field number zero, end
groups, unknown fields incl. nested groups, truncation, varint overflow,
negative and huge lengths, nested-error ordering, invalid UTF-8, repeated
fields, the `RecognizesData` content-type rule, encode cases (nil vs empty
`Raw`, empty strings), field numbers beyond int32 (signed error text, wrap onto known fields), and 500 seeded byte mutations of valid envelopes.

## Compared
Decode: the error string, or apiVersion / kind / raw (nil vs empty) /
contentEncoding / contentType, all as hex. Encode: the full message bytes.

## Pinned divergences
None.

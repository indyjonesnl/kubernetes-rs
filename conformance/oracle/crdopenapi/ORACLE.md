# crdopenapi oracle

| | |
|---|---|
| Upstream | apiextensions-apiserver `pkg/controller/openapi/builder` (`BuildOpenAPIV2`, `BuildOpenAPIV3`) |
| Upstream tests | `builder/builder_test.go`, `builder/merge_test.go`, `v2/conversion_test.go`, `pkg/apiserver/schema/{unfold,skeleton,kubeopenapi}_test.go` |
| Pin | `UPSTREAM` |
| Regenerate | `bash conformance/oracle/regen.sh crdopenapi` |
| Rust under test | `crates/common/src/crd_openapi.rs` (schemas), `crates/common/src/crd_openapi_spec.rs` (paths, parameters, definitions), `crates/api-server/src/crd_openapi.rs` (`merge.go`, controllers) |
| Rust test | `crates/api-server/tests/it/oracle_crdopenapi.rs` |

## Inputs
191 CRDs (`gen_cases.py`, seed 4796): shape cases (each type, nesting,
int-or-string, nullable, preserve-unknown-fields, embedded resources,
additionalProperties, validations) for Namespaced and Cluster scope, no
schema, CRD-level preserveUnknownFields, selectableFields, names and versions
variants, path cases (`paths: true`) and 60 random schemas.

## Compared per case
Go emits the `kind` and `List` definition JSON, the sorted definition names
and, for path cases (16), `paths`, `info`, the other definitions and (v2) the
deduplicated shared `parameters`, for both v2 and v3. The Rust test compares
all of them and the error string.

`gen_data.py` writes `crates/common/src/crd_openapi_data.json`: the query
parameters of the metav1 options structs (from `../kubernetes` source, like
`AddObjectParams`) and the 15 definitions the builder publishes next to the
CRD's own (copied from Go's output, re-run after `regen.sh`).

## Status
Schemas, paths, parameters and definitions: all comparisons match, no pinned
divergences. Mutation checks: dropping the nullable `required` filter and the
embedded-resource `kind` required entry (schema layer); swapping the parameter
hash's JSON key order and a verb phrase in the operation description (paths: 32
mismatches).

`merge.go` (`MergeSpecs`, `MergeSpecsV3`) and the openapi/openapiv3 controllers
are ported in `crates/api-server/src/crd_openapi.rs` and unit-tested in
`crates/apiserver-handlers-openapi/tests/it/crd_openapi_merge_test.rs`; `handlers/openapi.rs` serves their output.

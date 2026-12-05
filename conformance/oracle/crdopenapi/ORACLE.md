# crdopenapi oracle

| | |
|---|---|
| Upstream | apiextensions-apiserver `pkg/controller/openapi/builder` (`BuildOpenAPIV2`, `BuildOpenAPIV3`) |
| Upstream tests | `builder/builder_test.go`, `builder/merge_test.go`, `v2/conversion_test.go`, `pkg/apiserver/schema/{unfold,skeleton,kubeopenapi}_test.go` |
| Pin | `UPSTREAM` |
| Regenerate | `bash conformance/oracle/regen.sh crdopenapi` |
| Rust under test | `crates/common/src/crd_openapi.rs` |
| Rust test | `crates/api-server/tests/it/oracle_crdopenapi.rs` |

## Inputs
191 CRDs (`gen_cases.py`, seed 4796): shape cases (each type, nesting,
int-or-string, nullable, preserve-unknown-fields, embedded resources,
additionalProperties, validations) for Namespaced and Cluster scope, no
schema, CRD-level preserveUnknownFields, selectableFields, names and versions
variants, path cases (`paths: true`) and 60 random schemas.

## Compared per case
Go emits the `kind` and `List` definition JSON, the sorted definition names
and, for path cases, `paths`/`info`/other definitions, for both v2 and v3.
The Rust test currently compares `kind`, `list` and the error string.

## Status
Schema layer (increment 1): 382/382 comparisons match, no pinned divergences.
Mutation checks: dropping the nullable `required` filter (3 mismatches) and
the embedded-resource `kind` required entry (20 mismatches) are detected.

Not yet ported: paths/operations, parameters dedup, definitions merge
(`builder.go` route generation, `merge.go`), and wiring into
`handlers/openapi.rs`. Tracked in #4830.

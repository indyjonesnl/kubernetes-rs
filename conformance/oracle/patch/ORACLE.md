# Oracle: PATCH patchers (JSON patch, JSON merge patch, strategic merge)

Upstream (`oracle.go`): the non-apply patchers of
`apiserver/pkg/endpoints/handlers/patch.go`: `jsonPatcher.applyJSPatch`
(`jsonpatch.DecodePatch` + `Apply`, `jsonpatch.MergePatch`, the
operation-count limit) and `strategicPatchObject`'s
`strategicpatch.StrategicMergeMapPatch` against the versioned struct
(client-go scheme), with the handler's error mapping
(`NewBadRequest`, `NewGenericServerResponse(422)`, `interpretStrategicMergePatchError`).
Patches are sent as raw text, and the Rust side is given the same raw body, because json-patch.v4 `test` compares scalars by their raw bytes (`"\u0041lways"` is not `"Always"`, `8e1` is not `80`; `test-raw-*` cases). Output per case: `{id, ok, result, status}`.

Rust: `crates/api-server/tests/it/oracle_patch.rs` runs
`decode_patch_document` -> `apply_patch_with_schema` -> `patch_error` -> the
Status the error becomes. Results compare exactly; Status compares
code/reason/details, then message.

Regenerate: `conformance/oracle/regen.sh patch` (clean `release-1.35` in
`../kubernetes`). `ORACLE_DUMP=/tmp/d.json` (blank `known-divergences.json`
first) lists mismatches.

Not covered (tracked in the #4791 follow-up): server-side apply
(`applyPatcher`, structured-merge-diff `FieldManager`), `fieldValidation`
strict/warn decoding, the CRD (unstructured) strategic-merge refusal.

Fixed with this oracle (test-first, see the unit tests named below):
- JSON patch is now a port of json-patch v4 (`common/src/patch/jsonpatch.rs`):
  out-of-range `add` index used to panic; negative indices; `replace`/`copy`
  quirks on missing keys; no auto-created parents; `""`/`/` path handling.
  Tests: `json_patch_array_index`, `patch_json_patch_semantics_test`.
- Merge patch `pruneNulls` of newly added nested objects.
  Test: `json_merge_patch_null_pruning`.
- Strategic patch body that is not an object is a 400; `null` is empty.
  Test: `patch_decode_test`.

Decode error text is Go's `encoding/json` `SyntaxError` wording (`common/src/patch/gojson.rs`, port of scanner.go); no known divergences.
Related: [[oracle-validation]] [[oracle-defaulting]].

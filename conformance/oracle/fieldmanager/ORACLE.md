# fieldmanager oracle (server-side apply field management)

| | |
|---|---|
| Upstream | `k8s.io/apimachinery/pkg/util/managedfields` (`NewDefaultFieldManager`, `NewDefaultCRDFieldManager`, `FieldManager.Update` / `Apply` / `UpdateNoErrors` with the full default chain: version check, last-applied, skip-non-applied, cap-managers, build-manager-info, managed-fields updater, strip-meta, structured merge), typed converters from `NewTypeConverter` / `NewDeducedTypeConverter`, and `sigs.k8s.io/structured-merge-diff/v6` underneath |
| Upstream tests mirrored | `managedfields/internal/{fieldmanager,managedfieldsupdater,capmanagers,skipnonapplied,versioncheck,conflict,structuredmerge}_test.go`, `structured-merge-diff` `merge/{update,multiple_appliers,set_test}` |
| Tracks | #4791, #4804 (programme #4765) |
| Pin | `UPSTREAM` (release-1.35 + exact commit) |
| Regenerate | `bash conformance/oracle/regen.sh fieldmanager` |
| Rust under test | `crates/common/src/fieldmanager/` (`FieldManager::apply_value`, `update_managed`, `Managed`, `Fields`), `crates/api-server/src/fieldmanager/schemas.rs`, `handlers::custom_resource::serving_structural_schema` |
| Rust test | `crates/api-server/tests/it/oracle_fieldmanager.rs` |

## Inputs
`gen_cases.py` writes 159 hand-written cases (338 steps): each is a sequence of
`create` / `update` / `apply` steps (manager, force, object) on one object.
124 run on built-in typed kinds (ConfigMap, Deployment, Pod, Service, Job; the
real kube-apiserver OpenAPI models, built as `genericapiserver.getOpenAPIModels`
does), 26 on a CRD with a structural schema (map/set/atomic lists, atomic and
granular maps, int-or-string, preserve-unknown-fields, embedded metadata; built
as `buildOpenAPIModelsForApply` does) and 9 on a schemaless CRD
(`NewDeducedTypeConverter`). Some run on a subresource (`status`,
`ephemeralcontainers`) and some with `resetFields`.

The harness models the server between requests: after the write that creates
the object it stamps `metadata.uid`, and an update body inherits the live uid
(`skipNonAppliedManager` decides create-vs-update by an empty UID).

## Compared per step
`ok`; the `managedFields` entries (manager, operation, apiVersion, subresource,
fieldsType, `fieldsV1`, time present); the object without `managedFields`; and
for a failed step either the conflicting (manager, path) pairs of the
`FieldManagerConflict` Status causes or the error message (cut before Go's `%v`
of a Go value). Entries are ordered by every key except the time: wall-clock
seconds are not reproducible. Cases that depend on the second a manager's time
falls in (`capUpdateManagers`) are re-run by both sides until they do not
straddle a second.

## Found by this oracle (fixed here)
- An applier's set listed the node of every granular map it set (`f:data: {".": {}, ...}`).
  `ToFieldSet` (`typed/tofieldset.go:137-153`) lists a declared map's keys only; the
  `.` entry is `Compare`'s (an Update). `Fields::to_field_set` now gives the applier's set.
  It accounted for most of the first run's 103 differing cases.
- `Compare` reports a struct or list that exists on one side only (`typed/compare.go:96-104`),
  so an Update entry for a created `spec` / `containers` carries `.`; Rust only did that for
  granular maps and list items. `Fields` now tracks those nodes.
- Pruning (`typed/remove.go:112-176`) drops a container the removal emptied; Rust left
  `data: {}` after the last key was dropped.

## Known divergences (33 cases, `known-divergences.json`)
Each entry holds the exact Rust output of the differing steps.
- #5035 apply lacks `versionCheckManager`, `metadata.managedFields must be nil` and the typed
  conversion errors (unknown field, wrong type, duplicate list keys).
- #5037 no typed schema for core/v1 (ConfigMap `ownerReferences`, Service `ports`, Pod `status`).
- #5038 list merge order of `typed/merge.go visitListItems`.
- #5039 schemaless CRDs / preserve-unknown-fields (`NewDeducedTypeConverter` semantics, `null`, `1 == 1.0`).

## Not covered
- The 409 Status itself. Upstream builds `NewConflictError` (causes, grouped message,
  `using v1 at <time>`); Rust renders its own text without causes (#5036). Go's Status is in
  `expected.json`; the test asserts only the (manager, path) pairs.
- Typed Go structs: the oracle feeds unstructured objects, so struct zero values and
  defaulting (`creationTimestamp: null`, empty `status`) are not exercised; Rust is driven
  through `serde_json::Value` for the same reason.
- Version conversion between apiVersions (`versionConverter`, multi-version CRDs): the oracle
  uses the single-version identity converter, as upstream's own fake does.
- The order of the entries in `managedFields` (sorted by time upstream) and the exact timestamps.
- HTTP handler concerns: query parameters, `fieldValidation`, `force` defaulting, admission,
  and the generic `managedFields` reset on `PUT`/`PATCH` bodies beyond what `Update` itself does.
- Kinds beyond ConfigMap, Deployment, Pod, Service, Job and the two CRD flavours.

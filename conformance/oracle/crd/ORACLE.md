# crd oracle

| | |
|---|---|
| Upstream | apiextensions-apiserver `pkg/apiserver/schema` (`NewStructural`), `schema/pruning` (`PruneWithOptions`), `schema/defaulting` (`Default`, `PruneNonNullableNullsWithoutDefaults`), `schema/listtype` (`ValidateListSetsAndMaps`), `pkg/apiserver/validation` (`NewSchemaValidator`, `ValidateCustomResource`) |
| Upstream tests | `pruning/algorithm_test.go`, `defaulting/algorithm_test.go`, `listtype/validation_test.go`, `validation/validation_test.go` |
| Pin | `UPSTREAM` |
| Regenerate | `bash conformance/oracle/regen.sh crd` |
| Rust under test | `crates/common/src/validation/structural/*`, `crates/common/src/schema_validation.rs` |
| Rust test | `crates/common/tests/it/oracle_crd.rs` |

## Inputs
9 hand-written structural schemas (basic validations, preserve-unknown,
embedded resources, list-map/set/atomic, defaults, combinators and formats,
additionalProperties, two schemas `NewStructural` rejects) x hand-picked and
seeded random objects (`gen_cases.py`, seed 4796). 195 cases; each is run with
and without `isResourceRoot`.

## Compared per case
`NewStructural` ok/error text; pruned object and sorted pruned paths; defaulted
object; object after `PruneNonNullableNullsWithoutDefaults`; list-type
errors (exact text); schema validation **decision** (valid / invalid).

## Not compared (follow-up)
The exact validation error text: Rust's `SchemaValidator` returns the first
error in its own wording, upstream returns the full `field.ErrorList`.
Tracked in the follow-up issue. CEL rules, ratcheting and OpenAPI publishing
are also out of this first pass.

## Found by this oracle (fixed)
- `multipleOf` was never enforced (`validate/values.go` `MultipleOf`).
- Schemas in `additionalProperties` were not applied to map values (type,
  nullability, nested constraints), so e.g. a `null` or array under a
  string-valued map passed validation.

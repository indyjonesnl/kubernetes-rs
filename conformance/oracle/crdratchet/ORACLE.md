# crdratchet oracle

| | |
|---|---|
| Upstream | apiextensions-apiserver `pkg/registry/customresource` (`customResourceStrategy.ValidateUpdate`, `customResourceValidator.ValidateUpdate`), `pkg/apiserver/validation` (`ValidateCustomResourceUpdate`, `RatchetingSchemaValidator`), apiserver `pkg/cel/common` (`CorrelatedObject`, `MapList`) |
| Pin | `UPSTREAM` |
| Regenerate | `bash conformance/oracle/regen.sh crdratchet` |
| Rust under test | `crates/cel/src/openapi_validate.rs` (`validate_custom_resource_update`), `crates/common/src/correlated.rs` (`Corr`), wired into `crates/api-server/src/handlers/custom_resource.rs` (update path) |
| Rust test | `crates/cel/tests/it/oracle_crdratchet.rs`; handler wiring: `crates/apiserver-handlers-apiextensions/tests/it/custom_resource_update_validation_test.rs` |

## Inputs
4156 cases of (schema, old, new) from `gen_cases.py`: every (old, new) pair over
pools for scalar constraints, objects (required, per-field, `kind`/`apiVersion`
on the root), `additionalProperties`, properties outside the schema,
`x-kubernetes-preserve-unknown-fields`, lists of every list type (atomic, set,
map with one and two keys; item-level and list-level constraints,
reorderings), allOf/anyOf/oneOf/not, the MatchCount arithmetic, nulls and type
changes, plus 500 seeded random schemas with mutated values.
`patternProperties` and `dependencies` are left out: structural schemas reject
them, so a CRD cannot carry them.

## Compared per case
The full sorted `field.ErrorList` `Error()` strings after ratcheting, with the
validator built as the strategy builds it (`NewSchemaValidator`,
`NewCorrelatedObject(new, old, &model.Structural{...})`, `WithRatcheting`).

## Mutation checks (each fails the oracle)
Never ratcheting (1079 cases); ratcheting the root `kind`/`apiVersion`; list
equality by position instead of by map-list key.

## Not covered (follow-up)
The `ValidateUpdate` steps around the schema validator
(`ValidateObjectMetaAccessorUpdate`, `schemaobjectmeta.Validate`,
`structurallisttype`) and the CEL half have their own oracles.

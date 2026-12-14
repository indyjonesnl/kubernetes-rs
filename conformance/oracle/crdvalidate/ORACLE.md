# crdvalidate oracle

| | |
|---|---|
| Upstream | apiextensions-apiserver `pkg/apiserver/validation` (`NewSchemaValidator`, `ValidateCustomResource`, `kubeOpenAPIResultToFieldErrors`, `formats.go`); kube-openapi `pkg/validation/{validate,errors,strfmt}` |
| Pin | `UPSTREAM` |
| Regenerate | `bash conformance/oracle/regen.sh crdvalidate` |
| Rust under test | `crates/common/src/openapi_validate.rs` (`validate_custom_resource`), wired into `crates/api-server/src/handlers/custom_resource.rs` (create path) |
| Rust test | `crates/common/tests/it/oracle_crdvalidate.rs` |

## Inputs
6843 cases (`gen_cases.py`): type/nullable/int-or-string, string
length+pattern, enums, numbers+multipleOf, every supported format with valid
and invalid values, arrays/uniqueItems/additionalItems, objects/required/
additionalProperties/dependencies, allOf/anyOf/oneOf/not, path shapes, the anyOf/oneOf MatchCount arithmetic (a typed vs an untyped branch picks
different best failures), plus 400 seeded random schemas x 4 values.

## Compared per case
The full sorted `field.ErrorList` `Error()` strings (exact text, every error).

## Skipped
16 cases where upstream itself panics (`additionalItems` without `items`);
the oracle records `panic` and the Rust test skips them.

## Found by this oracle (fixed)
Old `SchemaValidator`: 5627 text mismatches and 774 decision mismatches
(allOf/anyOf/oneOf/not unenforced, formats unchecked, first-error-only).
Replaced on the create path by a faithful port.

## Not covered (follow-up)
The update path is covered by `../crdratchet/`. `defaulting.rs` does not use the
validator (it is `apply_defaults`; see the defaulting oracle).

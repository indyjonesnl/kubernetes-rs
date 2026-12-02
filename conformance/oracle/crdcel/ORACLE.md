# crdcel oracle

| | |
|---|---|
| Upstream | apiextensions-apiserver `pkg/apiserver/schema/cel` (`NewValidator`, `Validator.Validate`, `WithRatcheting`) |
| Upstream tests | `schema/cel/validation_test.go` (`TestValidationExpressions`, `TestRatcheting`, `TestCelCostBudget`, `TestValidationExpressionsAtSchemaLevels`) |
| Pin | `UPSTREAM` |
| Regenerate | `bash conformance/oracle/regen.sh crdcel` |
| Rust under test | `crates/api-server/src/handlers/cel_validation.rs` |
| Rust test | `crates/api-server/tests/it/oracle_crdcel.rs` |

## Inputs
Hand-written structural schemas carrying `x-kubernetes-validations` x
(object, oldObject, budget) triples (`gen_cases.py`). Covers: plain failing
rules, `message`, `messageExpression` (ok / failing / empty), `reason`
(FieldValueForbidden/Required/Duplicate/other), `fieldPath`, transition rules
on create and update, `optionalOldSelf`, rules on array items and map values,
null values, runtime errors, ratcheting (unchanged value => warning not
error), cost budget exhaustion.

## Compared per case
Sorted error strings (`field.Error.Error()`: path, type, bad value, detail),
sorted warning strings, remaining cost budget.

## Found by this oracle (fixed)
`validate_cel_expressions` is a port of `Validator.validate*` (walk order,
`validateExpressions`, `fieldErrorForReason`, `ratchetingOptions` /
`CorrelatedObject.CachedDeepEqual`). Starting from the previous per-rule
evaluator, 62 of 98 cases differed. Fixed:
- error type and bad value: `reason` (Forbidden / Required / Duplicate),
  omitted value for object/array, scalar bad value rendered;
- default detail `failed rule: <rule>`; `message` trimmed;
- `fieldPath` (normalised via `ValidFieldPath`, `.m['k']` -> `m[k]`);
- ratcheting: unchanged correlatable values turn errors into warnings, with
  the nearest-correlatable-ancestor rule; transition rules never ratchet;
- cost budget exhaustion error text and `-1` remaining budget;
- cel-go runtime error text (`no such key`, `division by zero`,
  `integer overflow`, `index out of bounds`).

## Pinned divergences (17, `known-divergences.json`)
- Static checking: upstream compiles every rule against the schema type and
  reports `rule compile error: compilation failed: ...`; the Rust CEL has no
  type checker, so unknown fields, type mismatches, undeclared names and a
  non-bool rule evaluate (or fail) at run time with other text
  (`rt-nosuchkey`, `fn-escape`, `fn-preserve`, `compile-*`).
- Missing functions: `quantity()` and `url()` are undeclared (`fn-quantity`,
  `fn-url`).
- Runtime cost differs by 1-3 units from the cel-go cost tracker
  (`msgexpr-*`, `int-or-string*`, `fn-set`, `fn-map`, `plain-4`: a value that
  fails conversion is charged by upstream, free here).

## Not wired
The create/update handler (`validate_cr_rules`, `evaluate_cr_rules_with_paths`)
still uses the older per-rule evaluator; only `validate_cel_expressions` is
oracle-checked. Tracked in the follow-up issue.

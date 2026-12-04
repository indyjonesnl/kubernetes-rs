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

## Added later: kubernetes.quantity / kubernetes.urls (#4816)
`quantity()`, `isQuantity`, `sign(q)`, `isLessThan/GreaterThan`, `compareTo`,
`add/sub` (Quantity and int), `isInteger/asInteger/asApproximateFloat`, and
`url()`, `isURL`, `getScheme/Host/Hostname/Port/EscapedPath/Query` were
undeclared (85 mismatching cases when the corpus was added, red before the
fix). Ported from `apiserver/pkg/cel/library/{quantity,urls}.go` in
`crates/common/src/cel_k8s_libs.rs`, with Go's `net/url` parser ported rather
than the WHATWG `url` crate. The corpus also pins `ParseQuantity` edge cases
(`quantity-parse-*`, `quantity-int-*`): upstream accepts `Mi`, `.`, `-` as 0,
and `AsInt64` only succeeds for an `int64Amount` with scale >= 0 (`1500m`,
`1Pi`, 19-digit values do not convert). `Quantity::parse` was a stricter
re-derivation and is now a port of `parseQuantityString`/`ParseQuantity`
(`Quantity::parse_go`), error text included. Cost: a standard type
identifier (`int`, `string`, ...) is a checker-folded constant and costs 0
(`type(x) == int`).

## allOf (added after review)
`NewValidator` is gated by `hasXValidations` (validation.go:896-917), which does
not look at `allOf`: a schema whose only rules sit under `allOf` gets no
validator and those rules never run (`allof-only-*`, upstream 1.35 quirk,
pinned by the oracle). With a rule elsewhere the validator exists and
`Validator.validate` evaluates every `AllOfValidators` entry (:322-335) against
the parent node (`validator(nestedToStructural(&allOf), nodeSchema, ...)`,
:155-158): the node's type decides the reported bad value (omitted for
object/array) and types `self` (`allof-with-gate-*`, `allof-two-branches`,
`allof-plus-own-rule`). Rust: `CelWalk::validate_all_of`. Known gap: rules on
properties/items declared *inside* an allOf entry use the entry's own typing.

## Pinned divergences (12, `known-divergences.json`)
- Static checking: upstream compiles every rule against the schema type and
  reports `rule compile error: compilation failed: ...`; the Rust CEL has no
  type checker in this path, so unknown fields, type mismatches, undeclared
  names and a non-bool rule evaluate (or fail) at run time with other text
  (`rt-nosuchkey`, `fn-escape`, `fn-preserve`, `compile-*`). A CRD with such a
  rule is rejected at create time, so the text is not reachable through the API.
  Not covered either: `q.sign()` and `string(url)` are compile errors upstream
  (kept out of the corpus).
- Runtime cost differs by 1-3 units from the cel-go cost tracker
  (`msgexpr-*`, `fn-set`, `plain-4`: a value that fails conversion is charged
  by upstream, free here).

## Not wired
The create/update handler (`validate_cr_rules`, `evaluate_cr_rules_with_paths`)
still uses the older per-rule evaluator; only `validate_cel_expressions` is
oracle-checked. Tracked in the follow-up issue.

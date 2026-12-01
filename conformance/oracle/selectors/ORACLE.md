# selectors oracle

| | |
|---|---|
| Upstream | `k8s.io/apimachinery/pkg/labels` (`Parse`, `Selector.String`, `.Requirements`, `.Matches`) and `pkg/fields` (`ParseSelector`, `Selector.String`, `.Requirements`, `.Matches`) |
| Upstream tests | `labels/selector_test.go`, `fields/selector_test.go` |
| Pin | `UPSTREAM` (release-1.35 + exact commit) |
| Regenerate | `bash conformance/oracle/regen.sh selectors` |
| Rust under test | `crates/common/src/label_selector.rs`, `field_selector.rs` |
| Rust test | `crates/common/tests/it/oracle_selectors.rs` |

## Inputs (`cases.json`, seeded by `gen_cases.py`)
Hand-written edge cases (empty, whitespace, `in`/`notin` sets, `gt`/`lt`,
key prefix/length limits, unicode, escapes) plus seeded random strings and
structured random selectors. 6 label sets and 5 field sets drive `Matches`.

## Compared per case
`ok`, exact error message, normalised `String()`, `Requirements()` (key,
operator, sorted values) and `Matches` against every set. Field selectors are
matched by nesting the flat field set into JSON (`metadata.name` ->
`{"metadata":{"name":..}}`).

## Found by this oracle (fixed)
- Label key errors from the parser rendered an empty path; upstream prints
  `<nil>` (`selector.go:762`, nil `*field.Path`). Added `Path::nil()`.
- A field term with empty field and value (`=`, `!=`, `==`) is dropped by
  upstream `Transform`; Rust kept it as a requirement.

- Field `Matches` treated any missing field as `"false"`. Upstream matches a
  flat `fields.Set` where an absent key is `""`, and only the typed fields
  `ToSelectableFields` formats are zero-valued: bools `"false"`
  (`spec.hostNetwork`, `spec.unschedulable`), ints `"0"` (`status.replicas`,
  `status.successful` which reads `Status.Succeeded`). Replaced by
  `selectable_value` with those typed defaults; JSON `null` is now absent.

## Known divergences
None (`known-divergences.json` is empty).

## Not covered by this oracle
The mapping from a resource to its selectable field set (per-resource
`ToSelectableFields`, and the "field label not supported" rejection) is not
exercised here: this oracle feeds flat sets. A follow-up oracle should run the
real `ToSelectableFields` for pods, nodes, events, jobs, replicasets and
replicationcontrollers over generated objects and compare against Rust.

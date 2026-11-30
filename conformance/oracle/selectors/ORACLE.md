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

## Known divergences (`known-divergences.json`, 28 cases)
Field `Matches` with the value `false` on a missing field: Rust treats a
missing JSON field as `"false"`; upstream matches a flat set where missing is
`""`. Each entry pins Rust's exact output, so only this difference is tolerated.

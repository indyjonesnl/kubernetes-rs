# api-errors oracle

| | |
|---|---|
| Upstream | `apimachinery/pkg/api/errors` (all `New*` constructors, `ReasonForError`, `Is*`, `SuggestsClientDelay`) and `apiserver/.../responsewriters.ErrorToAPIStatus` |
| Upstream tests | `errors/errors_test.go`, `responsewriters/status_test.go` |
| Pin | `UPSTREAM` (release-1.35 + exact commit) |
| Regenerate | `bash conformance/oracle/regen.sh api-errors` |
| Rust under test | `crates/common/src/api_errors.rs` (new), `error.rs` (`generic_server_response`, `error_to_api_status`, `IntoResponse`), `crates/client/src/api_status.rs` (predicates), `registry/rest.rs` and `rbac/policybased.rs` (live helpers) |
| Rust test | `crates/api-server/tests/it/oracle_api_errors.rs` |

## Inputs (`cases.json`, seeded by `gen_cases.py`)
~1,470 cases: every constructor over core and grouped resources, empty and
quoted names, empty messages, retry-after 0 and non-zero; `NewInvalid` over
every field-error type (ordering, duplicates, empty list); `NewGenericServerResponse`
over 17 status codes x 3 verbs x identities x messages; plain and wrapped Go errors.

## Compared per case (three tests)
1. `api_errors_match_upstream`: the whole `Status` (canonical JSON, after
   `ErrorToAPIStatus`), `ReasonForError`, the 12 client `Is*` predicates and
   `SuggestsClientDelay` run on the raw Status as a client decodes it. A wrapped
   error checks the client's `errors.As` equivalent (`anyhow` chain).
2. `responses_carry_the_upstream_status`: `IntoResponse` writes the HTTP code,
   the normalised body and `Retry-After`.
3. `live_helpers_match_upstream`: the helpers handlers call today, rendered
   through `IntoResponse`, against the same upstream constructor.

## Found by this oracle
Fixed here:
- `generic_server_response` emitted reason `"Unknown"` for an unrecognised code;
  `StatusReasonUnknown` is `""` and is omitted on the wire.
- A Status with `code: 0` was written with body `code: 0`; `ErrorToAPIStatus`
  turns it into 500 (200 for a `Success`). Added `error_to_api_status`.
- The 22 upstream constructors Rust lacked are ported in `api_errors.rs`
  (they matched on first run).

Pinned (`known-divergences.json`, 245 `live/*` entries): the live helpers
`rest::not_found`, `rest::conflict`, `rest::internal_error` and
`policybased::new_forbidden` build a flat message that `IntoResponse` re-parses,
so a non-core group lands in `details.kind` with no `details.group`, names are
not `%q`-quoted, `Forbidden` has no details and `InternalError` no cause. Not
fixed in this PR: ~85 sites and tests match the legacy `Error::NotFound(_)` /
`Conflict` variants, so migrating them is its own change (tracked in an issue).

## Not covered
Which constructor a given endpoint picks for a given request (needs HTTP-level
fixtures, recorded from a real 1.35 API server), content negotiation of the error
body, protobuf error encoding.

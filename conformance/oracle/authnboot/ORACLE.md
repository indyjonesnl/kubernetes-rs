# Oracle: bootstrap-token authenticator

Upstream (`oracle.go`): the real
`plugin/pkg/auth/authenticator/token/bootstrap` `TokenAuthenticator` (with
`bootstraptokenutil.ParseToken`, `bootstrapsecretutil.GetData/HasExpired/GetGroups`),
backed by an informer-cache Secret lister scoped to `kube-system`.

Rust: `crates/api-server/tests/it/oracle_authnboot.rs` runs
`BootstrapTokenAuthenticator` (`bootstrap_token_authenticator.rs`) over a
`MemoryStorage`. Compared: ok, error, user name and groups.

Corpus (133 cases): token shape (17 malformed forms), missing/other-namespace/
deleted secrets, wrong type, nil vs empty data, secret and id mismatches,
usage flag values, expiration forms (past, future, empty, garbage, offsets,
fractions, date-only), 23 `auth-extra-groups` values (ordering, dedup, length
limits, invalid names) and 60 seeded random combinations.

Result: 0 pinned divergences; the existing port already matched. Mutation
check: loosening the group-length limit and the expiry comparison makes the
test fail (2 divergences), so the corpus does constrain both.

Regenerate: `conformance/oracle/regen.sh authnboot`.
Not covered: lister errors other than NotFound (the Go lister cannot be made to
fail here).

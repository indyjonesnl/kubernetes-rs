# Oracle: subresource validation without a registry strategy

Upstream (`oracle.go`): `ValidatePodBinding` + `ToAggregate`
(`BindingREST.Create`), `ValidateScale` + `NewInvalid` (the `*/scale` REST
storage) and `ValidateTokenRequest` + `NewInvalid`
(`serviceaccounts/token`), each after `UniversalDecoder`.

Rust: `crates/api-server/tests/it/oracle_subresources.rs`.

Regenerate: `conformance/oracle/regen.sh subresources`.

The `status`, `resize` and `ephemeralcontainers` strategies are in
[[oracle-validation]]. Errors are also covered by [[oracle-api-errors]].

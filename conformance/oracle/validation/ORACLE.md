# Oracle: registry validation (`rest.BeforeCreate` / `rest.BeforeUpdate`)

Upstream: `oracle.go` runs each case through the real strategy (`pod.Strategy`,
`deployment.Strategy`, ... 27 kinds): `UniversalDecoder` (defaulting), then
`rest.FillObjectMetaSystemFields` + `rest.BeforeCreate`, or `rest.BeforeUpdate`
against a stored copy. Output per case: ok/invalid/decode, the
`ErrorToAPIStatus` body, warnings, and the resulting object.

Rust: `crates/api-server/tests/it/oracle_validation.rs` runs deserialize,
`convert_to_internal`, `fill_object_meta_system_fields`, `before_create` /
`before_update`, then `with_group_kind` into a Status.

Regenerate: `conformance/oracle/regen.sh validation` (needs `../kubernetes` at
a clean `release-1.35`). Debug: `ORACLE_DUMP=/tmp/d.json` (blank
`known-divergences.json` first) writes every mismatch.

Random values (UUIDs, `generateName` suffixes, label-set order) are masked.
Comparison drops null/false/empty values, so explicit-empty vs omitted is not
distinguished (#4786).

`known-divergences.json` pins the exact Rust output of every remaining
mismatch (see #4789 follow-ups); a fix makes the pin fail, so delete it then.
Fixed in this PR: core `validateKubeFinalizerName` on every kind's metadata.
Related: [[oracle-defaulting]] [[oracle-api-errors]].

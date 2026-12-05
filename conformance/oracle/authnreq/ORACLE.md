# Oracle: request authenticators (front-proxy headers, anonymous, union)

Upstream (`oracle.go`): the real `headerrequest.New` (trim/empty-header
validation, `AuthenticateRequest`, `ClearAuthenticationHeaders`),
`anonymous.NewAuthenticator` (path conditions), `union.New` /
`union.NewFailOnError` (error aggregation, short-circuit) and
`group.NewAuthenticatedGroupAdder`, driven over an `http.Request` built from
the case's headers and path. Stub authenticators (`RequestFunc`) give the union
ok / not-ok / error members.

Rust: `crates/api-server/tests/it/oracle_authnreq.rs` runs
`RequestHeaderConfig::new` + `RequestHeaderAuthenticator`,
`AnonymousAuthenticator`, `UnionAuthenticator` and `AuthenticatedGroupAdder`
(middleware `secure_serving/authn.rs`). Compared: construction error, ok,
error text, user, uid, groups, extra and the headers left on the request.

Corpus (126 cases): header precedence and multi-value rules, group/extra
ordering across prefixes, percent-escaped and malformed extra keys, trimming
and empty-header config errors, header clearing, anonymous path conditions,
union ordering and aggregate error text (dedup, fail-on-error), the
authenticated-group adder, and 60 seeded random combinations.

Regenerate: `conformance/oracle/regen.sh authnreq`. `ORACLE_DUMP=/tmp/d.json`
(blank `known-divergences.json` first) lists mismatches.

Fixed with this oracle: an extra-header key whose `%XX` escapes decode to
invalid UTF-8 fell back to the raw escaped key; `url.PathUnescape` keeps the
decoded bytes, so the key is now the lossy decoding (the only form a Rust
`String` can hold).

Not covered (issue #4822 residual): x509 verifier/CN conversion and
`--requestheader-allowed-names`, bootstrap-token, OIDC, webhook, SAR and RBAC
escalation/bind checks.

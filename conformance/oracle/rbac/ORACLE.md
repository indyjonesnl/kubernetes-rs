# Oracle: RBAC authorizer

Upstream (`oracle.go`): the real `plugin/pkg/auth/authorizer/rbac`
`RBACAuthorizer.Authorize` (`DefaultRuleResolver.VisitRulesFor` + `RuleAllows`
over `pkg/apis/rbac/v1/evaluation_helpers.go`), with in-memory role/binding
getters that return the informer listers' NotFound. Output per case:
`{decision, reason}`.

Rust: `crates/api-server/tests/it/oracle_rbac.rs` seeds a `MemoryStorage` per
case and runs `RBACAuthorizer::authorize_opinion`.

Corpus (942 cases): a rule matrix (28 rule shapes x 23 requests: verbs, groups,
resources, subresources, resourceNames, nonResourceURLs), subject kinds x
binding kinds x callers, dangling references, quoting, and 150 seeded random
rule/request pairs.

Regenerate: `conformance/oracle/regen.sh rbac`. `ORACLE_DUMP=/tmp/d.json`
(blank `known-divergences.json` first) lists mismatches.

Fixed with this oracle (test-first; unit tests in
`crates/common/tests/it/rbac_rule_allows.rs`): `rule_allows` is now a port of
`RuleAllows`. Previously a non-resource URL rule `/health` also allowed
`/healthz` (starts_with over-grant), a missing/empty `apiGroups` or `resources`
matched everything, `*` in `resourceNames` was a wildcard, and a named rule
allowed requests that name nothing. A dangling roleRef reason now reads
`role.rbac.authorization.k8s.io "x" not found`.

Not covered here: see rbacesc (escalation), authn*, and the open items on #4822.
authorizers in the chain, SubjectAccessReview, escalation checks, audit
annotations (follow-up issue).
Related: [[oracle-patch]] [[oracle-validation]].

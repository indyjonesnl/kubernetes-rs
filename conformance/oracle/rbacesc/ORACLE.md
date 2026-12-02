# Oracle: RBAC escalation checks

Upstream (`oracle.go`), over in-memory role/binding getters that return the
informer listers' NotFound, with the real `rbac.New` authorizer standing in for
the apiserver's:

- `ConfirmNoEscalation` over `NewDefaultRuleResolver`
  (`pkg/registry/rbac/validation/rule.go`): the full error text, including the
  compacted missing rules, `%q` groups and the `resolution errors: [...]` tail.
- `BindingAuthorized`, `RoleEscalationAuthorized`, `EscalationAllowed`
  (`pkg/registry/rbac/escalation_check.go`).
- `validation.Covers` (component-helpers `policy_comparator.go`): the answer and
  the exact missing rules, in order.
- `CompactRules` (`policy_compact.go`).

Rust: `crates/api-server/tests/it/oracle_rbacesc.rs` runs
`registry::rbac::{rule, escalation_check, policy_comparator, policy_compact}`.

Corpus (2069 cases): held x wanted rule matrix (11 x 23) against ClusterRole,
Role and namespaced-ClusterRole bindings; dangling/bad role references; `bind`
rules x roleRefs x binding namespaces; `escalate` rules x request shapes;
`system:masters` variants; 250 seeded random covers/compact/confirm cases.

Fixed with this oracle: a dangling or unsupported roleRef printed Rust's
`Display` prefix inside `resolution errors` ("Resource not found: ...",
"Internal error: ..."); several resolution errors now print as upstream's
aggregate (`[[a, b]]`).

Harness notes: `CompactRules` order comes from a Go map, so rules are compared
as a sorted multiset. `RoleEscalationAuthorized`'s `roleResources` /
`IsResourceRequest` / `RequestInfoFrom` gate lives at the Rust call sites, so the
test applies it before calling the Rust function.

Regenerate: `conformance/oracle/regen.sh rbacesc`.

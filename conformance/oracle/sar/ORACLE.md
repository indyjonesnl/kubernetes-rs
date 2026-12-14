# Oracle: SubjectAccessReview REST

Upstream (`oracle.go`): the real `pkg/registry/authorization/subjectaccessreview`,
`localsubjectaccessreview` and `selfsubjectaccessreview` `REST.Create`, with
the real RBAC authorizer over in-memory role/binding getters. The review is
decoded from v1 JSON into the internal type (`legacyscheme` conversion), run
through what `create.go:165-178` does to a decoded object
(`WipeObjectMetaSystemFields`, `EnsureObjectNamespaceMatchesRequestNamespace`),
then `Create`. Output: `allowed`, `denied`, `reason`, `evaluationError`, or the
`apierrors` Status (code, reason, message, causes).

Rust: `crates/api-server/tests/it/oracle_sar.rs` runs the same two steps and
`handlers::authorization_review::{subject,local_subject,self_subject}_access_review_status`
(ported from the three `rest.go` files and `pkg/registry/authorization/util/helpers.go`:
`AuthorizationAttributesFrom`, `ResourceAttributesFrom` with selector parsing,
`BuildEvaluationError`) over `RBACAuthorizer`. The handlers call the same functions.

Corpus (256 cases): resource and non-resource attributes, version/subresource/
name/namespace/group, users vs groups vs service accounts, spec user/uid/extra,
both/neither attributes, metadata rules (wiped, cleared, rejected), label and
field selectors (raw, requirements, invalid operators, partial parse errors),
LocalSubjectAccessReview namespace rules (request vs metadata vs attributes),
SelfSubjectAccessReview ignoring the spec user, a binding to a missing role,
and 150 seeded combinations.

Regenerate: `conformance/oracle/regen.sh sar`.

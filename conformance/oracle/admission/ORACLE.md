# admission oracle

| | |
|---|---|
| Upstream | `apiserver/pkg/admission/plugin/webhook/predicates/rules` (`Matcher.Matches`), `.../predicates/object` (`Matcher.MatchObjectSelector`); `plugin/pkg/admission/{defaulttolerationseconds,nodetaint,alwayspullimages,antiaffinity,network/denyserviceexternalips}` (`Admit`/`Validate`); `plugin/pkg/admission/limitranger` (`PodMutateLimitFunc`, `PodValidateLimitFunc`, `PersistentVolumeClaimValidateLimitFunc`) |
| Upstream tests | `rules/rules_test.go`, `object/matcher_test.go`, each plugin's `admission_test.go` (cases mirrored by name where they fit) |
| Pin | `UPSTREAM` (release-1.35 + exact commit) |
| Regenerate | `bash conformance/oracle/regen.sh admission` |
| Rust under test | `crates/admission-webhook/src/{rules_matcher,webhook_match}.rs`, `crates/api-server/src/admission{.rs,/builtin_plugins.rs}`, `crates/common/src/tolerations.rs`, `crates/common/src/types.rs` (`LabelSelector` requirements) |
| Rust test | `crates/api-server/tests/it/oracle_admission.rs` |
| Programme | #4789 (oracle #3: admission and API validation), infra #4765 |

The Go side calls the real plugin objects with real `admission.Attributes`;
v1 JSON is converted to the internal types with the legacy scheme (no
defaulting), as the API server does after decoding. Case ids are
`<plugin>/<name>`.

## Cases (1199)
- `rules` (849): the `rules_test.go` scenarios (group, version, operation,
  resource/subresource wildcards, scope incl. `namespaces` being
  cluster-scoped) plus 700 seeded random rule x attribute pairs.
- `objectselector` (221): selector forms (matchLabels, In/NotIn/Exists/
  DoesNotExist, empty, invalid operator/key/value, empty `In`) x objects
  (labels, none, null) x old objects; compares match result and the
  InternalError text.
- `defaulttolerationseconds` (18), `nodetaint` (10), `alwayspullimages` (21,
  Admit + Validate incl. ephemeral containers, image volumes and the
  update-with-no-new-image skip), `antiaffinity` (12), `denyserviceexternalips`
  (13), `limitranger.pod` (42), `limitranger.pvc` (13).

## Found
Fixed (small, upstream-derived):
- `LabelSelectorAsSelector` error text (`types.rs`): a bad `matchLabels` value
  is reported at `values[0][key]` (`labels/selector.go:221-224`, `:936-941`),
  and an empty `In`/`NotIn` value list prints `null` (the nil slice from
  `append([]string(nil), ...)`, `helpers.go:76`), not `[]`.
- `new_forbidden` (`builtin_plugins.rs`): `apierrors.NewForbidden` with an empty
  name is `pods is forbidden: ...`, not `pods "" is forbidden: ...`
  (`errors.go:209-217`); reached by `LimitPodHardAntiAffinityTopology` on a pod
  that only has `generateName`.

Pinned (`known-divergences.json`, 8 cases, issue #4998): the Pod path of
LimitRanger (`apply_limit_range_with`) is not a port; init containers are not
defaulted or validated, `maxLimitRequestRatio` accepts a missing/zero
request or limit, `type: Pod` has no ratio check and ignores init containers.

## Not covered
- Webhook `matchPolicy` Equivalent, `namespaceSelector`, match conditions and
  `ShouldCallHook` (need informers/listers; Rust code is being changed by
  #4938/#4844/#4921); `IsExemptAdmissionConfigurationResource` (#4844).
- Validating/mutating admission policy matching (`plugin/policy`) and paramRef (#4945).
- A nil `objectSelector`: upstream turns it into `Nothing()`, but webhook
  configuration defaulting makes it `{}` before the matcher runs, and the Rust
  matcher treats `None` as that defaulted value, so it is not generated.
- ResourceQuota, ServiceAccount, Priority, DefaultStorageClass, PodNodeSelector,
  PodTolerationRestriction, namespace lifecycle, PodSecurity labels, RuntimeClass.
- The plugins' request guards (`shouldIgnore` on resource/subresource, Handles
  operations): the Rust plugin helpers take an already-decoded pod/node/service.
  `alwayspullimages` mirrors the chain's `is_update_with_no_new_images` skip.
- `limitranger.pod` compares acceptance and container resources only: Go also
  sets the `kubernetes.io/limit-ranger` annotation and returns every violation
  message, which the Rust bool-returning function cannot express (#4998).
- Quantities beyond int64 (Go saturates in `requestLimitEnforcedValues`).

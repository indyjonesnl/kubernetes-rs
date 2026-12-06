# reststorage oracle

| | |
|---|---|
| Upstream | `k8s.io/apiserver/pkg/registry/generic/registry` `Store` (`Create`, `Update`, `Delete`, `DeleteCollection`, `Get`) and `registry/rest` (`BeforeCreate`, `BeforeUpdate`, `BeforeDelete`, `CheckGeneratedNameError`, `DefaultUpdatedObjectInfo`) |
| Upstream tests | `registry/generic/registry/store_test.go`, `registry/rest/{create,update,delete}_test.go` |
| Pin | `UPSTREAM` (release-1.35 + exact commit) |
| Regenerate | `bash conformance/oracle/regen.sh reststorage` |
| Rust under test | `crates/api-server/src/registry/generic/store.rs`, `registry/rest.rs` |
| Rust test | `crates/api-server/tests/it/oracle_reststorage.rs` |

## Harness backend (decision)
The oracle runs the **real `genericregistry.Store`**, completed with
`CompleteWithOptions` exactly as `pkg/registry/core/configmap/storage` does,
over a **real embedded etcd3** started by `registrytest.NewEtcdStorage` (the
helper upstream's own storage tests use). A hand-written fake `storage.Interface`
was rejected: the behaviour under test (rv/UID preconditions, conflict text,
`GuaranteedUpdate` retries, delete-with-preconditions, `ErrResourceVersionSetOnCreate`)
lives partly in the etcd3 layer, and a fake would have been the oracle's own
guess at it. The type is the real core `ConfigMap` (a simple namespaced
resource with no per-resource strategy side effects), so kind, group and
error text are production ones. The strategy is a test strategy modelled on
`store_test.go`'s `testRESTStrategy`, with switches for the variants a resource
can opt into: cluster/namespace scope, `AllowCreateOnUpdate`,
`AllowUnconditionalUpdate`, graceful deletion (always / mutating / default
grace), GC delete policy (`DefaultGarbageCollectionPolicy`) and a generation
bump. No cacher is installed, so reads are always served by etcd.

The Rust side runs `Store<ConfigMap, MemoryStorage>` with an equivalent test
strategy implementing `RestCreateStrategy` / `RestUpdateStrategy` /
`RestDeleteStrategy` / `RestGracefulDeleteStrategy`.

## Inputs (`cases.json`, seeded by `gen_cases.py`)
400 scenarios (1695 steps): hand-written cases for create, get, update,
finalizers, delete, graceful deletion, propagation policy and deleteCollection,
plus 120 seeded random op sequences. Strategy flavours are combined from the
switches above (`s00`..`s33`). Steps reference earlier results (uid /
resourceVersion), so preconditions are exercised against real values.

## Compared per step
The result of each op: the object (metadata: name, namespace, uid, rv,
generation, creationTimestamp presence, deletionTimestamp,
deletionGracePeriodSeconds, finalizers, ownerReferences, labels; `data`), the
`created` flag of `Update`, and, on error, the full `metav1.Status` (code,
reason, message, details). uid and resourceVersion are normalised by first
appearance, generateName suffixes and etcd key prefixes are masked; both
languages use the same normaliser.

Behaviour covered: generation bump rules, rv / UID preconditions and conflict
messages, finalizers + deletionTimestamp + graceful deletion
(deletionGracePeriodSeconds, immediate deletion, negative grace), propagation
policy finalizer injection (`orphan`, `foreground`, `background`), generateName
(including truncation at 58 characters and `AlreadyExists`),
`AllowCreateOnUpdate`, dry-run (nothing persisted), metadata defaults,
namespace scoping errors, client-supplied resourceVersion on create, and
`DeleteCollection`.

## Found by this oracle (fixed)
- Create with `metadata.resourceVersion` set: etcd3 `Store.Create`
  (`etcd3/store.go:287-289`) answers `storage.ErrResourceVersionSetOnCreate`,
  a plain 500. Rust stored the object. Ported in `create_prepared` (`store.rs`).
- `BeforeDelete` precondition conflicts name the resource by **Kind**
  (`rest/delete.go`, `NewConflict(schema.GroupResource{Group: gvk.Group,
  Resource: gvk.Kind}, ...)`): `Operation cannot be fulfilled on ConfigMap "a"`.
  Rust printed the plural resource. Ported in `before_delete` (`rest.rs`).

## Known divergences (pinned, `known-divergences.json`)
All 58 pinned steps are in error rendering or a storage-revision detail; the
`rust` field is the exact Rust output and the test fails if it changes.
- 42 steps: `Conflict` `Status.details` is scraped from the message in
  `common::error` (name = the message tail, no `kind`); upstream `NewConflict`
  sets `{kind, name}`. Owned by the errors oracle (#4800 / #4798); follow-up #5089.
- 12 steps: `InternalError` carries no `details.causes`; upstream
  `NewInternalError` has `[{message}]`. Same owner; follow-up #5090.
- 1 step: generateName `AlreadyExists`. `check_generated_name_error` builds the
  `NewGenerateNameConflict` text, but `common::error::resource_error_status`
  re-renders every `AlreadyExists` as `<resource> "<name>" already exists`,
  dropping the suffix and `details.retryAfterSeconds=1` (#5091).
- 2 steps: an unknown `DeleteOptions.propagationPolicy` is rejected by serde at
  decode (typed enum) where upstream's string reaches `ValidateDeleteOptions`
  and answers `422 Invalid` (#5092).
- 1 step: `Delete` with `returnDeletedObject` returns the last stored
  resourceVersion; upstream returns the object at the delete revision (etcd3
  `conditionalDelete`). Storage-layer behaviour (#5093).

## Not covered by this oracle
- `List`, `Watch`, `WatchList`, continue tokens (#4968), `Get`/`List`
  resourceVersion semantics served by the watch cache (no cacher in the harness),
  field/label selector pushdown.
- Storage key validation (#4952), readiness (#4944), encryption at rest (#4907),
  status and validation error text (#4800 / #4801).
- Real per-resource strategies (pods, services, ...): only ConfigMap with a test
  strategy, so resource-specific `PrepareForCreate/Update`, `Validate`,
  `ShouldDeleteDuringUpdate` and `/status`, `/scale` subresources are not run.
- `BeginCreate` / `BeginUpdate` hooks, TTL (`GetAttrs`/`TTLFunc`), `Decorator`,
  `PredicateFunc`, `ReturnDeletedObject` on graceful deletes for real resources.

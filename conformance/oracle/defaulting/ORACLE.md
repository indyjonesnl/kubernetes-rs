# defaulting oracle

| | |
|---|---|
| Upstream | `legacyscheme.Scheme.New` + `json.Unmarshal` into the versioned type + `Scheme.Default` (the generated `SetObjectDefaults_*` chain in `pkg/apis/*/v1/zz_generated.defaults.go`) |
| Upstream tests | `pkg/apis/core/v1/defaults_test.go`, `apps/v1/defaults_test.go`, `batch/v1/defaults_test.go` |
| Pin | `UPSTREAM` (release-1.35 + exact commit) |
| Regenerate | `bash conformance/oracle/regen.sh defaulting` |
| Rust under test | the per-kind decode-time `convert_to_internal` in `crates/api-server/src/registry/**`, built on `handlers/defaults.rs` |
| Rust test | `crates/api-server/tests/it/oracle_defaulting.rs` |

## Inputs (`cases.json`, seeded by `gen_cases.py`)
~400 versioned objects across Pod, Service, PV/PVC, RC, LimitRange, Namespace,
Node, Endpoints, Secret, ConfigMap, Deployment, ReplicaSet, StatefulSet,
DaemonSet, Job, CronJob, HPA (v2), Ingress, NetworkPolicy, PDB, StorageClass,
CSIDriver, EndpointSlice, PodTemplate, IngressClass, Event, ControllerRevision,
ServiceCIDR, IPAddress. Hand-written probes for one defaulter each (image
pull policy by tag/digest/registry port, probes, volume sources, hostNetwork,
limits-to-requests, strategies) plus 150 seeded random Pod specs, each also
wrapped as a Deployment template so the Pod-only defaults (`SetDefaults_Pod`)
are shown NOT to run on templates.

## Compared per case
The whole defaulted object as canonical JSON. `canon` drops `null`, `false`,
`""` and `[]` on both sides, and numeric `0` inside `status` (Go emits
non-omitempty zero fields). `{}` is kept, so a non-nil pointer to an empty
struct differs from nil; it is dropped only at the paths `oracle.go` reports as
non-pointer structs (`valueStructs`), which Go always writes. `status` is
compared (Node, PVC and ResourceQuota status ResourceLists are rounded by the
generated chain).

## Blind spots (deliberate)
- Explicit-empty versus omitted is distinguished for pointer-to-scalar fields
  only (`pointerScalars`). Elsewhere `[]`/`""`/`false` are dropped: Go cannot
  tell them apart there either (`omitempty`, or a zero it always writes).
- Defaulting only, not conversion between API versions (autoscaling/v1 -> v2
  is a conversion; needs its own oracle).
- Default feature gates, except the `gates/*` cases (`featureGates` in
  `cases.json`), which turn `ImageVolume` and `PodLevelResources` off.

## Found by this oracle (fixed)
- Image pull policy used `contains(':')`: `registry:5000/app` (no tag) got
  `IfNotPresent`; upstream `ParseImageName` gives tag `latest` -> `Always`.
  An empty image got `Always`; upstream's parse error leaves tag empty ->
  `IfNotPresent`. Now uses `common::image_name::parse_image_name` (moved from
  the kubelet).
- Empty `terminationMessagePath`/`Policy`/`imagePullPolicy` strings were not
  defaulted (only absent ones).
- `hostNetwork: true` did not default `hostPort` to `containerPort`
  (`SetDefaults_Pod`, Pod only).
- Downward API / projected `fieldRef.apiVersion` (-> `v1`),
  `serviceAccountToken.expirationSeconds` (-> 3600), image volume `pullPolicy`,
  and `volumeMode` on ephemeral and StatefulSet claim templates were not
  defaulted.
- CronJob over-defaulted its `jobTemplate` with Job defaults (backoffLimit,
  completions, ...); upstream applies only pod-template defaults there.
  Empty `concurrencyPolicy` was not defaulted. `podFailurePolicy` pattern
  `status` now defaults to `True`.


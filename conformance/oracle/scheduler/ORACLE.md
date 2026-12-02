# scheduler oracle

| | |
|---|---|
| Upstream | `pkg/scheduler/framework/plugins/{nodeaffinity,nodeports,noderesources,tainttoleration,nodeunschedulable,nodename,interpodaffinity,podtopologyspread,imagelocality}`, `component-helpers/scheduling/corev1/nodeaffinity`, `pkg/scheduler/util.GetHostPorts`, `core/v1.Toleration.ToleratesTaint` |
| Upstream tests | each plugin's `*_test.go` |
| Pin | `UPSTREAM` (release-1.35 + exact commit) |
| Regenerate | `bash conformance/oracle/regen.sh scheduler` |
| Rust under test | `crates/scheduler/src/in_tree.rs`, `score.rs`, `advanced.rs`, `crates/common/src/affinity.rs` |
| Rust test | `crates/scheduler/tests/it/oracle_scheduler.rs` |

## Inputs
739 cases. 321 over 8 nodes (zones, taints, unschedulable, a tiny node, extended
resources) and 5 running pods: hand-written cases per plugin plus seeded random
pods (seed 20260702). Plugins are built with the default 1.35 feature gates and
a nil `Handle`, and driven like `RunPreFilterPlugins` / `RunFilterPlugins` /
`RunPreScorePlugins` / `RunScorePlugins` + `NormalizeScore`.

## Compared per case
PreFilter status and result (node set), per node Filter status (code and
reasons), PreScore status, raw score and normalized score.

## Found by this oracle (fixed, each with a Rust regression test)
- `ToleratesTaint`: an empty effect and an empty key match any; `Equal`
  treats an absent value as empty; unknown operators tolerate nothing.
- NodeAffinity: an empty `nodeSelectorTerm` matches no node (also for
  preferred terms); a term whose requirements do not parse never matches
  (`Exists` with values, `Gt` with two values, `matchFields` without exactly
  one value); `matchFields` evaluate only `metadata.name`.
- NodePorts: only restartable init containers claim host ports
  (`util.GetHostPorts`); PreFilter returns Skip otherwise.
- NodeResourcesFit *score* ignores pod-level `spec.resources` (upstream
  never sets `enablePodLevelResources` on Fit's embedded scorer,
  `fit.go:63-92`/`:224`), BalancedAllocation honours it. Faithful to upstream
  even though it looks like an upstream bug.

- `labels.NewRequirement` error value: an absent `values` is a Go nil slice and
  prints `null`, an explicit `values: []` prints `[]` (InterPodAffinity
  PreFilter/PreScore parse errors; fixed in `common::types`).

- NodeAffinity PreScore (#4814): a preferred term that does not parse
  (`NewPreferredSchedulingTerms`: unsupported operator, `Exists` with values,
  `Gt` with two or non-numeric values, `In` without values, invalid key or
  value, `matchFields` without exactly one value or with another operator) is
  an Error status from PreScore with upstream's aggregated field-error text
  (`[0].matchExpressions[0].operator: Unsupported value: ...`), not a silent
  non-match. Weight-0 and empty terms are skipped before parsing. Fixed in
  `common::affinity::preferred_scheduling_terms_error`; 19 cases.

## Handle-based plugins
ImageLocality, InterPodAffinity and PodTopologySpread need a framework handle.
The oracle builds one like `plugintesting.SetupPluginWithInformers` (a
`cache.NewSnapshot` shared lister plus a fake informer factory holding the
case's namespaces). 351 more cases (seed 20261202): required and preferred
(anti-)affinity, namespaces / namespaceSelector, matchLabelKeys /
mismatchLabelKeys, existing pods' terms (symmetry, hard weight, ignore
preferred), invalid selectors; topology spread with hard and soft constraints,
minDomains, node inclusion policies, label keys, default constraints (List and
System); image locality with shared, tiny and huge images. 0 pinned divergences.

Default selectors for PodTopologySpread scoring (`helper.DefaultSelector`,
System and List defaulting; 48 cases, seed-free): Services (match, nil / empty
selector, other namespace, merge) and the pod's controller (RC label map,
ReplicaSet / StatefulSet selectors with expressions, empty and invalid
selectors, missing owner, non-controller reference, unsupported kinds and
versions) fed to the informer factory; no divergence found.

## Not covered (issues filed)
VolumeBinding/Restrictions/Zone/NodeVolumeLimits, DynamicResources,
preemption and nominated-node behaviour, the scheduling queue (sort, backoff,
hints).

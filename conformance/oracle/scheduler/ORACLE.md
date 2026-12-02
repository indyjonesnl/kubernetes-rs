# scheduler oracle

| | |
|---|---|
| Upstream | `pkg/scheduler/framework/plugins/{nodeaffinity,nodeports,noderesources,tainttoleration,nodeunschedulable,nodename}`, `component-helpers/scheduling/corev1/nodeaffinity`, `pkg/scheduler/util.GetHostPorts`, `core/v1.Toleration.ToleratesTaint` |
| Upstream tests | each plugin's `*_test.go` |
| Pin | `UPSTREAM` (release-1.35 + exact commit) |
| Regenerate | `bash conformance/oracle/regen.sh scheduler` |
| Rust under test | `crates/scheduler/src/in_tree.rs`, `score.rs`, `advanced.rs`, `crates/common/src/affinity.rs` |
| Rust test | `crates/scheduler/tests/it/oracle_scheduler.rs` |

## Inputs
321 cases over 8 nodes (zones, taints, unschedulable, a tiny node, extended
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

## Not covered (issues filed)
InterPodAffinity, PodTopologySpread, VolumeBinding/Restrictions/Zone,
DynamicResources, ImageLocality, preemption and nominated-node behaviour, the
scheduling queue and `Handle`-dependent plugins, NodeAffinity PreScore parse
errors (an Error status upstream).

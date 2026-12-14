# preempt oracle

| | |
|---|---|
| Upstream | `plugins/defaultpreemption` (`SelectVictimsOnNode`, `PodEligibleToPreemptOthers`, `filterPodsWithPDBViolation`), `framework/preemption` (`DryRunPreemption`, `SelectCandidate` -> `pickOneNodeForPreemption`) |
| Upstream tests | `default_preemption_test.go` (`TestSelectBestCandidate`, `TestDryRunPreemption`, `TestPodEligibleToPreemptOthers`), `preemption_test.go` |
| Pin | `UPSTREAM` |
| Regenerate | `bash conformance/oracle/regen.sh preempt` |
| Rust under test | `crates/scheduler/src/default_preemption.rs`, `advanced.rs` |
| Rust test | `crates/scheduler/tests/it/oracle_preempt.rs` |

## Inputs
54 cases (nodes, pods, PodDisruptionBudgets). The real framework runs
NodeResourcesFit and NodePorts as Filters; `DryRunPreemption` over every node
and `SelectCandidate` give the per-node victims (in order) and violation count
or failing status, and the chosen node. Each `pickOneNodeForPreemption`
criterion (PDB violations, highest victim priority, sum of priorities, victim
count, latest start time) has a case where it alone decides; no case ties
through all of them (upstream then picks by Go map order). Every pod has a
`startTime` (a missing one counts as "now" upstream: time-dependent).

## Result
No divergence: the Rust ports of victim selection, PDB grouping and candidate
choice agree on all cases. Mutation check: dropping the PDB criterion from
`pick_one_node_for_preemption` fails 3 cases.

## Not covered (issue #4826)
Terminal pods (the real scheduler's informer never delivers them; the
snapshot-fed harness would), extenders, async preemption, `candidatesNum`
truncation, VolumeBinding/DRA/PodTopologySpread/InterPodAffinity state in
AddPod/RemovePod during dry run, nominated-pod two-pass filtering
(`RunFilterPluginsWithNominatedPods`).

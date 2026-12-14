# podstatus oracle

| | |
|---|---|
| Upstream | `generateAPIPodStatus` (`pkg/kubelet/kubelet_pods.go:1889`). Unexported and bound to `*Kubelet`, so `oracle.go` copies the runtime-free body: three-way phase merge, reason/message preservation, `ShouldEvict`, terminal-phase guard, non-kubelet condition preservation, `determinePodResizeStatus` conditions (InPlacePodVerticalScaling, GA), `DisruptionTarget`, `PodScheduled`. The status manager is "not found" (`oldPodStatus = pod.Status`, as in the Rust kubelet, which has no cache). `kubetypes.PodConditionByKubelet`, `podutil.CalculatePodConditionObservedGeneration`, `GetPodConditionFromList`, `utilpod.ReplaceOrAppendPodCondition` are the real functions |
| Pin | `UPSTREAM` |
| Regenerate | `bash conformance/oracle/regen.sh podstatus` |
| Rust under test | `crates/kubelet/src/pod_status.rs` (`generate_api_pod_status_with_resize`) |
| Rust test | `crates/kubelet/tests/it/oracle_podstatus.rs` |

## Compared per case
Final phase, reason, message and the whole condition list (order, observedGeneration).

## Fixed from this oracle
`PodReadyToStartContainers` is kubelet-owned (GA); resize conditions were dropped
instead of regenerated; kubelet-owned conditions carried no observedGeneration;
`PodScheduled` was the caller's job and had no observedGeneration.

## Not covered / not wired (see issue)
`convertToAPIContainerStatuses`, `status.Generate*Condition` internals (supplied
as inputs), host/pod IPs, `computePodResizeAction`. The sync loop still derives
phase ad hoc and does not call `get_phase`, and does not pass the allocation
manager's resize conditions to `generate_api_pod_status_with_resize` (PR #4775).

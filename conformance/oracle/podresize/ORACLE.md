# podresize oracle

| | |
|---|---|
| Upstream | `computePodResizeAction` (`pkg/kubelet/kuberuntime/kuberuntime_manager.go:681`, release-1.35). Unexported method on `kubeGenericRuntimeManager`, so copied verbatim in `oracle.go` with the actuated-state lookup replaced by a per-case record and logging dropped. `allocation.IsInPlacePodVerticalScalingAllowed` is the real exported function |
| Upstream tests | `kuberuntime_manager_test.go` (`TestComputePodActionsForPodResize`, `TestComputePodActionsForPodResizeRestartableInitContainer`) |
| Pin | `UPSTREAM` |
| Regenerate | `bash conformance/oracle/regen.sh podresize` |
| Rust under test | `crates/kubelet/src/resize_action.rs` |
| Rust test | `crates/kubelet/tests/it/oracle_podresize.rs` |

## Inputs
Single-field changes against a baseline (cpu/memory requests and limits) x six resize-policy
shapes x regular / restartable-init container; running vs not, actuated record found vs missing,
static-pod annotation; 900 seeded random cases. Pods with a lower-index container carry
`prior` steps that run first, so the decrease-before-increase ordering of `ContainersToUpdate`
is observable (a mutation of that ordering fails 334 cases).

## Compared per case
`keepContainer`, `UpdatePodResources`, `InitContainersToStart`, `ContainersToStart`,
`ContainersToKill` (id, name, message), `ContainersToUpdate` per resource (order, desired and
current resources).

## Not covered
`InPlacePodLevelResourcesVerticalScaling` (Alpha, off in 1.35), so pod-level resources are not
part of `containerResourcesFromRequirements`. `determinePodResizeStatus` only reads the status
manager and is covered through `podstatus`. The rest of `computePodActions` and `doPodResizeAction`.

# podphase oracle

| | |
|---|---|
| Upstream | `getPhase` (`pkg/kubelet/kubelet_pods.go:1654`), unexported so `oracle.go` copies it verbatim; the two feature-gate reads are replaced by the release-1.35 defaults (`ContainerRestartRules` on, `RestartAllContainersOnContainerExits` off). `podutil.ContainerShouldRestart`, `IsRestartableInitContainer`, `GetContainerStatus`, `kubetypes.IsStaticPod` are the real functions |
| Upstream tests | `kubelet_pods_test.go` (`TestPodPhaseWithRestartAlways/OnFailure/Never`, `TestPodPhaseWithRestartAlwaysInitContainers`, sidecar variants) |
| Pin | `UPSTREAM` |
| Regenerate | `bash conformance/oracle/regen.sh podphase` |
| Rust under test | `crates/kubelet/src/pod_phase.rs` (`get_phase`) |
| Rust test | `crates/kubelet/tests/it/oracle_podphase.rs` |

## Inputs
2064 cases: the full product of one container x 11 container states x 4 pod
restart policies x podIsTerminal x podHasInitialized x static pod; container
policy and restart rules x exit codes; init + regular and sidecar + regular
pods over every state; 400 seeded random larger pods.

## Compared per case
The returned phase.

## Not covered / not wired (see issue)
`generateAPIPodStatus` as a whole, `convertToAPIContainerStatuses`, conditions,
host/pod IPs, `computePodResizeAction`, `determinePodResizeStatus`.
`get_phase` is ported and proven but the kubelet sync loop does not call it yet:
phase is still derived ad hoc in `kubelet.rs`.

# podconditions oracle

| | |
|---|---|
| Upstream | `GenerateContainersReadyCondition`, `GeneratePodReadyCondition`, `GeneratePodInitializedCondition` (`pkg/kubelet/status/generate.go`, release-1.35). Real exported functions, nothing copied |
| Upstream tests | `status/generate_test.go` (`TestGeneratePodReadyCondition`, `TestGeneratePodInitializedCondition`, `TestGenerateContainersReadyCondition`) |
| Pin | `UPSTREAM` |
| Regenerate | `bash conformance/oracle/regen.sh podconditions` |
| Rust under test | `crates/kubelet/src/pod_conditions.rs` |
| Rust test | `crates/kubelet/tests/it/oracle_podconditions.rs` |

## Inputs
Every phase x container state x 0-2 readiness gates x 6 gate-condition lists x
generation 0/3 x nil/list statuses for one container; init and restartable-init
pods over every state pair; 400 seeded random pods.

## Compared per case
The three returned conditions (type, status, reason, message, observedGeneration).

## Not covered
`GeneratePodReadyToStartContainersCondition` and
`GenerateAllContainersRestartingCondition` (need a runtime `PodStatus`; the latter is behind the
alpha `RestartAllContainersOnContainerExits` gate). The
`RestartAllContainersOnContainerExits` branch of the initialized condition is off, as the gate
defaults. `PodObservedGenerationTracking` is GA and locked on.

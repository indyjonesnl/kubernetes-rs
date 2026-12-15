# containerstatus oracle

| | |
|---|---|
| Upstream | `Kubelet.convertToAPIContainerStatuses` (`pkg/kubelet/kubelet_pods.go:2259`, release-1.35) and `resolveRecursiveReadOnly` (`:2834`), copied verbatim in `oracle.go` (unexported / method on `*Kubelet`). Feature-gate reads become the release-1.35 defaults (`RestartAllContainersOnContainerExits` off, `ChangeContainerStatusOnKubeletRestart` off, `InPlacePodVerticalScaling` / `SupplementalGroupsPolicy` / `RecursiveReadOnlyMounts` on, `ContainerStopSignals` off); `kl.reasonCache` and `runtimeClassSupportsRecursiveReadOnlyMounts` come from the case. `kubecontainer.ShouldContainerBeRestarted`, `kubetypes.Sort*`, `cm.MinShares`, `cm.MinMilliCPULimit` are the real ones |
| Upstream tests | `kubelet_pods_test.go` (`TestConvertToAPIContainerStatuses`, `TestConvertToAPIContainerStatusesDataRace`, `TestMakeContainerStatuses`-style cases), `kuberuntime` status tests |
| Pin | `UPSTREAM` |
| Regenerate | `bash conformance/oracle/regen.sh containerstatus` |
| Rust under test | `crates/kubelet/src/container_statuses.rs` (`convert_to_api_container_statuses`) |
| Rust test | `crates/kubelet/tests/it/oracle_containerstatus.rs` |

## Inputs
3000 seeded random pods: 0-3 regular, 0-2 init (some restartable), 0-2 ephemeral containers; pod and
container restart policies; deletionTimestamp; volume mounts with readOnly / recursiveReadOnly
modes and propagation; resources. Runtime history of 0-3 statuses per container in any state (at
most 12 per case, so Go's unstable `sort.Sort` is deterministic), shuffled, with resources, user
and an extra sandbox entry; previous API statuses (waiting / running / terminated, last state,
started, restart count, resources, volume mounts); start-failure reason cache.

## Compared per case
`containerStatuses`, `initContainerStatuses`, `ephemeralContainerStatuses` (the three calls of
`convertStatusToAPIStatus`), after normalising representation only: Go's explicit `null` zero
times, `{}` `lastState`/`resources`, empty image fields.

## Not covered / not wired (see issue)
`RestartAllContainersOnContainerExits` (`podRestarting`), `ContainerStopSignals`,
`ChangeContainerStatusOnKubeletRestart=true`, `convertToAPIPodLevelResourcesStatus`. The kubelet's
status path (`cri_runtime/runtime.rs::statuses_for`) builds statuses from the CRI directly and
does not call this function yet.

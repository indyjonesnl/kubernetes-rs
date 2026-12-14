# nodealloc oracle

| | |
|---|---|
| Upstream | `pkg/kubelet/nodestatus` `MachineInfo` setter (capacity, `Set Allocatable`, huge pages, extended-resource pruning, `podsPerCore`), `cadvisor.CapacityFromMachineInfo`, `evictionapi.GetThresholdQuantity`. `GetNodeAllocatableReservation` and `hardEvictionReservation` are unexported / need a live cgroup container manager, so `oracle.go` copies them verbatim (cited by line) |
| Upstream tests | `nodestatus/setters_test.go` (`TestMachineInfo`), `cm/node_container_manager_linux_test.go` (`TestNodeAllocatableReservationForScheduling`) |
| Pin | `UPSTREAM` |
| Regenerate | `bash conformance/oracle/regen.sh nodealloc` |
| Rust under test | `crates/kubelet/src/reservation.rs`, `machine_info.rs`, `kubelet.rs` (`sync_allocatable_with_capacity`) |
| Rust test | `crates/kubelet/tests/it/oracle_nodealloc.rs` |

## Inputs
146 cases: 26 hand-written (plain, machine-info error, every eviction signal,
quantity/percent thresholds, repeated signal, zero override, kube/system
reserved, reserved > capacity, huge pages larger than memory, extended
resources kept/pruned/reserved, `podsPerCore`) plus 120 seeded random.

## Compared per case
Reservation map, `status.capacity`, `status.allocatable` (canonical quantity strings).

## Not covered (see issue)
Device-plugin capacity/allocatable, `validateNodeAllocatable`,
`getNodeAllocatableAbsolute` (cgroup limits), PID reservation, in-place resize
decisions, `generateAPIPodStatus`.

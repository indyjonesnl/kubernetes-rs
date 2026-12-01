# allocation oracle

| | |
|---|---|
| Upstream | `pkg/kubelet/allocation` (`NewInMemoryManager`, `SetAllocatedResources`, `UpdatePodFromAllocation`, `RetryPendingResizes`, `canResizePod`, `handlePodResourcesResize`, `sortPendingResizes`), `pkg/kubelet/status` resize conditions, `pkg/kubelet/events` `PodResize*Msg` |
| Upstream tests | `allocation/allocation_manager_test.go`, `status/status_manager_test.go`, `events/resize_test.go` |
| Pin | `UPSTREAM` (release-1.35 + exact commit) |
| Regenerate | `bash conformance/oracle/regen.sh allocation` |
| Rust under test | `crates/kubelet/src/allocation/`, `crates/kubelet/src/events.rs` |
| Rust test | `crates/kubelet/tests/it/oracle_allocation.rs` |

## Inputs (`cases.json`, seeded by `gen_cases.py`)
464 cases: 90 `update` (allocation round trip), 70 `order` (queue ordering,
distinct total-order keys), 120 `resize` (admit/defer/infeasible/in-progress
across CPU/memory manager policies, swap, exclusive CPU/memory gates, pod-level
resources), 45 `conditions` + 12 `backfill` (status manager), 20 `events`
(message strings), 107 `lifecycle` (multi-step, below).

## Lifecycle cases (`kind: lifecycle`)
One manager driven through steps (`set_ready`, `push`, `retry`, `set_pod`,
`set_allocated`, `drop_pod`, `remove_pod`, `remove_orphaned`, `add_pod`), with a
snapshot after every step: trigger-sync calls, events, `HasPendingResizes`, and
per pod allocation, conditions, deferred/infeasible. Covers
`RetryPendingResizes` source-ready gating, deferred retention,
infeasible and vanished pods leaving the queue, sync triggers on
allocation or status change, `AddPod` admission and checkpointing
(:527), `RemovePod`/`RemoveOrphanedPods`. 7 hand-written scenarios plus 100
seeded random sequences; priorities are distinct so no case depends on
equal-key ordering.

## Compared per case
Allocated resources and `UpdatePodFromAllocation` result, order of
`triggerPodSync` calls (the queue order is not exported), emitted events
(type/reason/message), per-pod resize conditions, deferred/infeasible state,
pod-level allocation, `HasPendingResizes`.

## Found by this oracle (fixed)
- `events.PodResize*Msg` JSON: Go `json.Marshal` HTML-escapes `<`, `>`, `&`,
  U+2028/9; Rust did not. Fixed in `events.rs` (`go_json_html_escape`) with
  regression test `resize_message_html_escapes_like_go_json_marshal`.

## Known divergences (`known-divergences.json`, 0 cases)
None. The earlier push-order ties were dropped: upstream `sortPendingResizes`
uses `slices.SortFunc` (not stable), so the order of pods that compare equal is
unspecified, and its comparator returns -1 for a non-increasing first pod
without checking the second (not a strict weak order). Rust breaks ties by UID
(PR #4735); that is a deliberate, valid refinement and is not pinned here. The
`order` cases use distinct total-order keys only.

## Not covered
- `InPlacePodVerticalScaling=false`: the gate is GA and locked on in 1.35.
- `AddPod` admission through the predicate handler, metrics.
- Equal-key comparator ties (unspecified upstream, see above).
- Actuation (`computePodResizeAction`, `doPodResizeAction`): not ported yet.

## Follow-up oracle work (does not imply full parity)
- Actuation: `computePodResizeAction` / `doPodResizeAction` live in
  `pkg/kubelet/kuberuntime` and are unexported methods of
  `kubeGenericRuntimeManager`, so a standalone oracle program cannot call them.
  Needs an in-tree `_test.go` harness or an overlay; not done.
- Retry scheduling (`Run`'s ticker, `initialRetryDelay`/`retryDelay`): timing,
  not observable through the manager API.
- `InPlacePodLevelResourcesVerticalScaling` + exclusive CPU/memory gates in
  lifecycle sequences (covered only by the single-step `resize` cases).

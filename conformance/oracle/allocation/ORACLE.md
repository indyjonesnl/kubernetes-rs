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
357 cases: 90 `update` (allocation round trip), 70 `order` (queue ordering,
distinct total-order keys), 120 `resize` (admit/defer/infeasible/in-progress
across CPU/memory manager policies, swap, exclusive CPU/memory gates, pod-level
resources), 45 `conditions` + 12 `backfill` (status manager), 20 `events`
(message strings).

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

## Follow-up oracle work (does not imply full lifecycle parity)
The cases cover allocation decisions, not the whole manager lifecycle. Still to
cover: `RetryPendingResizes` source-ready gating, retention of deferred
resizes, removal of infeasible ones from the queue, retry scheduling, and
pod-sync triggering on allocation/status change; `AddPod` admission; actuation.

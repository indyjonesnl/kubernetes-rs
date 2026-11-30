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
363 cases: 90 `update` (allocation round trip), 70 `order` (queue ordering,
distinct total-order keys), 120 `resize` (admit/defer/infeasible/in-progress
across CPU/memory manager policies, swap, exclusive CPU/memory gates, pod-level
resources), 45 `conditions` + 12 `backfill` (status manager), 20 `events`
(message strings), 3 hand-written comparator tie probes.

## Compared per case
Allocated resources and `UpdatePodFromAllocation` result, order of
`triggerPodSync` calls (the queue order is not exported), emitted events
(type/reason/message), per-pod resize conditions, deferred/infeasible state,
pod-level allocation, `HasPendingResizes`.

## Found by this oracle (fixed)
- `events.PodResize*Msg` JSON: Go `json.Marshal` HTML-escapes `<`, `>`, `&`,
  U+2028/9; Rust did not. Fixed in `events.rs` (`go_json_html_escape`) with
  regression test `resize_message_html_escapes_like_go_json_marshal`.

## Known divergences (`known-divergences.json`, 2 cases)
- `tie-two-untimed`, `tie-three-untimed`: pods tying on every key with no
  PodResizePending time. Upstream keeps push order; Rust orders by UID. Only
  trigger order differs. Origin: PR #4735.

## Not covered
- `InPlacePodVerticalScaling=false`: the gate is GA and locked on in 1.35.
- `AddPod` admission through the predicate handler, metrics.
- Equal-timestamp comparator ties (real Go cannot produce them).
- Actuation (`computePodResizeAction`, `doPodResizeAction`): not ported yet.

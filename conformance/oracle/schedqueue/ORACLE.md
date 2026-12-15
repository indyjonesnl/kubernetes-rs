# schedqueue oracle

| | |
|---|---|
| Upstream | `backend/queue` (`PriorityQueue.Add/Update/Delete/Pop/PendingPods`, activeQ), `plugins/queuesort` (`PrioritySort.Less`) |
| Upstream tests | `scheduling_queue_test.go`, `priority_sort_test.go` |
| Pin | `UPSTREAM` |
| Regenerate | `bash conformance/oracle/regen.sh schedqueue` |
| Rust under test | `crates/scheduler/src/queue/scheduling_queue.rs` |
| Rust test | `crates/scheduler/tests/it/oracle_schedqueue.rs` |

## Inputs
28 cases: 441 `PrioritySort.Less` pairs over (nil, MinInt32, -1, 0, 1, 100,
MaxInt32 priority) x (3 timestamps), and 19 scripts of add / update / delete /
pop on a fake clock (FIFO within a priority, reordering on update, update of an
unknown pod, delete, same name in two namespaces, 30 pods).

## Result
No divergence. Mutation check: flipping the timestamp comparison fails 16
cases.

## Not covered (issue #4826)
backoffQ / unschedulablePods paths (`AddUnschedulableIfNotPresent`, flush
loops, queueing hints), gated pods, nominator.

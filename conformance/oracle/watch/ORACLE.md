# watch oracle (client-go reflector / informer)

Real Go: `k8s.io/client-go/tools/cache` `Reflector` -> `DeltaFIFO`
(`EmitDeltaTypeReplaced`, `KnownObjects` = an indexer) -> `processDeltas` ->
handler `OnAdd` / `OnUpdate` / `OnDelete`, over a scripted `ListerWatcher`
(`oracle.go`, `KUBE_FEATURE_WatchListClient=false`).

Upstream sources: `reflector.go` (`ListAndWatch`, `list`, `watch`, `handleWatch`,
`relistResourceVersion`, `isWatchErrorRetriable`, `VeryShortWatchError`),
`delta_fifo.go` (`Replace`, `Delete`), `controller.go` (`processDeltas`).

Cases: 124 (hand-written from `reflector_test.go`, 40 seeded `rand-*`, and the
lagging-consumer cases below, from `gen_cases.py`). Each runs list/watch scripts and records handler events,
final store, `LastSyncResourceVersion` and the list/watch calls made.

Rust: `crates/client/tests/it/oracle_watch.rs` drives `Reflector::run` with the
same scripts under virtual time. Events compare per key (cross-key order of the
queue is not behaviour).

## Deterministic consumer

A real informer's consumer goroutine races the reflector: whether `Replace` or
a watch `Deleted` meets a key that is still queued depends on scheduling. The
old oracle let that race run (`rand-8` / `rand-26` were scheduling-dependent
and were a known divergence). Now the consumer is gated, on both sides, and
each case says how (`"consumer"` in `cases.json`):

- `fast` (default): the queue is processed right after every write the
  reflector makes: a consumer that is never behind.
- `lagging`: nothing is processed until the script is over: a consumer that is
  behind for the whole run, so a re-list's `Replace` and the watch events that
  follow meet keys still queued (`dedupDeltas` / `isDeletionDup`,
  delta_fifo.go:380-418). The `lag-*` cases (8 hand-written, 40 seeded
  `lag-rand-*`) cover that.

Go (`oracle.go` `gatedStore`): the DeltaFIFO and the Reflector are unmodified
client-go. Only the source (the scripted ListerWatcher) and the Pop calls are
gated: the DeltaFIFO is closed up front, which makes `Pop` drain what is queued
and then return `ErrFIFOClosed` (delta_fifo.go:499-553) while `Add` / `Update` /
`Delete` / `Replace` keep queueing, so "drain" is a synchronous pop-until-empty.
`processDeltas` updates `KnownObjects` from inside the Pop callback, as the real
consumer does. Rust: `Processing::Inline` / `Processing::Manual` +
`Reflector::process_pending` (the default `Processing::Consumer` runs
`process_loop` next to the reflector and is covered by unit tests).

The Go output is byte-identical across repeated runs (the only map-order
dependence left is the order of newly queued `DeletedFinalStateUnknown` keys,
which `normalise` sorts). `expected.json` was regenerated against the
`UPSTREAM` commit.

Fixed in `crates/client/src/reflector.rs` (each guarded by a unit test in
`reflector_test.rs`): informer events on every list (`Replace`), add/update
chosen by key presence, unknown-key delete dropped, `VeryShortWatchError`,
429 / connection-refused re-watch without relist, `setLastSyncResourceVersion`
on every event.

Not covered (issues filed): watch-list streaming initialisation, bookmark rv
progress in `ApiListWatch`, jittered backoff, api-server watchCache scenarios.

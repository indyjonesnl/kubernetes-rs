# watch oracle (client-go reflector / informer)

Real Go: `k8s.io/client-go/tools/cache` `Reflector` -> `DeltaFIFO`
(`EmitDeltaTypeReplaced`, `KnownObjects` = an indexer) -> `processDeltas` ->
handler `OnAdd` / `OnUpdate` / `OnDelete`, over a scripted `ListerWatcher`
(`oracle.go`, `KUBE_FEATURE_WatchListClient=false`).

Upstream sources: `reflector.go` (`ListAndWatch`, `list`, `watch`, `handleWatch`,
`relistResourceVersion`, `isWatchErrorRetriable`, `VeryShortWatchError`),
`delta_fifo.go` (`Replace`, `Delete`), `controller.go` (`processDeltas`).

Cases: 76 (hand-written from `reflector_test.go`, plus 40 seeded `rand-*`
from `gen_cases.py`). Each runs list/watch scripts and records handler events,
final store, `LastSyncResourceVersion` and the list/watch calls made.

Rust: `crates/client/tests/it/oracle_watch.rs` drives `Reflector::run` with the
same scripts under virtual time. Events compare per key (the DeltaFIFO queue
coalesces per key and pops lazily, so cross-key order is timing, not behaviour).

Fixed in `crates/client/src/reflector.rs` (each guarded by a unit test in
`reflector_test.rs`): informer events on every list (`Replace`), add/update
chosen by key presence, unknown-key delete dropped, `VeryShortWatchError`,
429 / connection-refused re-watch without relist, `setLastSyncResourceVersion`
on every event.

Not covered (issues filed): watch-list streaming initialisation, bookmark rv
progress in `ApiListWatch`, jittered backoff, api-server watchCache scenarios.

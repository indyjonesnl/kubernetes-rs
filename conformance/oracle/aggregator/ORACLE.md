# aggregator oracle

| | |
|---|---|
| Upstream | `kube-aggregator/pkg/registry/apiservice` (`NewStrategy`, `NewStatusStrategy`) with `apis/apiregistration/validation`; `pkg/controllers/status/remote` (`AvailableConditionController`); `pkg/apiserver/resolvers.go` over `apiserver/pkg/util/proxy` (`ResolveEndpoint`, `ResolveCluster`); `apis/apiregistration/v1/helper` (`SortedByGroupAndVersion`); `pkg/controllers/autoregister` (`autoRegisterController`) |
| Upstream tests | `remote_available_controller_test.go` (`TestSync`), `proxy_test.go` (`TestResolve`), `autoregister_controller_test.go`, `helpers_test.go` |
| Pin | `UPSTREAM` (release-1.35 + exact commit) |
| Regenerate | `bash conformance/oracle/regen.sh aggregator` |
| Rust under test | `crates/api-server/src/registry/apiregistration/`, `crates/common/src/validation/apiservice.rs`, `crates/controller-core/src/apiservice.rs`, `crates/admission-webhook/src/service_resolver.rs`, `crates/api-server/src/aggregator_mux.rs`, `crates/api-server/src/autoregister.rs`, `crates/api-server/src/handlers/aggregator.rs` (`availability_discovery_request`) |
| Rust test | `crates/api-server/tests/it/oracle_aggregator.rs` |
| Tracking | #4979 |

## Inputs (`cases.json`, written by `gen_cases.py`, seeded)
305 cases:
- 171 `strategy`: create / update / `/status` update through the real
  `rest.BeforeCreate` / `rest.BeforeUpdate` with the aggregator codec
  (decode, `SetDefaults_ServiceReference`, convert to internal). Hand-written
  edge cases for every rule in `validation.go` (name must be `version.group`,
  empty group only for `v1`, group/version DNS rules, priority ranges, service
  reference, `caBundle` vs `insecureSkipTLSVerify`, local APIService rules,
  condition status values) plus 120 seeded combinations.
- 32 `available`: the real `AvailableConditionController` (`New` + `Run` over
  fake clientsets and informers) for every reason it writes
  (`ServiceNotFound`, `ServicePortError`, `EndpointsNotFound`,
  `MissingEndpoints`, `FailedDiscoveryCheck`, `Passed`), ready/unready/nil-ready
  endpoints, port names, service types, port defaulting to 443, and a real HTTP
  backend (200, 204, 302, 404, 500, 503, connection refused) for the discovery
  check, including the legacy `v1.` path.
- 43 `resolve`: endpoint, ClusterIP and loopback resolvers (error text,
  service types, dual stack, ready-endpoint choice, port names). Choice among
  endpoints is random, so each case is run 64 times and the set of outcomes is
  compared.
- 35 `sorted`: `SortedByGroupAndVersion` (group priority, version priority,
  kube-aware version order), 25 seeded.
- 24 `autoreg`: every cell of the `checkAPIService` decision table
  (rows 2-6 x columns A-C), the once-only enforcement across a second pass,
  delete UID preconditions.

## Compared per case
- `strategy`: outcome (decode error / invalid / ok), the `metav1.Status`
  (`ErrorToAPIStatus`), warnings, and the prepared object (ids
  `<id>#outcome|status|warnings|object`). Comparison drops null/false/empty
  values (see #4786); UIDs, timestamps and condition transition times are masked.
- `available`: the resulting `Available` condition (type, status, reason,
  message with the backend address masked).
- `resolve`: the set of URLs (`https://host:port`) and the error message.
- `sorted`: the names, group by group.
- `autoreg`: per pass, the create/update/delete calls (name, spec, labels, UID
  precondition), sorted by name because cross-name order follows the informer's
  list order.

## Found by this oracle
Fixed:
- The availability controller's `FailedDiscoveryCheck` message for a non-2xx
  discovery response. Upstream wraps every attempt error, so it reads
  `failing or missing response from <url>: bad status from <url>: 503`
  (`remote_available_controller.go:328,339`); Rust wrote only
  `bad status from <url>: 503`. Fixed in
  `handlers/aggregator.rs::availability_discovery_request`; the probe tests that
  pinned the old text were updated.

## Known divergences (`known-divergences.json`, 7 entries, 3 causes)
- `strategy/create/*-seeded#status` x5: `must be no more than N characters`
  (upstream) vs `bytes` (Rust), shared `metav1.rs` wording that the validation
  oracle pins too (#4802). Not fixed here: a fix would turn that oracle's pins
  stale.
- `strategy/create/013-generatename-mismatch#status`: the InternalError
  (`metadata.name was not generated`) carries `details.causes` upstream and not
  in Rust (`registry/rest.rs`, owned by the error-constructor work in #4800 /
  #4798).
- `strategy/create/028-cabundle-not-base64#outcome`: a non-base64 `caBundle`
  is a decode error upstream (`[]byte`), accepted by Rust (#5005).

## Not covered
- `handler_proxy.go` `proxyHandler` (local vs remote vs 503 `service unavailable`,
  transport-building error, missing user, `ResolveEndpoint` failure -> 503): the
  type and `ServeHTTP` are unexported and need a request pipeline; the Rust
  `ProxyHandler::decide` is unit-tested only.
- `handler_apis.go` / `handler_discovery.go` (`apisHandler`, `apiGroupHandler`,
  `convertToDiscoveryAPIGroup`, aggregated discovery merge and ordering): all
  unexported behind `NewWithDelegate`. Only the exported sorting they rely on
  (`SortedByGroupAndVersion`) is compared.
- The `local` availability controller. The Rust remote controller also writes the
  `Local` condition (upstream does that in `status/local`), so local APIServices
  are not in the `available` cases.
- The `ServiceAccessError` / `EndpointsAccessError` conditions (a lister error
  cannot be injected through the exported constructor).
- Discovery-check timing (5s client timeout, 6s outer wait), the OS error text of
  a refused connection (Go's `dial tcp ...`; only the Kubernetes-written prefix
  is compared), request headers and TLS (see #4739 for caBundle).
- `v1beta1`, protobuf encoding, `GetResetFields`, table conversion, metrics.
- OpenAPI v2/v3 aggregation controllers.

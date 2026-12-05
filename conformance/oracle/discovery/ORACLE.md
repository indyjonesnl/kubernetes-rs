# discovery oracle

| | |
|---|---|
| Upstream | the real kube-apiserver chain (kube-apiserver + apiextensions + aggregator) started by `cmd/kube-apiserver/app/testing.StartTestServer` over an embedded etcd, default runtime-config and feature gates. Served documents come from `k8s.io/apiserver/pkg/endpoints/discovery` (`root.go`, `group.go`, `version.go`, `legacy.go`, `util.go`, `storageversionhash.go`), `endpoints/installer.go` (APIResource generation, `ConvertGroupVersionIntoToDiscovery`) and `endpoints/discovery/aggregated/handler.go` (v2 `APIGroupDiscoveryList`: ordering, merging, freshness) |
| Upstream tests | `discovery/root_test.go`, `discovery/aggregated/handler_test.go`, `endpoints/installer_test.go` |
| Pin | `UPSTREAM` (release-1.35 + exact commit) |
| Regenerate | `bash conformance/oracle/regen.sh discovery` (Go, needs no etcd binary or cluster; about 10 s) |
| Rust under test | the real router (`TestApiServer`), i.e. `crates/discovery/src/lib.rs` handlers and `crates/api-server/src/router.rs` |
| Rust test | `crates/api-server/tests/it/oracle_discovery.rs` |

## Inputs
`cases.json` lists only `extraPaths` (negative cases and trailing slashes).
`oracle.go` itself walks the server: `/api`, `/api/`, `/api` (aggregated v2),
`/api/v1`, `/apis`, `/apis/`, `/apis` (aggregated v2), then `/apis/<group>` and
`/apis/<group>/<version>` for every group and version the real server
advertises (20 groups). The registered resources are therefore the real
kube-apiserver registry, not a synthetic one.

## Compared per request
Status, `Content-Type`, and the whole JSON document, flattened to leaves.
Lists of named objects (groups, versions, resources, subresources, aggregated
items) are keyed by name so one mismatch pins one field of one resource; their
order is compared separately (`...#order`). A resource, group or version that
exists on one side only is one entry holding its flattened leaves. Error
bodies are not compared (the errors oracle owns them), only the status.
`serverAddress` in `serverAddressByClientCIDRs` is a placeholder in the
fixture because it is where the test server listens. Only a valid `host:port`
(IPv4, bracketed IPv6 or hostname) is normalised to the placeholder; an empty or
free-text Rust value stays visible as a mismatch.

## Known divergences
`known-divergences.json` pins every difference with the exact upstream and
Rust output and a tagged reason. Each tag has a follow-up issue (see the PR).
The test fails if a pinned entry changes or stops diverging.

## Not covered by this oracle
- Accept negotiation, ETag, 304, `Vary`, 406 (PRs #4975, #4950), `/swagger.json`
  (#4924), OIDC discovery (#4878), OpenAPI documents.
- Protobuf and YAML encodings of discovery documents (JSON only).
- Discovery after dynamic changes: CRD create/delete, APIService
  registration, aggregated `Stale` freshness, peer-aggregated discovery
  (`profile=nopeer`), `resourceDiscoveryManager` source/priority merging with
  more than one source. Only the static default registry is compared.
- `Accept: application/json;g=apidiscovery.k8s.io;v=v2beta1` (the beta type is
  removed under `AggregatedDiscoveryRemoveBetaType`).
- Non-default runtime-config or feature gates (alpha and beta groups that the
  default server does not serve are absent from the corpus).
- Per-resource `storageVersionHash` is compared where both sides emit one, but
  there is no synthetic-registry coverage of `installer.go` rules (a
  `rest.Storage` with custom verbs, `SingularNameProvider`, `GroupVersionKindProvider`
  and so on); the real registry exercises only the rules it happens to use.
- The Go server is a bare kube-apiserver; groups Rust serves built in
  (`metrics.k8s.io`, `custom.metrics.k8s.io`, `external.metrics.k8s.io`,
  `snapshot.storage.k8s.io`) have no Go counterpart and are pinned as extra.

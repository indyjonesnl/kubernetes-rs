# Go oracles

Rust-only unit tests prove the code does what we expect. A Go oracle proves it
does what Kubernetes does: the real upstream Go runs the same inputs and its
output becomes the expected result.

    upstream Kubernetes release-1.35 (Go)
        |  conformance/oracle/regen.sh <name>     (only step that needs Go)
        v
    expected.json  (committed, with UPSTREAM = branch + exact commit)
        |
        v  cargo test (no Go, no Kubernetes checkout)
    Rust differential test  ->  match | pinned known divergence | failure

## Rules
- Go is needed only to regenerate. Builds and CI never need it.
- Fixtures are committed and the upstream commit is recorded in `UPSTREAM`.
  `regen.sh` refuses any checkout that is not on `release-1.35`.
- Inputs are deterministic (seeded). A discovered divergence becomes a
  permanent fixture.
- Compare structured output, not just error strings.
- A divergence is never silently accepted: it goes in `known-divergences.json`
  with a reason and the **exact Rust output**, so only that difference is
  tolerated and the test fails when it is fixed (stale entry) or changes.
- Prefer fixing the Rust over listing a divergence. List one only when the fix
  is a separate piece of work, and say what that work is.

## Layout
    conformance/oracle/
      regen.sh                 shared generator (pin check, temp dir, UPSTREAM)
      report.py                coverage table
      <name>/
        oracle.go              `oracle <cases.json>` -> JSON on stdout
        gen_cases.py           optional seeded corpus generator
        cases.json  expected.json  known-divergences.json  UPSTREAM
        ORACLE.md              Go functions, upstream tests, inputs, Rust test

## Adding an oracle
1. Pick a subsystem with a clear Go function boundary. Read upstream first.
2. `oracle.go`: call the real upstream functions; emit JSON.
3. Cases: hand-written edge cases from upstream tests + seeded generated ones.
4. `bash conformance/oracle/regen.sh <name>`.
5. Rust test next to the crate (`tests/it/oracle_<name>.rs`): same inputs,
   same JSON shape, compare. Use `ORACLE_DUMP=<path>` to triage mismatches.
6. Fix the Rust where it is wrong; pin what remains in known-divergences.json.
7. Write ORACLE.md and add a row below.

Keep each oracle small. Do not build a generic framework ahead of the bugs it
finds.

## Coverage (`python3 conformance/oracle/report.py`)
| Oracle | Priority | Status |
|---|---|---|
| selectors (label, field) | P1 | done |
| kubelet allocation manager | P1 | done (`allocation/`, 363 cases, 2 pinned divergences) |

| kubelet node allocatable (`MachineInfo` setter, reservation) | P1 | done (`nodealloc/`, 146 cases, 0 pinned) |
| kubelet pod conditions (`status.Generate{ContainersReady,PodReady,PodInitialized}Condition`) | P1 | done (`podconditions/`, 4560 cases, 0 pinned); not yet called by the sync loop, which still hand-builds conditions |
| kubelet in-place resize (`computePodResizeAction`) | P1 | done (`podresize/`, 1284 cases, 0 pinned); pure function, not yet called by the runtime manager (no actuated-state record exists in the kubelet yet) |
| kubelet container statuses (`convertToAPIContainerStatuses`) | P1 | done (`containerstatus/`, 3000 cases, 0 pinned); pure port in `container_statuses.rs`, not yet called by `cri_runtime` (statuses come from the CRI directly) |
| kubelet pod IPs (`sortPodIPs`, host-IP block of `generateAPIPodStatus`) | P1 | done (`podips/`, 3606 cases, 0 pinned); found and fixed IPv4-mapped IPv6 handling |
| kubelet pod phase (`getPhase`) | P1 | done (`podphase/`, 2064 cases, 0 pinned); not yet wired into the sync loop |
| kubelet pod status merge (`generateAPIPodStatus`, runtime-free part) | P1 | done (`podstatus/`, 304 cases, 0 pinned) |
| scheduler framework plugins (node-local) | P1 | done (`scheduler/`, 321 cases, 5 bugs fixed; see its ORACLE.md for deferred plugins) |
| scheduler preemption (victims, PDB, node pick, eligibility) | P1 | done (`preempt/`, 54 cases, no divergence) |
| scheduler queue ordering (PrioritySort, activeQ) | P1 | done (`schedqueue/`, 28 cases, no divergence) |
| selectable-fields (field label whitelist, `ToSelectableFields`) | P1 | done |
| discovery documents (`/api`, `/apis`, group/version lists, aggregated v2; content only, static default registry, no negotiation/ETag/dynamic CRDs) | P1 | done (`discovery/`, 55 requests, 296 pinned divergences, issues #4992-#4996) |
| REST storage (generic registry `Store`: create/update/delete/deleteCollection/get, `BeforeDelete`) | P0 | in PR (`reststorage/`, 400 scenarios / 1695 steps over real `Store` + embedded etcd3; 2 fixed, 58 steps pinned (error rendering, #4800); ConfigMap with a test strategy only: no list/watch, continue tokens, watch-cache reads, key validation or real per-resource strategies) |
| kubelet config | - | PR #4733 (`conformance/kubelet-config/`); move under here after it merges |
| client-go reflector / informer (watch) | P0 | done (`watch/`, 76 cases) |
| API error responses (`metav1.Status`) | P0 | done (`api-errors/`, ~1,470 cases, 245 pinned live-helper divergences) |
| API validation (`rest.BeforeCreate/BeforeUpdate`, 27 kinds) | P0 | done (`validation/`, ~2,200 cases, 481 pinned divergences, #4789) |
| PATCH (JSON patch, merge patch, strategic merge) | P0 | done (`patch/`, 291 cases, 3 pinned message diffs; server-side apply not yet, #4791) |
| API defaulting | P0 | done (`defaulting/`, ~400 cases, 0 pinned divergences, 6 bug groups fixed) |
| CRD structural schema (prune, default, list-type, validate decision) | P1 | done (`crd/`, 195 cases, 0 pinned) |
| CRD schema validation exact error text (`ValidateCustomResource`, formats, combinators) | P1 | done (`crdvalidate/`, 6843 cases, 0 pinned, 16 Go panics skipped) |
| CRD schema validation on UPDATE with ratcheting (`ValidateCustomResourceUpdate`, `CorrelatedObject`) | P1 | done (`crdratchet/`, 4156 cases, 0 pinned) |
| CRD CEL `x-kubernetes-validations` (errors, ratcheting warnings, cost budget) | P1 | done (`crdcel/`, 370 cases incl. quantity/url libs, 12 pinned) |
| CRD OpenAPI v2/v3 kind + List schemas (`BuildOpenAPIV2/V3`) | P1 | schema layer done (`crdopenapi/`, 191 cases); paths/operations pending (#4830) |
| API error responses (`metav1.Status`) | P0 | next |
| API defaulting | P0 | next |
| admission: webhook `rules`/objectSelector matchers, 5 built-in plugins, LimitRanger | P0 | partial (`admission/`, 1199 cases; NOT covered: webhook `matchPolicy`/namespaceSelector/match conditions, VAP matching, ResourceQuota, ServiceAccount, PodSecurity, Priority, PodTolerationRestriction, namespace lifecycle; see ORACLE.md) |
| server-side apply field manager (`managedfields`: Apply/Update, managedFields, conflicts, force, caps) | P0 | done (`fieldmanager/`, 159 cases, 33 pinned divergences; Status rendering of conflicts, typed Go structs and version conversion not covered) |
| Admission, field management, discovery, REST storage, authn/z | P0-P1 | not started |
| RBAC authorizer (RuleAllows, bindings, subjects) | P1 | done (`rbac/`, 942 cases, 0 pinned, #4795) |
| RBAC escalation (ConfirmNoEscalation, bind, escalate, Covers) | P1 | done (`rbacesc/`, 2069 cases, 0 pinned, #4795/#4824) |
| Node authorizer (graph relationships, selectors, static node rules) | P1 | done (`authznode/`, 3845 cases incl. populator event sequences, PCR edges and RulesFor, 0 pinned, #4795) |
| Service-account authentication (JWT, ES256/384/512, key rotation, bound objects, audiences) and TokenReview | P1 | done (`authn/`, 226 cases, 0 pinned; OIDC/webhook not yet, #4828) |
| SubjectAccessReview / LocalSubjectAccessReview / SelfSubjectAccessReview REST | P1 | done (`sar/`, 256 cases, see ORACLE.md, #4828) |
| Request authenticators (front-proxy headers, anonymous, union, group adder) | P1 | done (`authnreq/`, 126 cases, 0 pinned) |
| Bootstrap-token authenticator | P1 | done (`authnboot/`, 133 cases, 0 pinned) |
| Aggregator, OpenAPI, CEL | P2 | not started |
| protobuf envelope (`Serializer.Decode`/`Encode` of `runtime.Unknown`) | P2 | done (`protoenvelope/`, ~700 cases, 0 pinned) |
| kube-aggregator: APIService strategy/validation, availability sync, resolvers, sort order, autoregister | P2 | done for those pieces (`aggregator/`, 305 cases); proxy routing, `/apis` handlers, OpenAPI aggregation not covered |

Go oracle vs Kubernetes conformance: the oracle shows one Rust function behaves
like its Go counterpart; Hydrophone/Sonobuoy show the cluster behaves correctly
end to end. They complement each other.

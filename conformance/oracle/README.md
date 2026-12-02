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
| kubelet config | - | PR #4733 (`conformance/kubelet-config/`); move under here after it merges |
| API error responses (`metav1.Status`) | P0 | next |
| API defaulting | P0 | next |
| Admission, field management, watch, discovery, REST storage, authn/z | P0-P1 | not started |
| RBAC authorizer (RuleAllows, bindings, subjects) | P1 | done (`rbac/`, 942 cases, 0 pinned, #4795) |
| RBAC escalation (ConfirmNoEscalation, bind, escalate, Covers) | P1 | done (`rbacesc/`, 2069 cases, 0 pinned, #4795/#4824) |
| Node authorizer (graph relationships, selectors, static node rules) | P1 | done (`authznode/`, 3845 cases incl. populator event sequences, PCR edges and RulesFor, 0 pinned, #4795) |
| Service-account authentication (JWT, ES256/384/512, key rotation, bound objects, audiences) and TokenReview | P1 | done (`authn/`, 226 cases, 0 pinned; OIDC/webhook not yet, #4828) |
| SubjectAccessReview / LocalSubjectAccessReview / SelfSubjectAccessReview REST | P1 | done (`sar/`, 256 cases, see ORACLE.md, #4828) |
| Request authenticators (front-proxy headers, anonymous, union, group adder) | P1 | done (`authnreq/`, 126 cases, 0 pinned) |
| Bootstrap-token authenticator | P1 | done (`authnboot/`, 133 cases, 0 pinned) |
| Aggregator, OpenAPI, CEL | P2 | not started |

Go oracle vs Kubernetes conformance: the oracle shows one Rust function behaves
like its Go counterpart; Hydrophone/Sonobuoy show the cluster behaves correctly
end to end. They complement each other.

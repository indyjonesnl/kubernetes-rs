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
| kubelet config | - | PR #4733 (`conformance/kubelet-config/`); move under here after it merges |
| API error responses (`metav1.Status`) | P0 | next |
| API defaulting | P0 | next |
| Admission, field management, watch, discovery, REST storage, authn/z | P0-P1 | not started |
| Aggregator, OpenAPI, CEL | P2 | not started |

Go oracle vs Kubernetes conformance: the oracle shows one Rust function behaves
like its Go counterpart; Hydrophone/Sonobuoy show the cluster behaves correctly
end to end. They complement each other.

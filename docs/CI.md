# CI: scoped pull requests

Workflow: `.github/workflows/test.yml` (jobs `cargo clippy`, `cargo nextest`,
aggregate `cargo clippy + nextest`) and `.github/workflows/fmt.yml`
(`Verify formatting with cargo fmt`). Runners: ARC scale sets (below).

The merge ruleset requires the checks `Verify formatting with cargo fmt`,
`cargo clippy` and `cargo nextest`. Job names and ids must not change.

## Runners: ARC scale sets

Jobs run on GitHub Actions Runner Controller (ARC) runner scale sets. A scale
set is targeted by its name alone: `runs-on: <scale-set-name>` (no
`self-hosted` or other labels). The names are the helm release names of the
`gha-runner-scale-set` installs, and `.github/actionlint.yaml` registers them
so actionlint's `runner-label` check accepts them.

| Scale set | Used by |
|---|---|
| `arc-runner-set` | `cargo clippy`, `cargo nextest`, `storage-contract` (etcd and kine run as processes, no Docker) |
| `arc-runner-set-small` | `fmt` (`Verify formatting with cargo fmt`) |
| `arc-runner-set-conformance` | `conformance-target`, `node-conformance`, `vanilla-swap-module` |
| `arc-runner-set-dind` | `cert-manager-smoke`, `release-binaries` (need a docker daemon) |

The `publish-*` image workflows keep their GitHub-hosted matrix runners
(`ubuntu-24.04-arm`), and the remaining `ubuntu-latest` jobs stay hosted.
A new scale set must be added to `.github/actionlint.yaml` before a workflow
can use it.

## Manifest validation (kubeconform)

Workflow: `.github/workflows/kubeconform.yml` (GitHub-hosted runner, docker only,
no compile). It pulls the latest published `all-in-one-musl:musl` image, boots
it, applies the CRDs found in the validated manifests, and runs
[kubeconform](https://github.com/yannh/kubeconform) (pinned and sha256-checked in
`scripts/kubeconform/versions.env`) in two passes over `examples/`, `deploy/`,
`manifests/` and `tests/kubeconform/valid/`:

- **A**: upstream Kubernetes 1.35.0 schemas (`yannh/kubernetes-json-schema`) plus the
  CRD schemas the image serves, plus the community CRD catalog for third-party kinds.
- **B**: the schemas the image itself serves (`/openapi/v2` for core kinds, the CRD
  `openAPIV3Schema` for custom ones), so a served-schema regression fails here.

Fixtures in `tests/kubeconform/invalid/` must be rejected by both passes (and for a
validation error, not a missing schema). Run it locally with
`bash scripts/kubeconform/install-tools.sh && bash scripts/kubeconform/run.sh`
(`IMAGE=... ` to test another image). Files with `@X@` / `%{X}%` placeholders are
skipped: they are rendered by the bootstrap scripts, not valid YAML as stored.

## When the whole workspace runs

| Trigger | Scope |
|---|---|
| push to `main` | full workspace |
| nightly cron (03:17 UTC) | full workspace |
| `workflow_dispatch` | full workspace |
| pull request with the `ci:full` label | full workspace |
| pull request | scoped (below) |

A scoped miss is therefore caught on `main` or by the nightly run.

## How a pull request is scoped

`scripts/ci/select-affected.sh` maps `git diff --name-only <base>...HEAD` to
workspace crates, expands to reverse dependencies (normal, dev and build edges
from `cargo metadata --no-deps`), and runs
`cargo clippy -p a -p b ...` and `cargo nextest run -p a -p b ...`.
`scripts/ci/detect-scope.sh` is the workflow wrapper. Unit test:
`bash scripts/tests/test-select-affected.sh` (no build needed).

First matching rule per file; any file that selects "full" wins over scoping:

| Changed path | Result |
|---|---|
| `Cargo.toml`, `Cargo.lock`, `rust-toolchain*`, `.cargo/**`, `ci/**`, `scripts/ci/**`, `.github/workflows/test.yml`, `.github/workflows/fmt.yml`, `rhino*` | full |
| `crates/common/**` | full (every crate depends on it; its fixtures are read by api-server) |
| `tests/**`, `manifests/**`, `deploy/**`, `bootstrap-cluster.yaml`, `scripts/wire-format-coverage.sh`, `scripts/gen-protobuf*` | full (read by crate tests from outside their own directory) |
| `crates/<member>/**` | that crate plus all workspace crates that depend on it |
| a path under `crates/` that is not a workspace member | full |
| `*.md`, `docs/**`, Dockerfiles, compose files, `.github/**` (other workflows), other `scripts/**`, `examples/**`, `console/**`, `tools/**`, `indy/**` | no Rust (fmt only) |
| anything else | full (fail safe) |

`kubernetes-rs-api-server/sqlite` is only passed to nextest when the api-server
is in the selected set (cargo rejects `--features pkg/feat` for a package
outside `-p`). The wire-format coverage report only runs in full mode.

When no Rust is affected the `clippy` and `nextest` jobs still run and report
success in seconds, so the required checks always report.
The aggregate job requires both to be `success`: a failed, cancelled or
skipped job turns it red.

## Known gaps of scoping

- A test that scans other crates' sources (for example
  `crates/controller-manager/tests/it/update_carries_stored_identity_guard_test.rs`)
  only runs when its own crate is affected.
- `cargo check --workspace` is deliberately not run on PRs: every dependent of
  a changed crate is already compiled and linted, so it adds no compile safety
  for a scoped PR, and a full workspace check costs about as much as the full
  clippy job (about 2.6 min plus a 2-3 min cache restore on an idle runner).

## Forcing a full run

Add the `ci:full` label to the PR and re-run the `Rust tests` workflow (the
label is read live from the API when the job starts, so it also works for a
re-run). Pushing a new commit works too.

## Rollback

Revert the PR that introduced this section: `test.yml` returns to
`cargo clippy --workspace` / `cargo nextest run --workspace` on every Rust PR.

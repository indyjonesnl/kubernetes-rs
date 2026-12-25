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
| `arc-runner-set-dind` | `cert-manager-smoke`, `testkube` (manual), `release-binaries` (need a docker daemon) |

The `publish-*` image workflows keep their GitHub-hosted matrix runners
(`ubuntu-24.04-arm`), and the remaining `ubuntu-latest` jobs stay hosted.
A new scale set must be added to `.github/actionlint.yaml` before a workflow
can use it. The runner pods run the image built from `ci/arc-runner/`
(`.github/workflows/build-runner-image.yml`, see `ci/arc-runner/README.md`):
pin a scale set to one of its `sha-<short>` or dated tags, not `:latest`.

## Local Docker runners for the Rust tests

`cargo clippy` and `cargo nextest` use `runs-on: [self-hosted, arc-runner-set]`
and `fmt` uses `runs-on: [self-hosted, arc-runner-set-small]`.
A bare scale-set name is routed only to the ARC scale set; a label list is
matched by ordinary self-hosted runners that carry every label. Those jobs
are therefore served by local Docker runners, not by the ARC scale sets, so they only run while such runners are up:

```bash
RUNNER_LABELS=arc-runner-set,arc-runner-set-small \
  GITHUB_REPOSITORY=indyjonesnl/kubernetes-rs ci/local-runner/run-runners.sh 4
```

If no runner is online the jobs queue until one is. To go back to the ARC
scale set, set `runs-on: arc-runner-set` again.

## Light runner on the webserver VM (not in the pool)

`ci/webserver-runner/` installs a memory-capped runner (400 MiB cgroup cap,
dedicated unprivileged user, sandboxed systemd unit) on the shared webserver VM
(2 vCPU, about 1 GiB RAM, no swap). It was tried as an extra `fmt` runner and
**removed from the pool**: the label list `[self-hosted, arc-runner-set-small]`
matches any runner carrying `arc-runner-set-small`, and on this host the job
took 511-1277 s against 18-75 s on the local Docker runners. The runner software (about 160 MiB) plus
`rustfmt` over the whole workspace (about 145 MiB) leave no page cache under the
cap, so the cgroup throttles and the disk thrashes (one run was still going after
24 min and ignored a plain cancel). The runner stays registered under its private
`webserver` label only, so never give it `arc-runner-set-small`. Never give it
clippy or nextest either. Where light jobs run is tracked in #5646. The
installer is also used for the ARM64 clippy runner below. See
`ci/webserver-runner/README.md`.

## ARM64 clippy runner

The same installer sets up a clippy-only runner on the ARM64 box (4 Neoverse-N1
cores, 16 GB, label `clippy-arm64`). Measured there on a clean clone: full
workspace `cargo clippy --workspace --all-targets --locked -- -D warnings` in
5m05s cold (ARC: about 6 min), largest process 4.2 GB, `target/` 5.0 GB; a
scoped warm run took 56 s. The `cargo clippy` job's `runs-on` reads the
repository variable `CLIPPY_RUNNER` (a JSON label list); unset it is
`["self-hosted","arc-runner-set"]` (ARC). Switch with
`gh variable set CLIPPY_RUNNER --body '["self-hosted","clippy-arm64"]'` and back
with `gh variable delete CLIPPY_RUNNER`. It deliberately does not carry the
`arc-runner-set` label: nextest would land there and need ~27 GB of `target/`.

## Production build and artifact reuse

**One workflow owns production compilation: `publish-images.yml`.** On every push to
`main` (and `workflow_dispatch` from `main`; the publish jobs are skipped on any other ref), per architecture (amd64 on `ubuntu-latest`, arm64 on
`ubuntu-24.04-arm`; binaries are not shared across architectures):

1. `docker buildx build --target binaries` (`services.Dockerfile`) compiles every service
   binary (`api-server kubelet scheduler controller-manager kube-proxy
   kubectl`) once, with the `release-fast` profile, and pushes the scratch image
   `ghcr.io/indyjonesnl/kubernetes-rs/binaries:sha-<git-sha>-<arch>` (its digest is logged in
   the job summary). It carries `/build-info.json` (sha, profile, features, arch, rustc).
2. `docker buildx bake` packages the runtime images with
   `--set '<svc>.contexts.binaries=docker-image://.../binaries@sha256:<digest>'`. The runtime
   stages only `COPY --from=binaries`; BuildKit never instantiates `cargo-builder`, so
   packaging runs no cargo (`scripts/tests/test-packaging-no-cargo.sh` proves it). A plain
   `docker compose build` without the override still compiles locally.
3. `merge` stitches the two architectures into `sha-<full-sha>` manifests. That tag is the
   **authoritative identity**. Every image has `org.opencontainers.image.revision=<full-sha>`.
   `sha-` tags (and `binaries:sha-<sha>-<arch>`) are **write-once**: if one already exists,
   the workflow reuses/keeps it and never overwrites it, so a re-run or a dispatch for an
   already-published commit cannot change the artifact.
4. `promote` moves the convenience alias `:main` only after `test.yml` succeeded on the same
   commit, and only while that commit is still the head of `main` (a stale run never moves
   `:main` backwards; it fails early if no push-triggered test run exists). Nothing in CI
   uses `:main` to identify the code under test.

**Consumers** (`conformance-*`, `vanilla-swap-*`, `node-conformance`, via
`ci/actions/bring-up-cluster`) default to `sha-<github.sha>`, verify the revision label of
every pulled image (`scripts/ci/verify-image-revision.sh`), log the digests in the job
summary, and **fail** when the tag is not pullable or the label differs: no fallback to a
source build or another tag. `image-tag=local` (or `""` for the bring-up action) is the
explicit request to compile from source. Passing a moving tag such as `main` still works
but logs a warning.

**Pull requests** run source-level validation (fmt, clippy, nextest, kubeconform) by
default. The images of a PR head are built only on request, see
[Images of a pull request](#images-of-a-pull-request). `publish-images.yml` itself
publishes only from `main`.

**Cargo compilations that remain, and why:**

| Compile | Why it stays |
|---|---|
| `publish-images.yml` `binaries` | the canonical production build (above) |
| `clippy` / `nextest` (`test.yml`) | test harnesses: dev profile, `--all-targets`, sqlite feature; not interchangeable with release binaries |
| `all-in-one.Dockerfile` | different feature set (`sqlite`/`redis`); building it in the `binaries` invocation would unify features into the service binaries |
| `all-in-one-musl.Dockerfile`, `release-binaries.Dockerfile` | shipped `release` profile on musl with `mimalloc` (different target and profile) |
| `rhino.Dockerfile` | builds the pinned external rhino repo, not this workspace |

The BuildKit layer cache (`binaries-buildcache:<arch>` on GHCR, written only by
`publish-images.yml`) only speeds the `binaries` build up; it is an optimization, never the artifact identity.

## Images of a pull request

`pr-images.yml` builds the conformance-stack images of a PR **head commit** (not the merge
ref), linux/amd64 only, so that the image-based legs can test exactly that code before it
merges. It is opt-in, because a cold build takes about 30 minutes:

1. Add the `image-tests` label to the PR. While the label is there, every push builds the
   new head and cancels the previous build. Remove the label to stop that and to cancel a
   running build. A PR with merge conflicts starts no run, so cancel its build by hand.
2. The images are pushed as `pr-<number>-<full head sha>`. The `verify` job pulls them
   without credentials, checks that their revision label is the PR head, and prints the
   commands for step 3 in its summary.
3. Dispatch a leg from the PR branch with that tag:

   ```bash
   gh workflow run conformance-sig-node.yml --ref <branch> -f image-tag=pr-<number>-<sha>
   gh workflow run node-conformance.yml     --ref <branch> -f image-tag=pr-<number>-<sha>
   gh workflow run vanilla-swap-kubelet.yml --ref <branch> -f image-tag=pr-<number>-<sha>
   ```

   The leg takes the commit from the tag and fails if an image was built from another one
   (`scripts/ci/verify-image-tag.sh`). A run on PR images never updates a badge.

The branch must contain `scripts/ci/push-pr-images.sh`; rebase an older one first.

**Tags.** A PR image is never tagged `main`, `latest` or `sha-<sha>`: the last one is the
write-once identity of a commit on `main`, and a PR head can become such a commit later.
`scripts/ci/pr-image-tag.sh` computes the tag and is the guard: `push-pr-images.sh`, the only
thing that pushes, passes it every ref of the resolved bake plan. PR builds read `main`'s
`binaries-buildcache` and never write it.

**Permissions.** The workflow runs on `pull_request`, and the jobs with `packages: write` run
only when the PR branch is in this repository. A fork PR gets no images and no write token;
testing one means pushing its commits to a branch here after reading them. The guard
protects against mistakes, not against someone with write access to the repository: they can
change the workflow in their own branch.

**Cleanup.** When a PR that ever had the label closes, the `cleanup` job deletes the package
versions whose tags all start with `pr-<that number>-`
(`scripts/ci/cleanup-pr-images.sh`). It keeps a version that has any other tag, and every
untagged version, because those can be parts of `main`'s multi-arch manifests. GitHub starts
no `pull_request` run for a PR with merge conflicts, so closing such a PR skips the cleanup;
run the script by hand then (without `DRY_RUN`). To see what it would delete: `DRY_RUN=1 OWNER=<owner> bash scripts/ci/cleanup-pr-images.sh run <number>`.

`scripts/tests/test-pr-images.sh` covers the guard, the push, the cleanup selection and the
rules above.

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
| `*.md`, `docs/**`, Dockerfiles, compose files, `.github/**` (other workflows), other `scripts/**`, `examples/**`, `tools/**`, `indy/**` | no Rust (fmt only) |
| anything else | full (fail safe) |

`kubernetes-rs-api-server/sqlite` is only passed to nextest when the api-server
is in the selected set (cargo rejects `--features pkg/feat` for a package
outside `-p`). The wire-format coverage report only runs in full mode.

When no Rust is affected the `clippy` and `nextest` jobs still run and report
success in seconds, so the required checks always report.
The aggregate job requires both to be `success`: a failed, cancelled or
skipped job turns it red.

## What scoping does not run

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

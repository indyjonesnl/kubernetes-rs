# webserver runner (light CI jobs)

A small GitHub Actions runner for a shared Ubuntu 24.04 x86_64 VM (the
"webserver": 2 vCPU, about 1 GiB RAM, no swap, production services on the same
host). It was tried for the cheap job `Verify formatting with cargo fmt`
(`fmt.yml`) and is **not in the pool**: do not give it the
`arc-runner-set-small` label. fmt on this host took 511-1277 s against 18-75 s
on the local Docker runners, because the 400 MiB cap leaves no page cache once the runner software
(about 160 MiB) and `rustfmt` over the whole workspace (about 145 MiB) are
resident: the cgroup is throttled (`memory.events` high in the hundreds of
thousands) and the host thrashes on disk. It must also NOT serve clippy, nextest
or anything that compiles the workspace: those need several GiB. See #5646 for
where light jobs run instead.

`fmt.yml` uses `runs-on: [self-hosted, arc-runner-set-small]`, a label list that
any ordinary self-hosted runner carrying every label matches (docs/CI.md). That
is why the label must stay off this runner: carrying it is all it takes to
receive real jobs. The installer itself is architecture-aware and is what sets up
the ARM64 clippy runner below.

## What `setup.sh install` does

- creates an unprivileged user `gh-runner` (no sudo, no docker group, home 0750);
- downloads the pinned runner release and verifies its SHA-256;
- installs rustup and the toolchain pinned in `rust-toolchain.toml` (minimal
  profile plus rustfmt and clippy);
- registers the runner (token from the `RUNNER_TOKEN` env var only, never stored);
- installs a systemd unit with `MemoryMax=400M`, `MemoryHigh=320M`,
  `MemorySwapMax=0`, `CPUQuota=100%`, `Nice=15`, idle I/O class,
  `OOMScoreAdjust=800` (the runner dies before production services do),
  `NoNewPrivileges`, read-only system, and no access to other users' homes.

## Install

```bash
scp ci/webserver-runner/setup.sh webserver:/tmp/gh-runner-setup.sh
gh api -X POST repos/indyjonesnl/kubernetes-rs/actions/runners/registration-token --jq .token \
  | ssh webserver 'read -r T; sudo RUNNER_TOKEN="$T" RUNNER_LABELS=webserver bash /tmp/gh-runner-setup.sh install'
```

Register with a private label (`webserver`) and prove jobs on it with a throwaway
workflow that targets that label. Do not add `arc-runner-set-small`: see the top
of this file. If the label was added, take the runner out of the pool with:

```bash
id=$(gh api repos/indyjonesnl/kubernetes-rs/actions/runners --jq '.runners[]|select(.name|endswith("-fmt")).id')
gh api -X DELETE repos/indyjonesnl/kubernetes-rs/actions/runners/$id/labels/arc-runner-set-small
```

If a job on a starved runner ignores `gh run cancel`, use
`gh api -X POST repos/indyjonesnl/kubernetes-rs/actions/runs/<run-id>/force-cancel`,
then check for orphaned `rustfmt` / `cargo-fmt` processes of the runner user.

## ARM64 clippy runner (`cluster`)

The same script (x86_64 and aarch64 supported, runner tarball and checksum picked
by architecture) sets up the clippy runner on the 16 GB ARM64 box. Different
limits, a different user and a label that is NOT `arc-runner-set`, so nextest
can never land there:

```bash
scp ci/webserver-runner/setup.sh cluster:/tmp/gh-runner-setup.sh
gh api -X POST repos/indyjonesnl/kubernetes-rs/actions/runners/registration-token --jq .token \
  | ssh cluster 'read -r T; sudo RUNNER_TOKEN="$T" RUNNER_USER=gh-clippy RUNNER_NAME=cluster-clippy \
      RUNNER_LABELS=clippy-arm64 MEMORY_MAX=10G MEMORY_HIGH= CPU_QUOTA= NICE=10 TASKS_MAX=8192 \
      EXTRA_PACKAGES="protobuf-compiler pkg-config libssl-dev" bash /tmp/gh-runner-setup.sh install'
```

The `cargo clippy` job then needs `gh variable set CLIPPY_RUNNER --body
'["self-hosted","clippy-arm64"]'`; see docs/CI.md ("ARM64 clippy runner") for the
measurements and how to switch back. `actions/checkout` cleans `target/` each
job, so every run is cold (about 5 min); only `~/.cargo` (registry, git deps)
persists.

## Security

The repo is public and the runner is not ephemeral (an ephemeral runner needs a
token minted per job, and that would put a repo-admin credential on the host).
Mitigations: dedicated user, sandboxed unit, memory cap, and the repository's
"Approve and run workflows from outside collaborators" gate. Keep that gate on.
Do not add this runner to a workflow that handles secrets.

## Operate

```bash
sudo ci/webserver-runner/setup.sh status
journalctl -u github-runner-gh-runner -f
sudo RUNNER_REMOVE_TOKEN=<token> ci/webserver-runner/setup.sh uninstall
```

The script is idempotent; re-run `install` to repair the unit or the toolchain
(it restarts the service, which interrupts a job running at that moment)
(bump `RUST_TOOLCHAIN` together with `rust-toolchain.toml`). The runner
self-updates in place.

## Tests

`ci/webserver-runner/test.sh` installs into a clean `ubuntu:24.04` container
(no systemd, no registration) and runs the fmt job's commands as the runner
user. It needs Docker.

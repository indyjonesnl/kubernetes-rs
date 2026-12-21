# k3s baseline: the same conformance harness on an unmodified cluster

kubernetes-rs and an unmodified upstream k3s are measured by the **same** harness
(`scripts/conformance-target-run.sh`, Hydrophone, the targets in
`ci/conformance/targets.json`). The only difference is the cluster under test, chosen by
the `cluster` input (`kubernetes-rs` or `k3s`) of every `conformance-<target>` workflow
and of the reusable `conformance-target.yml` engine. A k3s run contains no kubernetes-rs
code and never publishes a badge.

## What it is for

- A fixed reference: how long the full `[Conformance]` suite takes on a healthy
  cluster on **this** hardware, with this harness, parallelism and Hydrophone.
- A hardware yardstick: re-run it after any change of runner or machine. Every run
  writes `run-summary.json`, which records the cores, memory, CPU model and load average
  next to the wall-clock, so two measurements can be compared honestly.

## Run it

```bash
# the whole [Conformance] suite on the k3s baseline, then on kubernetes-rs
gh workflow run conformance-full.yml -f cluster=k3s
gh workflow run conformance-full.yml -f cluster=kubernetes-rs

# any single target works on either cluster, e.g. one SIG on the baseline
gh workflow run conformance-sig-node.yml -f cluster=k3s
```

`full` (kind `suite`) is one Hydrophone run with focus `\[Conformance\]` and a default
of 8 ginkgo procs (`parallel` in the manifest; override with the `parallel` input).
Ginkgo runs `[Serial]` specs in their own single-proc phase, which is what
`talosctl conformance kubernetes --mode fast` does in two Hydrophone calls (parallel 16,
then serial). `--mode certified` there is the same focus in one run.

## What a run leaves behind

In the `conformance-<target>-k3s` (or `conformance-<target>`) artifact:

| File | Content |
|---|---|
| `run-summary.json` | cluster kind, focus/skip, parallel, server version, node count, Hydrophone release, wall-clock seconds, passed/failed/skipped, load average before/after, hardware |
| `slowest-specs.txt` | the 25 longest specs (seconds, name) from the junit |
| `junit_01.xml`, `e2e.log`, `run.log` | Hydrophone's own output |
| `component-k3s.log` | the k3s container log, only when specs failed |

The same numbers appear in the job summary.

## Locally

```bash
bash scripts/k3s-up.sh --kubeconfig /tmp/k3s.kubeconfig --port 16443 --nodes 2   # ~25 s
bash scripts/conformance-target-run.sh --target sig-instrumentation --cluster-kind k3s \
    --kubeconfig /tmp/k3s.kubeconfig --output-dir /tmp/k3s-out
bash scripts/k3s-down.sh
```

## Cluster definition

k3s is run as privileged containers (`rancher/k3s`, default `v1.35.9+k3s1`): one server plus `--nodes N-1` agents on a private container network. CI uses 2 nodes (`k3s-nodes` input, default 2) to match the two-node kubernetes-rs compose stack; a one-node cluster fails the "at least two nodes" conformance spec and skips multi-node scheduling work, so its wall-clock is not comparable. Traefik,
the service load balancer and metrics-server are disabled: they only add pods that the
conformance suite does not use. Everything else is k3s's default (flannel, CoreDNS,
local-path-provisioner, embedded kine/sqlite).

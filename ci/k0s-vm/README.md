# CI scale sets on a single-node k0s microVM

Hosts the GitHub ARC runner scale sets (`arc-runner-set`, `-small`, `-conformance`,
`-dind`) for this repo in one [microcompose](../../../microcompose) VM on the
maintainer's PC. The VM has its own kernel, so CI jobs that change IPVS, iptables
or DNS cannot touch the host. ARC only needs outbound HTTPS to GitHub.

| piece | what |
|---|---|
| `compose.yaml` | 1 VM: Debian 13, 16 GiB RAM, 16 vCPU, 200 GB sparse disk |
| `provision/bootstrap.sh` | first boot: kernel modules, k0s `--single` (no addons), helm, local-path StorageClass |
| `up.sh` | boot (skipped if running), push values, install ARC 0.14.1 + the four scale sets |
| `build-runner-image.sh` | build `ci/local-runner/Dockerfile`, import into the VM's containerd (no registry) |
| `values/` | per-tier helm values; release name == scale set name, so GitHub re-attaches the existing set |

## Use

```bash
# PAT (fine-grained: Actions R, Administration RW, Metadata R on this repo), mode 600:
install -m 600 /dev/null ~/.config/ci-k0s/github-pat && $EDITOR ~/.config/ci-k0s/github-pat
ci/k0s-vm/build-runner-image.sh      # also weekly, so the embedded runner stays registrable
ci/k0s-vm/up.sh                       # idempotent
```

## Notes

- Scale set identity is `(runner group, name)`: ARC looks it up by name and only creates one
  if it is missing (`autoscalingrunnerset_controller.go`, "Created/Reused"). Do not rename a release.
- sccache is a hostPath disk cache (`/var/cache/sccache` in the VM, 60G cap) shared by all runner pods.
- Total runner requests exceed the 16 GiB VM if tiers overlap (nextest and clippy, 8 Gi each, run one after the other); extra pods wait `Pending`. Guest memory is not returned to the host (no balloon), so the VM size is a permanent host reservation.
- The PAT expires: renew it, or scaling stops silently.
- `microcompose up` is not idempotent on a running project yet; `up.sh` guards with `ps`.

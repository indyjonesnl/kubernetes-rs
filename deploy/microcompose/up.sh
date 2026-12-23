#!/usr/bin/env bash
# One-shot: certs → build → stage → boot → sync → bootstrap.
# Local-first (see CLAUDE.local.md): `make build-fast`, incremental, no sccache.
set -euo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
export CARGO_INCREMENTAL=1; unset RUSTC_WRAPPER

# Idempotent: keeps the CA and serving cert, (re)issues the client kubeconfigs,
# one kubelet identity per VM for the Node authorizer.
KUBELET_NODE_NAMES="${NODES[*]}" bash "$ROOT/scripts/generate-certs.sh"

if [ -z "${SKIP_BUILD:-}" ]; then
  for spec in "kubernetes-rs-api-server api-server" "kubernetes-rs-scheduler scheduler" \
              "kubernetes-rs-controller-manager controller-manager" "kubernetes-rs-kubelet kubelet" "kubernetes-rs-kube-proxy kube-proxy"; do
    set -- $spec
    make -C "$ROOT" build-fast ARGS="-p $1 --bin $2"
  done
  if [ ! -x "$HERE/dist/bin/rhino-server" ]; then
    rev="$(sed -n 's/^ARG RHINO_REV=//p' "$ROOT/rhino.Dockerfile")"
    cargo install --git https://github.com/indyjonesnl/rhino.git --rev "$rev" rhino --bin rhino-server --locked --root "$HERE/dist"
  fi
fi

cp "$ROOT/deploy/containerd/config.toml" "$HERE/build/payload/containerd-config.toml"
"$MC" -f "$HERE/compose.yaml" up
"$HERE/sync.sh"

export KUBECONFIG="${KUBECONFIG:-$HOME/.kube/kubernetes-rs-config}"
echo "api-server on https://127.0.0.1:6443 ; KUBECONFIG=$KUBECONFIG"
echo "next: bash scripts/bootstrap-cluster.sh   (CoreDNS/kube-dns, SA tokens)"

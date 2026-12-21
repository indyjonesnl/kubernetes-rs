#!/usr/bin/env bash
# Bring up an UNMODIFIED upstream k3s cluster (a server plus optional agents, each in
# a privileged container) and write a kubeconfig for it. This is the BASELINE cluster for the conformance
# harness: scripts/conformance-target-run.sh drives it exactly as it drives a
# kubernetes-rs cluster (same Hydrophone, same focus/skip, same junit parsing,
# same timing record), so a kubernetes-rs run and a k3s run are comparable.
#
# No kubernetes-rs code is involved. k3s packages Kubernetes as one binary; the
# image is rancher/k3s (the version tag uses '-' where the release uses '+':
# v1.35.9+k3s1 -> v1.35.9-k3s1).
#
# Disabled add-ons: traefik and servicelb (they only add pods and a LoadBalancer
# controller that conformance does not use) and metrics-server. Everything else is
# k3s's default (flannel, coredns, local-path-provisioner, embedded sqlite/kine).
#
# Usage:
#   bash scripts/k3s-up.sh --kubeconfig PATH [--version v1.35.9+k3s1] [--name k3s-baseline]
#                          [--port 6443] [--timeout 300] [--nodes 1]
#   --nodes N   total nodes: the server plus N-1 agents joined over a private
#               container network. Use 2 to match the two-node kubernetes-rs
#               compose stack (a one-node cluster fails the "at least two nodes"
#               conformance spec and has no multi-node scheduling to measure).
#   env: CONTAINER_RT (docker), K3S_IMAGE (override the full image ref)
#
# Exit: 0 ready, 1 the cluster did not become ready (diagnostics on stderr),
#       2 usage error.
set -euo pipefail
IFS=$'\n\t'

RT="${CONTAINER_RT:-docker}"
VERSION="v1.35.9+k3s1"; NAME="k3s-baseline"; PORT=6443; KUBECONFIG_OUT=""; TIMEOUT=300; NODES=1
die() { echo "[k3s-up] ERROR: $*" >&2; exit 2; }
log() { echo "[k3s-up] $*"; }

while [[ $# -gt 0 ]]; do
    case "$1" in
        --kubeconfig) [[ $# -ge 2 ]] || die "--kubeconfig requires a value"; KUBECONFIG_OUT="$2"; shift 2 ;;
        --version) [[ $# -ge 2 ]] || die "--version requires a value"; VERSION="$2"; shift 2 ;;
        --name) [[ $# -ge 2 ]] || die "--name requires a value"; NAME="$2"; shift 2 ;;
        --port) [[ $# -ge 2 ]] || die "--port requires a value"; PORT="$2"; shift 2 ;;
        --timeout) [[ $# -ge 2 ]] || die "--timeout requires a value"; TIMEOUT="$2"; shift 2 ;;
        --nodes) [[ $# -ge 2 ]] || die "--nodes requires a value"; NODES="$2"; shift 2 ;;
        -h|--help) sed -nE '/^# /,/^$/ s/^# ?//p' "${BASH_SOURCE[0]}" | head -30; exit 0 ;;
        *) die "unknown flag: $1" ;;
    esac
done
[ -n "$KUBECONFIG_OUT" ] || die "--kubeconfig required"
[[ "$NODES" =~ ^[1-9][0-9]*$ ]] || die "--nodes must be a positive integer, got '$NODES'"
command -v "$RT" >/dev/null 2>&1 || die "$RT not found"
command -v kubectl >/dev/null 2>&1 || die "kubectl not found"

IMAGE="${K3S_IMAGE:-rancher/k3s:${VERSION//+/-}}"
# Leftovers from an earlier run (server, agents, network) would clash on names.
for old in $("$RT" ps -aq --filter "name=^${NAME}(-agent-[0-9]+)?$" 2>/dev/null); do
    "$RT" rm -f -v "$old" >/dev/null 2>&1 || true
done
NET=""; TOKEN=""
if [ "$NODES" -gt 1 ]; then
    NET="$NAME-net"; TOKEN="k3s-baseline-$(od -An -N8 -tx1 /dev/urandom | tr -d ' \n')"
    "$RT" network rm "$NET" >/dev/null 2>&1 || true
    "$RT" network create "$NET" >/dev/null
fi

log "starting $IMAGE as $NAME (api on 127.0.0.1:$PORT, $NODES node(s))"
server_args=(--disable=traefik --disable=servicelb --disable=metrics-server --tls-san=127.0.0.1)
net_args=(); [ -z "$NET" ] || { net_args=(--network "$NET"); server_args+=(--token "$TOKEN"); }
"$RT" run -d --name "$NAME" --hostname "$NAME" --privileged \
    --tmpfs /run --tmpfs /var/run \
    "${net_args[@]}" \
    -p "127.0.0.1:$PORT:6443" \
    -e K3S_KUBECONFIG_MODE=644 \
    "$IMAGE" server "${server_args[@]}" >/dev/null

diagnose() {
    echo "[k3s-up] k3s did not become ready within ${TIMEOUT}s; container log tail:" >&2
    "$RT" logs --tail=80 "$NAME" >&2 2>&1 || true
}

# The kubeconfig appears once k3s has written it, then the API has to answer.
mkdir -p "$(dirname "$KUBECONFIG_OUT")"
deadline=$(( $(date +%s) + TIMEOUT ))
until "$RT" exec "$NAME" cat /etc/rancher/k3s/k3s.yaml >"$KUBECONFIG_OUT.tmp" 2>/dev/null && [ -s "$KUBECONFIG_OUT.tmp" ]; do
    [ "$(date +%s)" -lt "$deadline" ] || { diagnose; exit 1; }
    sleep 2
done
sed "s#https://127.0.0.1:6443#https://127.0.0.1:$PORT#" "$KUBECONFIG_OUT.tmp" >"$KUBECONFIG_OUT"
rm -f "$KUBECONFIG_OUT.tmp"
chmod 600 "$KUBECONFIG_OUT"

kc() { kubectl --kubeconfig "$KUBECONFIG_OUT" --request-timeout=10s "$@"; }
until kc get --raw /readyz >/dev/null 2>&1; do
    [ "$(date +%s)" -lt "$deadline" ] || { diagnose; exit 1; }
    sleep 2
done
log "api-server ready"

# Agents join the server by container name over the private network.
i=2
while [ "$i" -le "$NODES" ]; do
    "$RT" run -d --name "$NAME-agent-$i" --hostname "$NAME-agent-$i" --privileged \
        --tmpfs /run --tmpfs /var/run --network "$NET" \
        -e K3S_URL="https://$NAME:6443" -e K3S_TOKEN="$TOKEN" \
        "$IMAGE" agent >/dev/null
    i=$((i + 1))
done

# Every node Ready, then CoreDNS Available: pods that resolve names need it, and
# Hydrophone's specs create pods straight away.
until [ "$(kc get nodes --no-headers 2>/dev/null | awk '$2 == "Ready"' | wc -l)" -ge "$NODES" ]; do
    [ "$(date +%s)" -lt "$deadline" ] || { diagnose; exit 1; }
    sleep 2
done
left=$(( deadline - $(date +%s) )); [ "$left" -ge 30 ] || left=30
kc -n kube-system rollout status deployment/coredns --timeout="${left}s" >/dev/null \
    || { diagnose; exit 1; }
log "$NODES node(s) Ready, coredns Available"
kc get nodes -o wide

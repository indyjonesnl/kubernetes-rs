#!/usr/bin/env bash
# Keep N ephemeral runner containers alive on this host.
#   ci/local-runner/run-runners.sh [N=3]
# Per job: mint a one-hour registration token with the host's `gh` login,
# `docker run --rm --privileged` a fresh runner container (own dockerd), wait
# for it to finish its single job, repeat. The PAT/gh token never enters a
# container, so job code cannot read it.
set -uo pipefail
N="${1:-3}"
# Ephemeral x64 runners: 16 GiB per container, carrying the low + high RAM
# tier labels so CI jobs pick them up by need (see .github/workflows/*.yml
# and docs/CI.md). Override with RUNNER_LABELS to change this.
RUNNER_LABELS="${RUNNER_LABELS:-kubernetes-rs,ci-ram-4gb,ci-ram-16gb}"
REPO="${GITHUB_REPOSITORY:-indyjonesnl/kubernetes-rs}"
# sccache disk cap for the shared kubernetes-rs-sccache volume. 20G was full
# (evicting) with about 480 Rust compile requests per CI run, so the default is
# 40G; override with SCCACHE_CACHE_SIZE (for example 60G).
SCCACHE_CACHE_SIZE="${SCCACHE_CACHE_SIZE:-40G}"
IMAGE=kubernetes-rs-local-runner:latest
DIR="$(cd "$(dirname "$0")" && pwd)"

docker build -q -t "$IMAGE" "$DIR" >/dev/null || exit 1
docker volume create kubernetes-rs-sccache >/dev/null

slot() {
  local i="$1"
  docker volume create "kubernetes-rs-runner-$i-docker" >/dev/null
  while true; do
    tok="$(gh api -X POST "repos/${REPO}/actions/runners/registration-token" --jq .token)" \
      || { echo "[slot $i] token mint failed; retry in 30s" >&2; sleep 30; continue; }
    # --dns pins resolution: Docker copies the host's resolv.conf once, at container
    # start, so an idle runner keeps the DNS server of the network it started on and
    # cannot resolve GitHub after the host moves to another network.
    docker run --rm --privileged --name "kubernetes-rs-runner-$i" \
      -e GITHUB_REPOSITORY="$REPO" -e RUNNER_TOKEN="$tok" -e RUNNER_LABELS="$RUNNER_LABELS" \
      -e RUSTC_WRAPPER=sccache -e SCCACHE_DIR=/cache/sccache -e SCCACHE_CACHE_SIZE="$SCCACHE_CACHE_SIZE" \
      -v kubernetes-rs-sccache:/cache/sccache \
      -v "kubernetes-rs-runner-$i-docker:/var/lib/docker" \
      --cpus 8 --memory 16g \
      --dns 1.1.1.1 --dns 9.9.9.9 \
      "$IMAGE" || sleep 10
  done
}

trap 'kill 0' EXIT INT TERM
for i in $(seq 1 "$N"); do slot "$i" & done
wait

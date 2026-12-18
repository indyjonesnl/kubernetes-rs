#!/usr/bin/env bash
# Regression guards for the node-conformance stack (run 50374943848):
#  1. The kubelet and api-server must run with RUST_MIN_STACK=8 MiB. With the
#     default 2 MiB tokio worker stack the kubelet aborted with
#     "thread 'tokio-rt-worker' has overflowed its stack" (exit 139) as soon as
#     sidecar-probe pods restarted containers under 4-way parallel load; :10250
#     went dead, the node went NotReady, and every later spec failed
#     (output.go "failed to get logs" 502s, "no ready, schedulable nodes").
#  2. The workflow must upload the component container logs, even on failure.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
fail=0
for svc in kubelet api-server; do
    grep -qE "^FROM .* AS ${svc}$" services.Dockerfile || { echo "FAIL: no ${svc} target"; fail=1; continue; }
    awk -v t="AS ${svc}" '$0 ~ t"$" {on=1; next} /^FROM /{on=0} on && /^ENV RUST_MIN_STACK=8388608/ {found=1} END{exit !found}' services.Dockerfile \
        || { echo "FAIL: services.Dockerfile ${svc} target lacks ENV RUST_MIN_STACK=8388608"; fail=1; }
done
awk '/^  kubelet:/{on=1; next} /^  [a-z-]+:/{on=0} on && /RUST_MIN_STACK=8388608/{f=1} END{exit !f}' compose.node-conformance.yml \
    || { echo "FAIL: compose.node-conformance.yml kubelet lacks RUST_MIN_STACK=8388608"; fail=1; }
grep -q 'docker logs "kubernetes-rs-nc-' .github/workflows/node-conformance.yml \
    || { echo "FAIL: node-conformance.yml does not collect container logs"; fail=1; }
grep -q 'node-conformance-containers-' .github/workflows/node-conformance.yml \
    || { echo "FAIL: node-conformance.yml does not upload container logs"; fail=1; }
# Both diagnostic steps must run on failure too (if: always()), and the upload
# must read the directory the collect step fills.
step_has_always() {
    awk -v n="$1" '
        /^      - name: / { on = (index($0, n) > 0) }
        on && /^        if: always\(\)/ { f = 1 }
        END { exit !f }' .github/workflows/node-conformance.yml
}
for step in "Collect stack container logs" "Upload container logs"; do
    step_has_always "$step" \
        || { echo "FAIL: node-conformance.yml step '$step' lacks 'if: always()'"; fail=1; }
done
grep -q 'mkdir -p /tmp/node-conformance/containers' .github/workflows/node-conformance.yml \
    && grep -q 'path: /tmp/node-conformance/containers/' .github/workflows/node-conformance.yml \
    || { echo "FAIL: container log upload path does not match the collect directory"; fail=1; }
[ "$fail" -eq 0 ] && echo "PASS: node-conformance stack guards"
exit "$fail"

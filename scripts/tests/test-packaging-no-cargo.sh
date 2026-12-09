#!/usr/bin/env bash
# Guard: the runtime images in services.Dockerfile are PACKAGED from the
# `binaries` stage/context and never run cargo.
#
# Builds the light runtime targets against a STUB `binaries` image (fake
# executables) supplied with --build-context, so no Rust compile happens. If a
# runtime stage still depended on cargo-builder, BuildKit would instantiate it
# and this test would either compile for an hour or fail on the missing stub
# paths. It then asserts the binary is in the image and that the
# org.opencontainers.image.revision label carries the SHA passed in.
#
# Requires: docker (BuildKit). Network for `apt-get` in the runtime stages.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."

SHA=0123456789abcdef0123456789abcdef01234567
TAG=krs-pkg-test-$$
STUB=$TAG-binaries
TARGETS=(scheduler controller-manager kube-proxy dns kubectl)
declare -A BIN=([scheduler]=scheduler [controller-manager]=controller-manager
                [kube-proxy]=kube-proxy [dns]=kubernetes-rs-dns [kubectl]=kubectl)

cleanup() {
  for t in "${TARGETS[@]}"; do docker rmi -f "$TAG-$t" >/dev/null 2>&1 || true; done
  docker rmi -f "$STUB" >/dev/null 2>&1 || true
  rm -rf "$ctx"
}
ctx=$(mktemp -d)
trap cleanup EXIT

for b in api-server kubelet scheduler controller-manager kube-proxy kubernetes-rs-dns kubectl; do
  printf '#!/bin/sh\necho stub %s\n' "$b" > "$ctx/$b"; chmod +x "$ctx/$b"
done
echo '{"gitSha":"'$SHA'"}' > "$ctx/build-info.json"
printf 'FROM scratch\nCOPY . /\n' > "$ctx/Dockerfile"
docker build -q -t "$STUB" "$ctx" >/dev/null

fail=0
for t in "${TARGETS[@]}"; do
  log=$(DOCKER_BUILDKIT=1 docker build --progress=plain \
          -f services.Dockerfile --target "$t" \
          --build-context "binaries=docker-image://$STUB" \
          --build-arg "KUBERNETES_RS_GIT_SHA=$SHA" \
          -t "$TAG-$t" . 2>&1) || { echo "FAIL $t: build failed"; echo "$log" | tail -20; fail=1; continue; }
  if grep -qiE 'cargo (build|clean)|cargo-builder' <<<"$log"; then
    echo "FAIL $t: build touched cargo/cargo-builder"; fail=1; continue
  fi
  out=$(docker run --rm --entrypoint "/app/${BIN[$t]}" "$TAG-$t" 2>&1 || true)
  [ "$out" = "stub ${BIN[$t]}" ] || { echo "FAIL $t: binary missing/wrong ($out)"; fail=1; continue; }
  rev=$(docker image inspect "$TAG-$t" -f '{{ index .Config.Labels "org.opencontainers.image.revision" }}')
  [ "$rev" = "$SHA" ] || { echo "FAIL $t: revision label '$rev' != $SHA"; fail=1; continue; }
  echo "ok   $t: packaged from binaries context, no cargo, revision=$rev"
done
exit $fail

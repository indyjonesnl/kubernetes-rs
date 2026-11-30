#!/bin/bash
# Build the runner image from ci/local-runner/Dockerfile and import it into the
# VM's containerd (k8s.io namespace). No registry needed. Re-run weekly so the
# embedded Actions runner stays new enough to register.
set -euo pipefail
cd "$(dirname "$0")"
MC="${MICROCOMPOSE:-microcompose}"
IMG=kubernetes-rs-arc-runner:local
docker build --pull -t "$IMG" ../local-runner
# k0s ships containerd but no `ctr`; take the binary from Debian's package.
"$MC" exec node -- sudo bash -c 'command -v ctr >/dev/null || { cd /tmp && apt-get download containerd >/dev/null 2>&1 \
  && dpkg -x containerd_*.deb ct && install -m 755 ct/usr/bin/ctr /usr/local/bin/ctr; rm -rf ct containerd_*.deb; }'
docker save "$IMG" | "$MC" exec node -- sudo ctr -a /run/k0s/containerd.sock -n k8s.io images import -

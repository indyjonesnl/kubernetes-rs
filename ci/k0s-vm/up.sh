#!/bin/bash
# Boot the CI VM, wait for k0s, then install ARC + the four scale sets.
# PAT never enters the cloud-init seed: it is piped over ssh into a Secret.
set -euo pipefail
cd "$(dirname "$0")"
MC="${MICROCOMPOSE:-microcompose}"
PAT_FILE="${PAT_FILE:-$HOME/.config/ci-k0s/github-pat}"
GITHUB_URL="${GITHUB_URL:-https://github.com/indyjonesnl/kubernetes-rs}"
CHART=oci://ghcr.io/actions/actions-runner-controller-charts
CHART_VERSION="${CHART_VERSION:-0.14.1}"
KC='export KUBECONFIG=/var/lib/k0s/pki/admin.conf'
g() { "$MC" exec node -- sudo bash -c "$KC; $*"; }

"$MC" ps 2>/dev/null | grep -q " running" || "$MC" up
until "$MC" exec node true 2>/dev/null; do sleep 5; done
"$MC" exec node -- sudo cloud-init status --wait
# The cloud-init seed only carries the values from first boot: push current ones.
for f in values/*.yaml; do
  "$MC" exec node -- sudo tee "/opt/ci-k0s/values/$(basename "$f")" >/dev/null < "$f"
done
g 'grep -q "bootstrap done" /var/log/cloud-init-output.log'

g 'k0s kubectl create ns arc-systems --dry-run=client -o yaml | k0s kubectl apply -f -
   k0s kubectl create ns arc-runners --dry-run=client -o yaml | k0s kubectl apply -f -'
# Secret name matches what the old values files expected.
"$MC" exec node -- sudo bash -c "$KC; k0s kubectl -n arc-runners create secret generic \
  arc-runner-set-gha-rs-github-secret --from-literal=github_token=\"\$(cat)\" \
  --dry-run=client -o yaml | k0s kubectl apply -f -" < "$PAT_FILE"

# sccache MinIO credentials: created once, never overwritten.
g 'k0s kubectl -n arc-runners get secret sccache-minio-creds >/dev/null 2>&1 || \
   k0s kubectl -n arc-runners create secret generic sccache-minio-creds \
     --from-literal=MINIO_ROOT_USER=sccache --from-literal=MINIO_ROOT_PASSWORD="$(openssl rand -hex 24)"'

g "helm upgrade --install arc -n arc-systems --version $CHART_VERSION $CHART/gha-runner-scale-set-controller"
g 'k0s kubectl apply -f /opt/ci-k0s/values/sccache-minio.yaml' || true
for tier in arc-runner-set:large arc-runner-set-small:small arc-runner-set-conformance:conformance arc-runner-set-dind:dind; do
  rel="${tier%%:*}"; v="${tier##*:}"
  g "helm upgrade --install $rel -n arc-runners --version $CHART_VERSION \
     --set githubConfigUrl=$GITHUB_URL --set githubConfigSecret=arc-runner-set-gha-rs-github-secret \
     -f /opt/ci-k0s/values/values-$v.yaml $CHART/gha-runner-scale-set"
done
g 'k0s kubectl get pods -A'

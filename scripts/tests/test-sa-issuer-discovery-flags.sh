#!/usr/bin/env bash
# ServiceAccountIssuerDiscovery wiring. Run with:
#   bash scripts/tests/test-sa-issuer-discovery-flags.sh
# /.well-known/openid-configuration and /openid/v1/jwks are only served when
# the api-server has an issuer and verification keys
# (NewOpenIDMetadataProvider, pkg/serviceaccount/openidmetadata.go). The
# conformance stack (compose.sqlite.yml) must therefore pass kubeadm's trio
# (cmd/kubeadm/app/phases/controlplane/manifests.go: service-account-key-file,
# service-account-signing-key-file, service-account-issuer), otherwise the spec
# "ServiceAccountIssuerDiscovery should support OIDC discovery of service
# account issuer" gets a 404 from the in-cluster discovery fetch.
set -euo pipefail
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)"
f="$REPO_ROOT/compose.sqlite.yml"
fail=0
for flag in service-account-issuer service-account-key-file service-account-signing-key-file service-account-jwks-uri; do
  if grep -q -- "\"--$flag\"" "$f"; then
    echo "PASS: compose.sqlite.yml passes --$flag"
  else
    echo "FAIL: compose.sqlite.yml misses --$flag"
    fail=1
  fi
done
exit "$fail"

#!/usr/bin/env bash
# Download kubeconform + openapi2jsonschema.py at the pinned version, verify
# their sha256, and put them in $1 (default ./.kubeconform-bin).
set -euo pipefail
cd "$(dirname "$0")/../.."
# shellcheck disable=SC1091
. scripts/kubeconform/versions.env
DEST=$(mkdir -p "${1:-.kubeconform-bin}" && cd "${1:-.kubeconform-bin}" && pwd)
base=https://github.com/yannh/kubeconform
tmp=$(mktemp -d)
curl -fsSL "$base/releases/download/$KUBECONFORM_VERSION/kubeconform-linux-amd64.tar.gz" -o "$tmp/kc.tgz"
echo "$KUBECONFORM_SHA256_LINUX_AMD64  $tmp/kc.tgz" | sha256sum -c -
tar -xzf "$tmp/kc.tgz" -C "$DEST" kubeconform
curl -fsSL "https://raw.githubusercontent.com/yannh/kubeconform/$KUBECONFORM_VERSION/scripts/openapi2jsonschema.py" -o "$DEST/openapi2jsonschema.py"
echo "$OPENAPI2JSONSCHEMA_SHA256  $DEST/openapi2jsonschema.py" | sha256sum -c -
rm -rf "$tmp"
echo "installed to $DEST"

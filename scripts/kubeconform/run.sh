#!/usr/bin/env bash
# Validate Kubernetes manifests with kubeconform against schemas taken from the
# latest PUBLISHED kubernetes-rs image. No cargo build: the image is pulled,
# started, and asked for what it serves.
#
#   1. start the image (plain HTTP, default AlwaysAllow on a local port)
#   2. apply every CustomResourceDefinition found in the validated manifests
#   3. export the CRDs back from the image  -> JSON schemas (openapi2jsonschema.py)
#   4. export /openapi/v2 from the image     -> JSON schemas (openapi2kubeconform.py)
#   5. kubeconform, two passes:
#        A. upstream v$K8S_SCHEMA_VERSION schemas (yannh/kubernetes-json-schema) + image CRDs
#        B. the image's own served schemas (core + CRDs)
#   6. negative fixtures (tests/kubeconform/invalid) must be REJECTED by both passes
#
# Env: IMAGE (override image/tag), KUBECONFORM (binary), KEEP=1 (leave container),
#      WORK (scratch dir), PORT.
set -euo pipefail
cd "$(dirname "$0")/../.."
# shellcheck disable=SC1091
. scripts/kubeconform/versions.env

BIN=${BIN:-$PWD/.kubeconform-bin}   # from install-tools.sh
KUBECONFORM=${KUBECONFORM:-$BIN/kubeconform}
OPENAPI2JSONSCHEMA=${OPENAPI2JSONSCHEMA:-$BIN/openapi2jsonschema.py}
PORT=${PORT:-16443}
WORK=${WORK:-$(mktemp -d)}
NAME=kubeconform-krs-$$

# Manifests that must validate. Dirs are walked recursively.
TARGETS=(examples deploy/addons deploy/calico manifests tests/kubeconform/valid)

cleanup() { [ "${KEEP:-0}" = 1 ] || docker rm -f "$NAME" >/dev/null 2>&1 || true; }
trap cleanup EXIT

echo "::group::start $IMAGE"
docker pull -q "$IMAGE"
# Identity of what is under test: the schema source is whatever this tag points
# to right now (:musl is a moving alias by design here: the point of this job is
# "latest published image"), so log the exact digest and source commit.
echo "image=$IMAGE digest=$(docker image inspect "$IMAGE" -f '{{ index .RepoDigests 0 }}')" \
  "revision=$(docker image inspect "$IMAGE" -f '{{ index .Config.Labels "org.opencontainers.image.revision" }}')"
docker run -d --name "$NAME" -p "127.0.0.1:$PORT:6443" "$IMAGE" \
  --disable-proxy --bind-address 0.0.0.0:6443 >/dev/null
# The image generates its PKI and admin.conf next to its data. One published
# before it did so serves plain HTTP and has neither.
WORKDIR=$(docker image inspect "$IMAGE" -f '{{ .Config.WorkingDir }}')
KC=
for _ in $(seq 1 60); do
  if docker cp "$NAME:${WORKDIR%/}/data/pki/admin.conf" "$WORK/admin.conf" 2>/dev/null; then
    KC="kubectl --kubeconfig=$WORK/admin.conf --server=https://127.0.0.1:$PORT"
  elif [ "$(curl -s -m2 "http://127.0.0.1:$PORT/readyz" || true)" = ok ]; then
    KC="kubectl --kubeconfig=/dev/null --server=http://127.0.0.1:$PORT"
  fi
  [ -n "$KC" ] && [ "$($KC get --raw /readyz 2>/dev/null || true)" = ok ] && break
  sleep 1
done
[ -n "$KC" ] && [ "$($KC get --raw /readyz)" = ok ] || { docker logs "$NAME" | tail -30; echo "image never became ready"; exit 1; }
$KC get --raw /version; echo
echo "::endgroup::"

echo "::group::apply CRDs"
python3 -I - "$WORK/crds.yaml" "${TARGETS[@]}" <<'PY'
import sys, pathlib, yaml
out, roots = sys.argv[1], sys.argv[2:]
docs = []
for root in roots:
    for p in sorted(pathlib.Path(root).rglob("*.y*ml")):
        if p.suffix not in (".yaml", ".yml"):
            continue
        try:
            for d in yaml.safe_load_all(p.read_text()):
                if isinstance(d, dict) and d.get("kind") == "CustomResourceDefinition":
                    docs.append(d)
        except yaml.YAMLError:
            pass
yaml.safe_dump_all(docs, open(out, "w"))
print(f"{len(docs)} CRDs found")
PY
if [ -s "$WORK/crds.yaml" ]; then
  $KC apply --validate=false -f "$WORK/crds.yaml"
  # CRDs become served asynchronously (Established condition).
  $KC wait --for=condition=Established --timeout=60s customresourcedefinitions --all
fi
echo "::endgroup::"

echo "::group::export schemas from the image"
mkdir -p "$WORK/crd-schemas" "$WORK/core-schemas"
$KC get customresourcedefinitions -o yaml > "$WORK/served-crds.yaml"
(cd "$WORK/crd-schemas" && FILENAME_FORMAT='{fullgroup}_{kind}_{version}' \
  python3 -I "$OPENAPI2JSONSCHEMA" "$WORK/served-crds.yaml")
$KC get --raw /openapi/v2 > "$WORK/openapi-v2.json"
python3 -I scripts/kubeconform/openapi2kubeconform.py "$WORK/openapi-v2.json" "$WORK/core-schemas"
echo "::endgroup::"

CORE_LOCS=(
  -schema-location "$WORK/core-schemas/core/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json"
  -schema-location "$WORK/core-schemas/groups/{{.Group}}_{{.ResourceKind}}_{{.ResourceAPIVersion}}.json"
)

# Files to validate (kubeconform walks dirs itself and takes only *.yaml/.yml/.json).
# KubeletConfiguration is a component config file, not an API kind.
# Files with @PLACEHOLDER@ are rendered by bootstrap scripts before use (@X@, %{X}%).
COMMON=(-strict -summary -output text -skip KubeletConfiguration
  -ignore-filename-pattern '(manifests/control-plane/kube-controller-manager|deploy/addons/coredns)\.yaml$')
# Community CRD schemas for third-party kinds (MetalLB, VPA, snapshot.storage, ...).
CRD_CATALOG='https://raw.githubusercontent.com/datreeio/CRDs-catalog/main/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json'
fail=0

echo "::group::pass A — upstream v$K8S_SCHEMA_VERSION schemas + image CRDs"
"$KUBECONFORM" "${COMMON[@]}" -kubernetes-version "$K8S_SCHEMA_VERSION" \
  -schema-location default \
  -schema-location "$WORK/core-schemas/groups/{{.Group}}_{{.ResourceKind}}_{{.ResourceAPIVersion}}.json" \
  -schema-location "$CRD_CATALOG" \
  -schema-location "$WORK/crd-schemas/{{.Group}}_{{.ResourceKind}}_{{.ResourceAPIVersion}}.json" \
  "${TARGETS[@]}" || fail=1
echo "::endgroup::"

echo "::group::pass B — schemas served by the image"
"$KUBECONFORM" "${COMMON[@]}" \
  "${CORE_LOCS[@]}" \
  -schema-location "$CRD_CATALOG" \
  -schema-location "$WORK/crd-schemas/{{.Group}}_{{.ResourceKind}}_{{.ResourceAPIVersion}}.json" \
  "${TARGETS[@]}" || fail=1
echo "::endgroup::"

echo "::group::negative fixtures must be rejected"
for pass in A B; do
  for f in tests/kubeconform/invalid/*.yaml; do
    if [ "$pass" = A ]; then
      locs=(-kubernetes-version "$K8S_SCHEMA_VERSION" -schema-location default)
    else
      locs=("${CORE_LOCS[@]}")
    fi
    out=$("$KUBECONFORM" -strict -output text "${locs[@]}" \
         -schema-location "$WORK/crd-schemas/{{.Group}}_{{.ResourceKind}}_{{.ResourceAPIVersion}}.json" \
         "$f" 2>&1) && rc=0 || rc=$?
    if [ "$rc" = 0 ]; then
      echo "FAIL pass $pass: $f was accepted but is invalid"; fail=1
    elif grep -q "could not find schema" <<<"$out"; then
      echo "FAIL pass $pass: $f rejected only for a MISSING schema (test proves nothing)"; echo "$out"; fail=1
    else
      echo "ok   pass $pass: $f rejected: $(head -1 <<<"$out" | cut -c1-140)"
    fi
  done
done
echo "::endgroup::"

exit $fail

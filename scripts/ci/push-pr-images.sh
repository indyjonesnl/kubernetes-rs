#!/usr/bin/env bash
# Build the conformance-stack images of a pull request head and push them to
# GHCR as pr-<number>-<full head sha> (linux/amd64). Used by pr-images.yml only.
#
# env: PR_NUMBER, HEAD_SHA (the checked-out PR head), IMAGE_PREFIX
#
# Same two steps as publish-images.yml: compile the `binaries` target once, then
# package the runtime images from its digest. The differences are deliberate:
#   * every ref that will be pushed goes through pr-image-tag.sh guard first; for
#     bake that is the RESOLVED plan (--print), not the arguments we passed;
#   * main's binaries-buildcache is read, never written (no --cache-to), so PR
#     content cannot end up in main's builds;
#   * every image carries a pull-request label. It makes the manifest digest
#     differ from any image main publishes for the same commit, so the cleanup
#     can never delete a manifest that one of main's multi-arch indexes uses.
#
# A tag that already exists is reused, not overwritten: moving it would leave an
# untagged version behind, which the cleanup deliberately never touches.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."

: "${PR_NUMBER:?}" "${HEAD_SHA:?}" "${IMAGE_PREFIX:?}"
ARCH=amd64
TAGS=scripts/ci/pr-image-tag.sh
PR_LABEL=io.kubernetes-rs.pull-request

tag=$(bash "$TAGS" tag "$PR_NUMBER" "$HEAD_SHA")
bin_tag=$(bash "$TAGS" tag "$PR_NUMBER" "$HEAD_SHA" "$ARCH")

checked_out=$(git rev-parse HEAD)
if [ "$checked_out" != "$HEAD_SHA" ]; then
  echo "::error::checked out $checked_out, not the PR head $HEAD_SHA" >&2
  exit 1
fi

# One plain manifest per tag: attestations would add untagged child versions.
export BUILDX_NO_DEFAULT_ATTESTATIONS=1
export KUBERNETES_RS_GIT_SHA="$HEAD_SHA"
# Never let compose.ghcr.yml fall back to its default tag (main).
export KUBERNETES_RS_IMAGE_TAG="$tag"

# guard_refs <ref>... : each ref is <IMAGE_PREFIX>/<package>:<allowed PR tag>.
guard_refs() {
  local ref rest
  [ "$#" -gt 0 ] || { echo "::error::nothing to push: no image refs" >&2; return 1; }
  for ref in "$@"; do
    rest="${ref#"$IMAGE_PREFIX"/}"
    if [ "$rest" = "$ref" ] || [ "${rest%%:*}" = "$rest" ]; then
      echo "::error::refusing to push '$ref': not a tagged image under $IMAGE_PREFIX" >&2
      return 1
    fi
    bash "$TAGS" guard "${rest#*:}" || return 1
  done
}

published_digest() { # ref -> digest, empty when the tag does not exist
  docker buildx imagetools inspect "$1" --format '{{.Manifest.Digest}}' </dev/null 2>/dev/null || true
}

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

bin_ref="$IMAGE_PREFIX/binaries:$bin_tag"
guard_refs "$bin_ref"
digest=$(published_digest "$bin_ref")
if [ -n "$digest" ]; then
  echo "::notice::$bin_ref already published ($digest); reusing it"
else
  docker buildx build \
    -f services.Dockerfile --target binaries \
    --platform "linux/$ARCH" \
    --build-arg USE_SCCACHE=0 \
    --build-arg "KUBERNETES_RS_GIT_SHA=$HEAD_SHA" \
    --label "$PR_LABEL=$PR_NUMBER" \
    --cache-from "type=registry,ref=$IMAGE_PREFIX/binaries-buildcache:$ARCH" \
    --tag "$bin_ref" --push \
    --metadata-file "$work/binaries.json" .
  digest=$(jq -er '."containerimage.digest"' "$work/binaries.json")
fi

targets=()
sets=(--set "*.platform=linux/$ARCH" --set "*.output=type=image,push=true")
while IFS= read -r svc; do
  [ "$svc" != binaries ] || continue
  ref="$IMAGE_PREFIX/$svc:$tag"
  if [ -n "$(published_digest "$ref")" ]; then
    echo "::notice::$ref already published; reusing it"
    continue
  fi
  targets+=("$svc")
  sets+=(--set "$svc.tags=$ref")
  sets+=(--set "$svc.labels.org.opencontainers.image.revision=$HEAD_SHA")
  sets+=(--set "$svc.labels.org.opencontainers.image.source=https://github.com/${GITHUB_REPOSITORY:-indyjonesnl/kubernetes-rs}")
  sets+=(--set "$svc.labels.$PR_LABEL=$PR_NUMBER")
  case "$svc" in
    rhino|containerd) ;; # not built from the workspace binaries
    *) sets+=(--set "$svc.contexts.binaries=docker-image://$IMAGE_PREFIX/binaries@$digest") ;;
  esac
done < <(bash "$TAGS" packages)

if [ "${#targets[@]}" -gt 0 ]; then
  bake=(docker buildx bake -f compose.sqlite.yml -f compose.ghcr.yml "${sets[@]}")
  "${bake[@]}" --print "${targets[@]}" > "$work/plan.json"
  if jq -e '[.target[] | select((.["cache-to"] // []) | length > 0)] | length > 0' "$work/plan.json" >/dev/null; then
    echo "::error::the bake plan of a PR build writes a build cache" >&2
    exit 1
  fi
  # An untagged target would be pushed without passing the guard: require a tag.
  jq -er '.target[] | if ((.tags // []) | length) == 0 then error("bake target without a tag") else .tags[] end' \
    "$work/plan.json" > "$work/refs"
  mapfile -t refs < "$work/refs"
  guard_refs "${refs[@]}"
  "${bake[@]}" "${targets[@]}"
fi

if [ -n "${GITHUB_OUTPUT:-}" ]; then echo "tag=$tag" >> "$GITHUB_OUTPUT"; fi
echo "published $IMAGE_PREFIX/*:$tag"

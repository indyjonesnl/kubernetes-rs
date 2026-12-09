#!/usr/bin/env bash
# Verify that local (already pulled) images were built from the expected commit.
#
#   verify-image-revision.sh <expected-git-sha> <image> [<image>...]
#
# Reads the org.opencontainers.image.revision label of each image and fails,
# with an actionable message, when it is missing or different. The label is set
# by services.Dockerfile (ARG KUBERNETES_RS_GIT_SHA) and, for every published
# image, by publish-images.yml (`bake --set '*.labels...'`).
#
# <expected-git-sha> may be the full 40-char SHA or a prefix of at least 7
# chars (a local build stamps a short SHA).
set -euo pipefail

if [ "$#" -lt 2 ]; then
  echo "usage: $0 <expected-git-sha> <image>..." >&2
  exit 2
fi
expected=$1; shift
if [ "${#expected}" -lt 7 ]; then
  echo "::error::expected sha '$expected' is too short to verify against" >&2
  exit 2
fi

fail=0
for img in "$@"; do
  rev=$(docker image inspect "$img" -f '{{ index .Config.Labels "org.opencontainers.image.revision" }}' 2>/dev/null || true)
  id=$(docker image inspect "$img" -f '{{ if .RepoDigests }}{{ index .RepoDigests 0 }}{{ else }}no-repo-digest{{ end }}' 2>/dev/null) || id=unknown
  if [ -z "$rev" ]; then
    echo "::error::$img has no org.opencontainers.image.revision label; cannot prove it was built from $expected" >&2
    fail=1
  elif [ "${rev#"$expected"}" = "$rev" ] && [ "${expected#"$rev"}" = "$expected" ]; then
    echo "::error::$img was built from $rev, expected $expected (digest $id)" >&2
    fail=1
  else
    echo "verified: $img revision=$rev digest=$id"
  fi
done
exit $fail

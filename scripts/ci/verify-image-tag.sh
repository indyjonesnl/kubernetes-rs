#!/usr/bin/env bash
# Verify that pulled images were built from the commit their tag names.
#
#   verify-image-tag.sh <tag> <image> [<image>...]
#
# sha-<sha>             published from main (publish-images.yml)
# pr-<number>-<sha>     published from a pull request head (pr-images.yml)
# anything else         a moving tag: it names no commit, so only warn
#
# The check itself is verify-image-revision.sh; this maps a tag to its commit.
set -euo pipefail
if [ "$#" -lt 2 ]; then
  echo "usage: $0 <tag> <image>..." >&2
  exit 2
fi
tag=$1; shift

case "$tag" in
  sha-*) sha="${tag#sha-}" ;;
  pr-*)
    if [[ ! "$tag" =~ ^pr-[0-9]+-([0-9a-f]{40})$ ]]; then
      echo "::error::'$tag' is not a PR image tag (pr-<number>-<full head sha>)" >&2
      exit 1
    fi
    sha="${BASH_REMATCH[1]}"
    ;;
  *)
    echo "::warning::image-tag=$tag is a MOVING tag: it does not identify the commit under test. Use sha-<full-sha>."
    exit 0
    ;;
esac

bash "$(dirname "${BASH_SOURCE[0]}")/verify-image-revision.sh" "$sha" "$@"
if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  {
    echo "### Artifact identity"
    echo "Expected commit: \`$sha\`"
    for i in "$@"; do
      echo "- \`$i\` -> \`$(docker image inspect "$i" -f '{{ if .RepoDigests }}{{ index .RepoDigests 0 }}{{ else }}no-repo-digest{{ end }}')\`"
    done
  } >> "$GITHUB_STEP_SUMMARY"
fi

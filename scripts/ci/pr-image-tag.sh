#!/usr/bin/env bash
# The one place that computes, and the one guard that allows, the tag of an
# image built from a pull request (#5386).
#
#   pr-image-tag.sh tag <pr-number> <full-head-sha> [amd64|arm64]
#       print pr-<number>-<sha>[-<arch>]
#   pr-image-tag.sh guard <tag>...
#       exit 1 unless EVERY tag has that form
#   pr-image-tag.sh packages
#       print the GHCR packages PR images are pushed to, one per line
#
# `main` and `latest` are aliases of reviewed code, and `sha-<sha>` is the
# write-once identity of a commit on main. A PR head can become a commit on main
# later, so a PR image must never occupy any of those tags.
#
# No upstream Kubernetes equivalent (kubernetes-rs-only CI concern).
set -euo pipefail

TAG_RE='^pr-[0-9]+-[0-9a-f]{40}(-(amd64|arm64))?$'

guard() {
  local tag fail=0
  [ "$#" -gt 0 ] || { echo "::error::no image tag given to the PR tag guard" >&2; return 1; }
  for tag in "$@"; do
    if [[ ! "$tag" =~ $TAG_RE ]]; then
      echo "::error::refusing image tag '$tag': a PR image may only be tagged pr-<number>-<full head sha>[-<arch>]" >&2
      fail=1
    fi
  done
  return "$fail"
}

cmd="${1:-}"; [ "$#" -eq 0 ] || shift
case "$cmd" in
  tag)
    if [ "$#" -lt 2 ] || [ "$#" -gt 3 ]; then
      echo "usage: $0 tag <pr-number> <full-head-sha> [amd64|arm64]" >&2
      exit 2
    fi
    tag="pr-$1-$2${3:+-$3}"
    guard "$tag"
    echo "$tag"
    ;;
  guard) guard "$@" ;;
  packages)
    printf '%s\n' binaries rhino api-server scheduler controller-manager containerd kubelet kube-proxy
    ;;
  *) echo "usage: $0 tag|guard|packages ..." >&2; exit 2 ;;
esac

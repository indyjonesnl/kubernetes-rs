#!/usr/bin/env bash
# Delete the GHCR package versions that belong to one closed pull request.
#
#   cleanup-pr-images.sh select <pr-number> < versions.json
#       print "<id> <tags>" of each deletable version. Pure: no network.
#   cleanup-pr-images.sh run <pr-number>
#       list the versions of every PR image package and delete the selected ones.
#       env: GH_TOKEN, OWNER. DRY_RUN=1 only prints them.
#
# A version is deletable only when it has at least one tag and ALL its tags are
# pr-<this number>-<full sha>[-<arch>]. A version with any other tag stays, and
# so does every untagged one: untagged versions can be the per-arch children of
# main's multi-arch manifests.
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

usage() { echo "usage: $0 select|run <pr-number>" >&2; exit 2; }
[ "$#" -eq 2 ] || usage
cmd=$1 pr=$2
# The number goes into a regex and decides what is deleted: digits only.
[[ "$pr" =~ ^[1-9][0-9]*$ ]] || { echo "::error::'$pr' is not a PR number" >&2; exit 2; }

# `gh api --paginate` may print one array per page, hence `inputs[]`.
select_versions() {
  jq -rn --arg re "^pr-$pr-[0-9a-f]{40}(-(amd64|arm64))?$" '
    inputs[]
    | (.metadata.container.tags // []) as $tags
    | select(($tags | length) > 0 and ($tags | all(test($re))))
    | "\(.id) \($tags | join(","))"'
}

case "$cmd" in
  select) select_versions ;;
  run)
    : "${OWNER:?}"
    work=$(mktemp -d); trap 'rm -rf "$work"' EXIT
    fail=0
    while IFS= read -r pkg; do
      base="/users/$OWNER/packages/container/kubernetes-rs%2F$pkg/versions"
      # Complete listing first: deleting while paging would shift the pages.
      if ! gh api --paginate "$base?per_page=100" > "$work/versions.json"; then
        echo "::error::could not list the versions of $pkg" >&2
        fail=1; continue
      fi
      select_versions < "$work/versions.json" > "$work/selected"
      while read -r id tags; do
        if [ "${DRY_RUN:-}" = 1 ]; then
          echo "would delete $pkg version $id ($tags)"
        elif gh api --method DELETE "$base/$id" </dev/null; then
          echo "deleted $pkg version $id ($tags)"
        else
          echo "::error::could not delete $pkg version $id ($tags)" >&2
          fail=1
        fi
      done < "$work/selected"
    done < <(bash "$here/pr-image-tag.sh" packages)
    exit "$fail"
    ;;
  *) usage ;;
esac

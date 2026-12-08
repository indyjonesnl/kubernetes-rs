#!/usr/bin/env bash
# Record a PR review as a comment on the PR, in a form scripts/pr-review-state.sh
# can read back. See docs/PR_REVIEW.md ("Every review becomes a PR comment").
#
# The review itself lives in a ChatGPT thread behind the pr-reviewer MCP, which
# does not survive a machine shutdown. A PR comment does. Post every review
# (and every re-review) the moment get_review returns it.
#
# Usage:
#   bash scripts/pr-review-comment.sh <pr> <reviewed-head-sha> \
#        <MERGEABLE|NOT_MERGEABLE> <job-id> <review-body-file>
#
# The ChatGPT thread URL is NEVER written to GitHub: the repository is public
# and the thread lives in the owner's private ChatGPT account. The script
# refuses a body that contains one.
#
# <reviewed-head-sha> is the head the reviewer says it reviewed (the review text
# names it), not necessarily the PR's current head. If they differ the comment
# is still posted, marked stale, and the script says so: a stale MERGEABLE does
# not authorise a merge (see pr-review-state.sh).
set -euo pipefail

repo="${PR_REVIEW_REPO:-indyjonesnl/kubernetes-rs}"

if [ "$#" -ne 5 ]; then
  sed -n '2,/^set -euo/p' "$0" | sed '$d' | sed 's/^# \{0,1\}//' >&2
  exit 2
fi
pr="$1" head="$2" verdict="$3" job="$4" body_file="$5"

case "$pr" in '' | *[!0-9]*) echo "pr must be a number: $pr" >&2; exit 2 ;; esac
case "$verdict" in
  MERGEABLE | NOT_MERGEABLE) ;;
  *) echo "verdict must be MERGEABLE or NOT_MERGEABLE: $verdict" >&2; exit 2 ;;
esac
if ! printf '%s' "$head" | grep -Eq '^[0-9a-f]{40}$'; then
  echo "reviewed-head-sha must be the full 40-hex sha: $head" >&2
  exit 2
fi
case "$job" in *[!0-9a-f]* | '') echo "job id must be the hex job id: $job" >&2; exit 2 ;; esac
[ -s "$body_file" ] || { echo "review body file is empty or missing: $body_file" >&2; exit 2; }

# Private ChatGPT thread/project links must not reach a public comment.
if grep -Eq 'chatgpt\.com/(g|c|share)/' "$body_file"; then
  echo "refusing: the review body contains a ChatGPT thread URL; remove it first" >&2
  exit 2
fi

current="$(gh api "repos/$repo/pulls/$pr" --jq .head.sha)"
if [ "$current" = "$head" ]; then
  note="current head"
else
  note="STALE: PR head is now ${current:0:9}"
  echo "warning: review is of ${head:0:9} but the PR head is ${current:0:9}; posting marked stale" >&2
fi

comment="$(mktemp)"
trap 'rm -f "$comment"' EXIT
{
  echo "<!-- pr-review:v1 head=$head verdict=$verdict job=$job -->"
  echo "**ChatGPT review** (pr-reviewer MCP) of \`${head:0:9}\` (${note}): **${verdict/_/ }**"
  echo
  echo "<details><summary>Full review</summary>"
  echo
  # The reviewer's citation links carry a tracking parameter; drop it.
  sed 's/?utm_source=chatgpt\.com//g' "$body_file"
  echo
  echo "</details>"
} >"$comment"

gh pr comment "$pr" --repo "$repo" --body-file "$comment"

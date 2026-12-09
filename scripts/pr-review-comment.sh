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
# pr-reviewer job ids are 12 lowercase hex characters.
if ! printf '%s' "$job" | grep -Eq '^[0-9a-f]{12}$'; then
  echo "job id must be the 12-hex job id: $job" >&2
  exit 2
fi
[ -s "$body_file" ] || { echo "review body file is empty or missing: $body_file" >&2; exit 2; }

# The reviewer's citation links carry a tracking parameter; drop it (either
# position), then refuse ANY remaining mention of the chatgpt.com domain
# (any path, any case, with or without www): the repository is public and the
# thread lives in the owner's private ChatGPT account. A review body is public
# text: also check it for credentials, tokens and private URLs before posting.
cleaned="$(mktemp)"
comment="$(mktemp)"
trap 'rm -f "$cleaned" "$comment"' EXIT
sed -E 's/[?&]utm_source=chatgpt\.com//g' "$body_file" >"$cleaned"
if grep -Eiq '(^|[^[:alnum:].-])([[:alnum:]-]+\.)*chatgpt\.com([/:?#]|[^[:alnum:].-]|$)' "$cleaned"; then
  echo "refusing: the review body mentions chatgpt.com; remove it first" >&2
  exit 2
fi

pull="$(gh api "repos/$repo/pulls/$pr")"
if [ "$(jq -r .state <<<"$pull")" != "open" ]; then
  echo "refusing: PR #$pr is not open; no review record is posted to a closed or merged PR" >&2
  exit 2
fi
current="$(jq -r .head.sha <<<"$pull")"
if [ "$current" = "$head" ]; then
  note="current head"
else
  note="STALE: PR head is now ${current:0:9}"
  echo "warning: review is of ${head:0:9} but the PR head is ${current:0:9}; posting marked stale" >&2
fi

{
  echo "<!-- pr-review:v1 head=$head verdict=$verdict job=$job -->"
  echo "**ChatGPT review** (pr-reviewer MCP) of \`${head:0:9}\` (${note}): **${verdict/_/ }**"
  echo
  echo "<details><summary>Full review</summary>"
  echo
  cat "$cleaned"
  echo
  echo "</details>"
} >"$comment"

gh pr comment "$pr" --repo "$repo" --body-file "$comment"

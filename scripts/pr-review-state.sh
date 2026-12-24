#!/usr/bin/env bash
# Rebuild a PR's review state from GitHub alone and say what to do next.
# See docs/PR_REVIEW.md ("Resuming after a reset"). Read-only: it never
# comments, pushes or merges.
#
# Usage: bash scripts/pr-review-state.sh <pr> [<pr> ...]
#
# Prints one block per PR: head, base, merge state, CI, the latest recorded
# review (from the `<!-- pr-review:v1 ... -->` marker comments written by
# scripts/pr-review-comment.sh) and the next step. Exit status is 0 when every
# PR given is READY TO MERGE, 1 otherwise. A merged or closed PR has nothing left
# to merge, so it is not READY TO MERGE and counts towards exit 1. A usage error
# exits 2; a failed GitHub API call aborts the script with a non-zero status.
set -euo pipefail

repo="${PR_REVIEW_REPO:-indyjonesnl/kubernetes-rs}"
# Only review markers written by this account count: the repository is public and
# anyone can comment. pr-review-comment.sh posts through the owner's gh login.
trusted="${PR_REVIEW_TRUSTED_LOGIN:-indyjonesnl}"
[ "$#" -ge 1 ] || { sed -n '2,/^set -euo/p' "$0" | sed '$d' | sed 's/^# \{0,1\}//' >&2; exit 2; }

all_ready=0
for pr in "$@"; do
  case "$pr" in '' | *[!0-9]*) echo "pr must be a number: $pr" >&2; exit 2 ;; esac

  # REST, not GraphQL: `gh pr view` times out intermittently on this repo.
  info="$(gh api "repos/$repo/pulls/$pr")"
  state="$(jq -r .state <<<"$info")"
  merged="$(jq -r .merged <<<"$info")"
  head="$(jq -r .head.sha <<<"$info")"
  base="$(jq -r .base.ref <<<"$info")"
  mstate="$(jq -r '.mergeable_state // "unknown"' <<<"$info")"
  title="$(jq -r .title <<<"$info")"

  echo "== #$pr $title"
  if [ "$merged" = "true" ]; then echo "   MERGED"; echo; all_ready=1; continue; fi
  if [ "$state" != "open" ]; then echo "   $state (not merged)"; echo; all_ready=1; continue; fi

  # CI on the exact head: every check run (all pages) and the combined commit
  # status must be green. A missing/pending/failed/errored one is "not ready".
  checks="$(gh api --paginate "repos/$repo/commits/$head/check-runs?per_page=100" \
    --jq '.check_runs[] | {n: .name, c: (.conclusion // .status)}' | jq -s '.')"
  failing="$(jq -r '[.[] | select(.c != "success" and .c != "skipped" and .c != "neutral")] | map("\(.n):\(.c)") | join(", ")' <<<"$checks")"
  total="$(jq 'length' <<<"$checks")"
  cstatus="$(gh api "repos/$repo/commits/$head/status")"
  cs_state="$(jq -r .state <<<"$cstatus")"
  cs_total="$(jq -r .total_count <<<"$cstatus")"
  if [ "$cs_total" != "0" ] && [ "$cs_state" != "success" ]; then
    failing="${failing:+$failing, }commit-status:$cs_state"
  fi

  # Latest review record: the last COMMENT by the trusted account that contains
  # the literal prefix `<!-- pr-review:v1`, selected by that prefix alone (no
  # structural parsing, so a malformed marker cannot be skipped) with comment
  # boundaries preserved (one JSON string per comment). That comment is
  # authoritative; its first line must then be exactly the strict marker that
  # pr-review-comment.sh writes. Anything else is an INVALID record: it never
  # falls back to an older valid one. Only the trusted account counts (the
  # repository is public, anyone can comment).
  last="$(gh api --paginate "repos/$repo/issues/$pr/comments?per_page=100" \
    --jq ".[] | select(.user.login == \"$trusted\") | select(.body | contains(\"<!-- pr-review:v1\")) | .body | @json" \
    | tail -n 1)"
  marker="" r_head="" r_verdict="" invalid=""
  if [ -n "$last" ]; then
    first_line="$(jq -r . <<<"$last" | head -n 1 | tr -d '\r')"
    if grep -Eq '^<!-- pr-review:v1 head=[0-9a-f]{40} verdict=(MERGEABLE|NOT_MERGEABLE) job=[0-9a-f]{12} -->$' <<<"$first_line"; then
      marker="$first_line"
      r_head="$(sed -n 's/.* head=\([0-9a-f]\{40\}\) .*/\1/p' <<<"$marker")"
      r_verdict="$(sed -n 's/.* verdict=\(MERGEABLE\|NOT_MERGEABLE\) .*/\1/p' <<<"$marker")"
    else
      invalid="$first_line"
    fi
  fi

  echo "   head $head  base $base  mergeable_state $mstate"
  echo "   CI: $total checks; failing/pending: ${failing:-none}"
  if [ -n "$invalid" ]; then
    echo "   review: INVALID latest record"
  elif [ -z "$marker" ]; then
    echo "   review: none recorded"
  else
    cur="stale (reviewed ${r_head:0:9})"
    [ "$r_head" = "$head" ] && cur="current"
    echo "   review: $r_verdict, $cur"
  fi

  # Next step, in the order docs/PR_REVIEW.md prescribes.
  if [ "$base" != "main" ]; then
    next="stacked on '$base': merge the parent PR first, then retarget to main and rebase"
  elif [ "$mstate" = "dirty" ]; then
    next="REBASE: merge conflicts with main"
  elif [ -n "$failing" ] || [ "$total" = "0" ]; then
    next="CI not green on this head: fix or wait (failing/pending: ${failing:-no checks yet})"
  elif [ -n "$invalid" ]; then
    next="INVALID latest review record (malformed marker or verdict): request a new review"
  elif [ -z "$marker" ] || [ "$r_head" != "$head" ]; then
    next="REQUEST REVIEW of ${head:0:9} (none recorded for this head)"
  elif [ "$r_verdict" = "NOT_MERGEABLE" ]; then
    next="FIX FINDINGS in the latest review comment, push, then re-request review"
  elif [ "$r_verdict" != "MERGEABLE" ]; then
    next="INVALID review record (verdict '${r_verdict:-none}'): request a new review"
  elif [ "$mstate" != "clean" ]; then
    # Only exactly "clean" authorises a merge; "unstable" is usually the moment
    # the last check finishes: wait and re-run.
    next="mergeable_state is '$mstate', not 'clean': wait for GitHub to compute it, then re-run"
  else
    next="READY TO MERGE: gh pr merge $pr --repo $repo --merge --match-head-commit $head"
    echo "   next: $next"
    echo
    continue
  fi
  all_ready=1
  echo "   next: $next"
  echo
done
exit "$all_ready"

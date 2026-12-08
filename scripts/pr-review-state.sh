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
# PR given is READY TO MERGE, 1 otherwise.
set -euo pipefail

repo="${PR_REVIEW_REPO:-indyjonesnl/kubernetes-rs}"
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
  if [ "$merged" = "true" ]; then echo "   MERGED"; echo; continue; fi
  if [ "$state" != "open" ]; then echo "   $state (not merged)"; echo; all_ready=1; continue; fi

  # CI on the exact head: every check run and commit status must be green.
  checks="$(gh api "repos/$repo/commits/$head/check-runs?per_page=100" \
    --jq '[.check_runs[] | {n: .name, c: (.conclusion // .status)}]')"
  failing="$(jq -r '[.[] | select(.c != "success" and .c != "skipped" and .c != "neutral")] | map("\(.n):\(.c)") | join(", ")' <<<"$checks")"
  total="$(jq 'length' <<<"$checks")"

  # Latest recorded review marker (comments are oldest-first).
  marker="$(gh api --paginate "repos/$repo/issues/$pr/comments?per_page=100" \
    --jq '.[] | .body' | grep -o '<!-- pr-review:v1 [^>]*-->' | tail -n 1 || true)"
  r_head="" r_verdict="" r_thread=""
  if [ -n "$marker" ]; then
    r_head="$(sed -n 's/.*head=\([0-9a-f]*\).*/\1/p' <<<"$marker")"
    r_verdict="$(sed -n 's/.*verdict=\([A-Z_]*\).*/\1/p' <<<"$marker")"
    r_thread="$(sed -n 's/.*thread=\([^ ]*\).*/\1/p' <<<"$marker")"
  fi

  echo "   head $head  base $base  mergeable_state $mstate"
  echo "   CI: $total checks; failing/pending: ${failing:-none}"
  if [ -z "$marker" ]; then
    echo "   review: none recorded"
  else
    cur="stale (reviewed ${r_head:0:9})"
    [ "$r_head" = "$head" ] && cur="current"
    echo "   review: $r_verdict, $cur, thread $r_thread"
  fi

  # Next step, in the order docs/PR_REVIEW.md prescribes.
  if [ "$base" != "main" ]; then
    next="stacked on '$base': merge the parent PR first, then retarget to main and rebase"
  elif [ "$mstate" = "dirty" ]; then
    next="REBASE: merge conflicts with main"
  elif [ -n "$failing" ] || [ "$total" = "0" ]; then
    next="CI not green on this head: fix or wait (failing/pending: ${failing:-no checks yet})"
  elif [ -z "$marker" ] || [ "$r_head" != "$head" ]; then
    next="REQUEST REVIEW of ${head:0:9} (none recorded for this head)"
  elif [ "$r_verdict" = "NOT_MERGEABLE" ]; then
    next="FIX FINDINGS in the latest review comment, push, then re-request review in the same thread"
  elif [ "$mstate" != "clean" ] && [ "$mstate" != "unstable" ] && [ "$mstate" != "has_hooks" ]; then
    next="mergeable_state is '$mstate': wait for GitHub to compute it, then re-run"
  else
    next="READY TO MERGE: gh pr merge $pr --repo $repo --squash --match-head-commit $head"
    all_ready=$((all_ready))
    echo "   next: $next"
    echo
    continue
  fi
  all_ready=1
  echo "   next: $next"
  echo
done
exit "$all_ready"

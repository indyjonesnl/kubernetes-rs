#!/usr/bin/env bash
# Tests scripts/pr-review-state.sh and scripts/pr-review-comment.sh against a
# mocked `gh`: no network, no login. Needs bash and jq.
# Run with: bash scripts/tests/test-pr-review.sh
set -euo pipefail
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)"
STATE="$REPO_ROOT/scripts/pr-review-state.sh"
COMMENT="$REPO_ROOT/scripts/pr-review-comment.sh"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

# The mock serves the JSON files in $FIX. A call whose file is missing fails,
# which is how API failures are injected. Like `gh api --paginate --jq`, the
# filter runs once per page.
mkdir "$tmp/bin"
cat >"$tmp/bin/gh" <<'MOCK'
#!/usr/bin/env bash
set -euo pipefail
if [ "$1 $2" = "pr comment" ]; then
  while [ "$#" -gt 1 ]; do
    if [ "$1" = "--body-file" ]; then cp "$2" "$FIX/posted"; exit 0; fi
    shift
  done
  exit 1
fi
[ "$1" = "api" ] || exit 1
shift
url="" filter=""
while [ "$#" -gt 0 ]; do
  case "$1" in
    --paginate) ;;
    --jq) filter="$2"; shift ;;
    *) url="$1" ;;
  esac
  shift
done
case "$url" in
  */check-runs*) name=checks ;;
  */status) name=status ;;
  */comments*) name=comments ;;
  */pulls/*) name=pull-${url##*/} ;;
  *) exit 1 ;;
esac
pages=("$FIX/$name".*json)
[ -e "${pages[0]}" ] || { echo "gh: HTTP 500 ($name)" >&2; exit 1; }
for page in "${pages[@]}"; do
  if [ -n "$filter" ]; then jq -r "$filter" "$page"; else cat "$page"; fi
done
MOCK
chmod +x "$tmp/bin/gh"
export PATH="$tmp/bin:$PATH"
unset PR_REVIEW_REPO PR_REVIEW_TRUSTED_LOGIN

HEAD=1111111111111111111111111111111111111111
OLD=2222222222222222222222222222222222222222
JOB=0123456789ab
marker() { echo "<!-- pr-review:v1 head=${1} verdict=${2} job=$JOB -->"; }

pull() { # number state merged base mergeable_state
  jq -n --arg s "$2" --argjson m "$3" --arg b "$4" --arg ms "$5" --arg h "$HEAD" \
    '{state: $s, merged: $m, head: {sha: $h}, base: {ref: $b}, mergeable_state: $ms, title: "t"}' \
    >"$FIX/pull-$1.json"
}
checks() { # page conclusion...
  local page="$1"; shift
  printf '%s\n' "$@" | jq -R '{name: "job", conclusion: .}' | jq -s '{check_runs: .}' >"$FIX/checks.$page.json"
}
status() { jq -n --arg s "$1" --argjson n "$2" '{state: $s, total_count: $n}' >"$FIX/status.json"; }
comments() { # [login body]...
  local out='[]'
  while [ "$#" -gt 0 ]; do
    out="$(jq --arg l "$1" --arg b "$2" '. + [{user: {login: $l}, body: $b}]' <<<"$out")"
    shift 2
  done
  echo "$out" >"$FIX/comments.json"
}
# A PR that is READY TO MERGE; each case then breaks one thing.
ready() {
  FIX="$(mktemp -d "$tmp/fix.XXXXXX")"; export FIX
  pull 7 open false main clean
  checks 1 success skipped neutral
  status pending 0
  comments indyjonesnl "$(marker "$HEAD" MERGEABLE)"
}

fail=0
expect() { # name expected_rc expected_text command...
  local name="$1" want="$2" text="$3" rc=0
  shift 3
  bash "$@" >"$tmp/out" 2>&1 || rc=$?
  if [ "$rc" -ne "$want" ] || { [ -n "$text" ] && ! grep -qF -- "$text" "$tmp/out"; }; then
    echo "FAIL: $name (rc=$rc, want $want and '$text')"; cat "$tmp/out"; fail=1
  else
    echo "PASS: $name"
  fi
}
state() { expect "$1" "$2" "$3" "$STATE" 7; }

ready; state "current MERGEABLE" 0 "next: READY TO MERGE"
ready; comments indyjonesnl "$(marker "$HEAD" MERGEABLE)"$'\r\n\r\nbody'
state "CRLF comment body" 0 "next: READY TO MERGE"
ready; comments indyjonesnl "$(marker "$HEAD" NOT_MERGEABLE)"
state "NOT_MERGEABLE" 1 "next: FIX FINDINGS"
ready; comments indyjonesnl "$(marker "$OLD" MERGEABLE)"
state "stale head" 1 "review: MERGEABLE, stale"
ready; comments
state "no record" 1 "review: none recorded"
ready; comments someone "$(marker "$HEAD" MERGEABLE)"
state "untrusted author" 1 "review: none recorded"
ready; comments indyjonesnl "$(marker "$HEAD" NOT_MERGEABLE)" someone "$(marker "$HEAD" MERGEABLE)"
state "untrusted author does not override" 1 "next: FIX FINDINGS"
ready; comments indyjonesnl "$(marker "$HEAD" NOT_MERGEABLE)" indyjonesnl "$(marker "$HEAD" MERGEABLE)" indyjonesnl "plain reply"
state "latest record wins" 0 "next: READY TO MERGE"

# A newer invalid record must never fall back to the older valid one.
invalid() { # name body
  ready
  comments indyjonesnl "$(marker "$HEAD" MERGEABLE)" indyjonesnl "$2"
  state "newer invalid record: $1" 1 "review: INVALID latest record"
}
invalid "stray >" "<!-- pr-review:v1 invalid > trailing -->"
invalid "no terminator" "<!-- pr-review:v1 head=$HEAD verdict=MERGEABLE job=$JOB"
invalid "no space after v1" "<!-- pr-review:v1head=$HEAD verdict=MERGEABLE job=$JOB -->"
invalid "unknown verdict" "$(marker "$HEAD" LGTM)"
invalid "empty verdict" "$(marker "$HEAD" "")"
invalid "marker not on the first line" $'note\n'"$(marker "$HEAD" MERGEABLE)"

ready; checks 2 failure
state "failure on the second page of check runs" 1 "failing/pending: job:failure"
ready; checks 1 success in_progress
state "pending check run" 1 "failing/pending: job:in_progress"
ready; checks 1
echo '{"check_runs": []}' >"$FIX/checks.1.json"
state "no check runs" 1 "failing/pending: no checks yet"
ready; status pending 1
state "pending commit status" 1 "commit-status:pending"
ready; status failure 2
state "failed commit status" 1 "commit-status:failure"
ready; status success 1
state "successful commit status" 0 "next: READY TO MERGE"

for ms in blocked behind unstable unknown; do
  ready; pull 7 open false main "$ms"
  state "mergeable_state $ms" 1 "mergeable_state is '$ms'"
done
ready; pull 7 open false main dirty
state "merge conflicts" 1 "next: REBASE"
ready; pull 7 open false feature clean
state "stacked PR" 1 "stacked on 'feature'"
ready; pull 7 closed false main unknown
state "closed PR" 1 "closed (not merged)"
ready; pull 7 closed true main unknown
state "merged PR" 1 "MERGED"
ready; pull 8 closed true main unknown
expect "ready and merged together" 1 "next: READY TO MERGE" "$STATE" 7 8

for call in pull-7 checks status comments; do
  ready; rm "$FIX/$call".*json
  state "API failure: $call" 1 "HTTP 500"
done

expect "state: no arguments" 2 "Usage:" "$STATE"
expect "state: bad number" 2 "pr must be a number" "$STATE" x

post() { # name expected_rc expected_text body [head [verdict]]
  printf '%s\n' "$4" >"$FIX/body"
  expect "$1" "$2" "$3" "$COMMENT" 7 "${5:-$HEAD}" "${6:-MERGEABLE}" "$JOB" "$FIX/body"
}
posted() { # name text
  if grep -qF -- "$2" "$FIX/posted" 2>/dev/null; then echo "PASS: $1"; else echo "FAIL: $1 (not posted: $2)"; fail=1; fi
}
not_posted() {
  if [ -e "$FIX/posted" ]; then echo "FAIL: $1 (posted)"; fail=1; else echo "PASS: $1"; fi
}

ready; post "comment on the current head" 0 "" "fine"
posted "marker written" "$(marker "$HEAD" MERGEABLE)"
# What the comment script writes, the state script reads back.
comments indyjonesnl "$(cat "$FIX/posted")"
state "posted record round-trips" 0 "next: READY TO MERGE"
ready; post "stale review" 0 "posting marked stale" "fine" "$OLD"
posted "marked stale" "STALE: PR head is now"

ready; post "tracking parameter" 0 "" "see https://example.com/a?utm_source=chatgpt.com"
posted "tracking parameter stripped" "see https://example.com/a"
ready; post "look-alike domain" 0 "" "notchatgpt.com and chatgpt.community and chatgpt.com.example.org"

for url in "https://chatgpt.com/c/abc" "https://www.chatgpt.com/g/g-p-x" "HTTPS://ChatGPT.COM/c/abc" \
  "chatgpt.com" "See chatgpt.com." "https://chatgpt.com./c/abc" "(chatgpt.com)" "sub.chatgpt.com:443" \
  "chatgpt.com?x=1" "chatgpt.com#frag"; do
  ready; post "refuses '$url'" 2 "mentions chatgpt.com" "$url"
  not_posted "nothing posted for '$url'"
done

ready; pull 7 closed false main unknown
post "refuses a closed PR" 2 "is not open" "fine"
not_posted "nothing posted to a closed PR"
ready; rm "$FIX/pull-7.json"
post "API failure when posting" 1 "HTTP 500" "fine"
ready; post "refuses an unknown verdict" 2 "verdict must be" "fine" "$HEAD" LGTM
ready; post "refuses a short sha" 2 "full 40-hex sha" "fine" abc123
ready; : >"$FIX/body"
expect "refuses an empty body" 2 "empty or missing" "$COMMENT" 7 "$HEAD" MERGEABLE "$JOB" "$FIX/body"

exit "$fail"

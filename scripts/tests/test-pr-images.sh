#!/usr/bin/env bash
# Tests for the images of a pull request (#5386): the tag guard, the push
# wrapper (stubbed docker), the cleanup selection (fixture JSON, stubbed gh), the
# tag -> commit check of the legs, and the rules pr-images.yml must keep.
# No network, no registry. Run with: bash scripts/tests/test-pr-images.sh
# shellcheck disable=SC2015,SC2329 # ok/bad always succeed; helpers run via accepts/refuses
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."

SHA=0123456789abcdef0123456789abcdef01234567
PREFIX=ghcr.io/indyjonesnl/kubernetes-rs
WF=.github/workflows/pr-images.yml
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
fail=0
ok() { echo "ok   $1"; }
bad() { echo "FAIL $1" >&2; fail=1; }
accepts() { local n=$1; shift; if "$@" >"$tmp/out" 2>&1; then ok "$n"; else bad "$n"; cat "$tmp/out" >&2; fi; }
refuses() { local n=$1; shift; if "$@" >"$tmp/out" 2>&1; then bad "$n"; else ok "$n"; fi; }
eq() { if [ "$2" = "$3" ]; then ok "$1"; else bad "$1: got '$2', want '$3'"; fi; }

# --- tag guard -------------------------------------------------------------
T=scripts/ci/pr-image-tag.sh
eq "tag" "$(bash $T tag 12 $SHA)" "pr-12-$SHA"
eq "tag with arch" "$(bash $T tag 12 $SHA amd64)" "pr-12-$SHA-amd64"
refuses "tag: short sha" bash $T tag 12 "${SHA:0:12}"
refuses "tag: no number" bash $T tag "" "$SHA"
refuses "tag: unknown arch" bash $T tag 12 "$SHA" main
accepts "guard: pr tags" bash $T guard "pr-12-$SHA" "pr-12-$SHA-arm64"
for t in main latest "sha-$SHA" "" "pr-12" "pr-12-main" "pr-12-$SHA-main" "xpr-12-$SHA" "pr-12-$SHA"$'\n'"main"; do
  refuses "guard: '${t//$'\n'/\\n}'" bash $T guard "$t"
done
refuses "guard: no tag at all" bash $T guard
refuses "guard: one bad tag among good ones" bash $T guard "pr-12-$SHA" main

# --- push wrapper ----------------------------------------------------------
mkdir "$tmp/bin"
cat > "$tmp/bin/docker" <<'STUB'
#!/usr/bin/env bash
printf '%s\n' "$*" >> "$DOCKER_LOG"
case "$1 $2 ${3:-}" in
  "buildx imagetools inspect") [ -n "${STUB_PUBLISHED:-}" ] || exit 1; echo sha256:old ;;
  "buildx build "*)
    while [ $# -gt 0 ]; do [ "$1" != --metadata-file ] || echo '{"containerimage.digest":"sha256:new"}' > "$2"; shift; done ;;
  "buildx bake "*)
    if [[ " $* " == *" --print "* ]]; then
      if [ -n "${STUB_PLAN:-}" ]; then echo "$STUB_PLAN"; exit 0; fi
      printf '%s\n' "$@" | sed -n 's/^\([a-z-]*\)\.tags=\(.*\)$/\1 \2/p' \
        | jq -Rn '{target: ([inputs | split(" ") | {(.[0]): {tags: [.[1]]}}] | add)}'
    fi ;;
  "image inspect "*) echo "${STUB_REVISION:-}" ;;
esac
STUB
cat > "$tmp/bin/git" <<'STUB'
#!/usr/bin/env bash
echo "$STUB_HEAD"
STUB
chmod +x "$tmp/bin/docker" "$tmp/bin/git"
push() { # [VAR=value...] : run the wrapper with a fresh docker log
  : > "$tmp/log"
  env PATH="$tmp/bin:$PATH" DOCKER_LOG="$tmp/log" STUB_HEAD="$SHA" PR_NUMBER=12 HEAD_SHA="$SHA" \
    IMAGE_PREFIX="$PREFIX" GITHUB_OUTPUT="$tmp/output" "$@" bash scripts/ci/push-pr-images.sh
}
# bake invocations that push, i.e. without --print
bakes() { grep '^buildx bake' "$tmp/log" | grep -vc -- ' --print ' || true; }
builds() { grep -c '^buildx build' "$tmp/log" || true; }

: > "$tmp/output"
accepts "push: succeeds" push
eq "push: one compile" "$(builds)" 1
eq "push: one bake" "$(bakes)" 1
eq "push: output tag" "$(cat "$tmp/output")" "tag=pr-12-$SHA"
if grep -q -- '--cache-to' "$tmp/log"; then bad "push: writes a build cache"; else ok "push: writes no build cache"; fi
grep '^buildx bake' "$tmp/log" | grep -v -- ' --print ' > "$tmp/bake" || true
for svc in $(bash $T packages); do
  [ "$svc" != binaries ] || continue
  if grep -qF -- "$svc.tags=$PREFIX/$svc:pr-12-$SHA " "$tmp/bake" \
     && grep -qF -- "$svc.labels.org.opencontainers.image.revision=$SHA " "$tmp/bake"; then
    ok "push: $svc tag + revision"
  else bad "push: $svc tag + revision"; fi
done
grep -qF "kubelet.contexts.binaries=docker-image://$PREFIX/binaries@sha256:new" "$tmp/bake" \
  && ok "push: packages from the compiled digest" || bad "push: packages from the compiled digest"

accepts "push: everything already published" push STUB_PUBLISHED=1
eq "push: published tags are not rebuilt" "$(builds) $(bakes)" "0 0"

refuses "push: checkout is not the PR head" push STUB_HEAD="${SHA/0/f}"
eq "push: ... and nothing ran" "$(cat "$tmp/log")" ""
refuses "push: bad head sha" push HEAD_SHA=main STUB_HEAD=main
eq "push: ... and nothing ran" "$(cat "$tmp/log")" ""

plan_refused() { # name plan-json
  refuses "push: plan with $1" push STUB_PLAN="$2"
  eq "push: ... is not baked" "$(bakes)" 0
}
for t in main latest "sha-$SHA"; do
  plan_refused "tag $t" "{\"target\":{\"kubelet\":{\"tags\":[\"$PREFIX/kubelet:pr-12-$SHA\",\"$PREFIX/kubelet:$t\"]}}}"
done
plan_refused "an untagged ref" "{\"target\":{\"kubelet\":{\"tags\":[\"$PREFIX/kubelet\"]}}}"
plan_refused "a target without tags" "{\"target\":{\"kubelet\":{}}}"
plan_refused "another registry path" "{\"target\":{\"kubelet\":{\"tags\":[\"ghcr.io/other/kubelet:pr-12-$SHA\"]}}}"
plan_refused "cache-to" "{\"target\":{\"kubelet\":{\"tags\":[\"$PREFIX/kubelet:pr-12-$SHA\"],\"cache-to\":[{\"type\":\"registry\"}]}}}"

# --- cleanup selection -----------------------------------------------------
C=scripts/ci/cleanup-pr-images.sh
F=scripts/tests/fixtures/ghcr-versions.json
ids() { cut -d' ' -f1 | paste -sd' ' -; }
# Kept: untagged (10, 22), shared with main/sha-/another PR (11-13), PR 123 and
# PR 1 (14, 15), main's own (16-18), near misses (19-21).
eq "cleanup: selection for PR 12" "$(bash $C select 12 < $F | ids)" "1 2 3"
eq "cleanup: PR 1 does not match PR 12" "$(bash $C select 1 < $F | ids)" "15"
eq "cleanup: paginated output" "$(cat $F $F | bash $C select 12 | ids)" "1 2 3 1 2 3"
eq "cleanup: nothing for an unknown PR" "$(bash $C select 99 < $F)" ""
for n in "" ".*" "12|13" 0; do refuses "cleanup: PR number '$n'" bash $C select "$n" < $F; done

cat > "$tmp/bin/gh" <<'STUB'
#!/usr/bin/env bash
printf '%s\n' "$*" >> "$GH_LOG"
case "$*" in *DELETE*) ;; *) cat "$FIXTURE" ;; esac
STUB
chmod +x "$tmp/bin/gh"
cleanup() { : > "$tmp/gh"; env PATH="$tmp/bin:$PATH" GH_LOG="$tmp/gh" FIXTURE="$F" OWNER=o "$@" bash "$C" run 12; }
accepts "cleanup: run" cleanup
eq "cleanup: 3 deletions in each of 8 packages" "$(grep -c DELETE "$tmp/gh")" 24
eq "cleanup: only the selected ids" "$(grep DELETE "$tmp/gh" | sed 's|.*/||' | sort -un | ids)" "1 2 3"
accepts "cleanup: dry run" cleanup DRY_RUN=1
eq "cleanup: dry run deletes nothing" "$(grep -c DELETE "$tmp/gh" || true)" 0

# --- the legs verify the tag -----------------------------------------------
verify() { env PATH="$tmp/bin:$PATH" DOCKER_LOG=/dev/null GITHUB_STEP_SUMMARY= STUB_REVISION="$1" bash scripts/ci/verify-image-tag.sh "$2" img; }
accepts "verify: pr tag, right revision" verify "$SHA" "pr-12-$SHA"
refuses "verify: pr tag, other revision" verify "${SHA/0/f}" "pr-12-$SHA"
refuses "verify: pr tag, no revision label" verify "" "pr-12-$SHA"
refuses "verify: malformed pr tag" verify "$SHA" pr-12-main
accepts "verify: sha tag, right revision" verify "$SHA" "sha-$SHA"
refuses "verify: sha tag, other revision" verify "${SHA/0/f}" "sha-$SHA"
accepts "verify: moving tag only warns" verify "" main
grep -q '::warning::' "$tmp/out" && ok "verify: ... with a warning" || bad "verify: ... with a warning"
for f in ci/actions/bring-up-cluster/action.yml scripts/run-node-conformance.sh .github/workflows/vanilla-swap-module.yml; do
  grep -q 'scripts/ci/verify-image-tag.sh' "$f" && ok "verify: used by $f" || bad "verify: not used by $f"
done

# --- pr-images.yml ---------------------------------------------------------
grep -v '^[[:space:]]*#' "$WF" > "$tmp/wf"
if grep -q 'pull_request_target' "$tmp/wf"; then bad "workflow: pull_request_target"; else ok "workflow: no pull_request_target"; fi
if grep -qE -- '--push|--cache-to|push=true|docker push|imagetools create|build-push-action|bake-action' "$tmp/wf"; then
  bad "workflow: pushes outside push-pr-images.sh"
else ok "workflow: pushes only through push-pr-images.sh"; fi
# Removing the label must start a run, which cancels the running build and
# builds nothing. Label changes on a closed PR must not cancel its cleanup.
wf_has() { grep -qF -- "$2" "$tmp/wf" && ok "workflow: $1" || bad "workflow: $1"; }
wf_has "removing the label starts a run" "types: [labeled, unlabeled, synchronize, reopened, closed]"
wf_has "newer runs cancel" "cancel-in-progress: true"
wf_has "other label changes and closed PRs leave the group alone" \
  "(github.event.action == 'labeled' || github.event.action == 'unlabeled') && (github.event.label.name != 'image-tests' || github.event.pull_request.state == 'closed') && github.run_id || 'build'"
wf_has "no build on unlabeled" "github.event.action != 'unlabeled' &&"
wf_has "no build on a closed PR" "github.event.pull_request.state == 'open' &&"
# Every job with packages: write must be limited to branches of this repository.
unguarded=$(awk '
  function done() { if (w && !g) print job }
  /^jobs:/ { in_jobs = 1; next }
  in_jobs && /^  [a-z][a-z0-9_-]*:/ { done(); job = $1; w = 0; g = 0 }
  index($0, "packages: write") { if (in_jobs) w = 1; else print "top-level" }
  index($0, "github.event.pull_request.head.repo.full_name == github.repository") { g = 1 }
  END { done() }' "$tmp/wf")
eq "workflow: packages: write only for same-repo PRs" "$unguarded" ""
eq "workflow: jobs with packages: write" "$(grep -c 'packages: write' "$tmp/wf")" 2
# Context values reach scripts through env, never inline in run:.
inline=$(awk '
  { ind = match($0, /[^ ]/) }
  /^ *(- )?run: / { if (index($0, "$" "{{")) print; r = ind; next }
  r && NF && ind <= r { r = 0 }
  r && index($0, "$" "{{") { print }' "$tmp/wf")
eq "workflow: no expression inside a run script" "$inline" ""
grep -qF "if: github.ref == 'refs/heads/main'" .github/workflows/publish-images.yml \
  && ok "publish-images.yml stays main-only" || bad "publish-images.yml lost its main guard"

exit "$fail"

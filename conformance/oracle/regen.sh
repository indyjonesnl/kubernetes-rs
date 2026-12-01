#!/usr/bin/env bash
# Regenerate one oracle's expected.json from real upstream Kubernetes.
#   conformance/oracle/regen.sh <oracle-name>      (e.g. selectors)
#
# Per-oracle layout (conformance/oracle/<name>/):
#   oracle.go           Go program: `oracle <cases.json>` -> JSON on stdout
#   gen_cases.py        optional; (re)writes cases.json deterministically (seeded)
#   cases.json          committed inputs
#   expected.json       committed upstream outputs (this script writes it)
#   known-divergences.json  committed; read by the Rust test and report.py
#   UPSTREAM            branch + exact commit the expectations came from
#   ORACLE.md           what is covered: Go functions, upstream tests, Rust test
#
# Go is only needed here. Rust builds and tests read the committed JSON.
# Upstream must be a clean release-1.35 checkout; the script refuses anything else.
set -euo pipefail
name="${1:?usage: regen.sh <oracle-name>}"
here="$(cd "$(dirname "$0")" && pwd)"
od="$here/$name"
[ -f "$od/oracle.go" ] || { echo "no oracle at $od" >&2; exit 1; }
repo="$(cd "$here/../.." && pwd)"

# Worktrees live elsewhere, so also try the main checkout's sibling.
main_checkout="$(dirname "$(git -C "$repo" rev-parse --path-format=absolute --git-common-dir)")"
k8s="${K8S_DIR:-}"
for c in "$repo/../kubernetes" "$main_checkout/../kubernetes"; do
  [ -n "$k8s" ] && break
  [ -d "$c/pkg/kubelet" ] && k8s="$c"
done
[ -d "$k8s/pkg/kubelet" ] || { echo "no kubernetes checkout (set K8S_DIR)" >&2; exit 1; }

branch="$(git -C "$k8s" branch --show-current)"
if [ "$branch" != "release-1.35" ]; then
  echo "error: expected Kubernetes release-1.35 in $k8s, got '${branch:-detached HEAD}'" >&2
  exit 1
fi
# The recorded SHA must describe the compiled source: refuse a dirty tree
# (tracked edits and untracked files, e.g. a stale cmd/zz-oracle-* dir).
if [ -n "$(git -C "$k8s" status --porcelain)" ]; then
  echo "error: Kubernetes checkout $k8s has uncommitted changes" >&2
  exit 1
fi
sha="$(git -C "$k8s" rev-parse HEAD)"
desc="$(git -C "$k8s" describe --tags --always)"

[ -f "$od/gen_cases.py" ] && python3 "$od/gen_cases.py" "$od/cases.json"

# Unique scratch dir: never touch or delete a pre-existing path.
dst="$(mktemp -d "$k8s/cmd/zz-oracle-$name.XXXXXX")"
trap 'rm -rf -- "$dst"' EXIT
cp "$od/oracle.go" "$dst/main.go"
(cd "$k8s" && GOFLAGS=-mod=vendor go run "./cmd/$(basename "$dst")" "$od/cases.json") > "$od/.out.json"
python3 - "$od" <<'P'
import json, os, sys
d = sys.argv[1]
data = json.load(open(os.path.join(d, ".out.json")))
with open(os.path.join(d, "expected.json"), "w") as f:
    json.dump(data, f, indent=1, sort_keys=True); f.write("\n")
os.remove(os.path.join(d, ".out.json"))
P
printf 'branch: release-1.35\ncommit: %s\ndescribe: %s\n' "$sha" "$desc" > "$od/UPSTREAM"
echo "$name: regenerated from upstream $sha ($desc)"

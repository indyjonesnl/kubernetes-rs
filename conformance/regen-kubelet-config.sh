#!/usr/bin/env bash
# Regenerate conformance/kubelet-config/*.expected.json from the real upstream
# (../kubernetes, release-1.35). Needs Go (>= the go.mod version; GOTOOLCHAIN
# auto-download is fine). Rust tests only read the committed JSON.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
repo="$(cd "$here/.." && pwd)"
# Worktrees live elsewhere, so also try the main checkout's sibling.
main_checkout="$(dirname "$(git -C "$repo" rev-parse --path-format=absolute --git-common-dir)")"
k8s="${K8S_DIR:-}"
for c in "$repo/../kubernetes" "$main_checkout/../kubernetes"; do
  [ -n "$k8s" ] && break
  [ -d "$c/pkg/kubelet" ] && k8s="$c"
done
[ -d "$k8s/pkg/kubelet" ] || { echo "no kubernetes checkout at $k8s" >&2; exit 1; }
branch="$(git -C "$k8s" branch --show-current)"
if [ "$branch" != "release-1.35" ]; then
  echo "error: expected Kubernetes release-1.35 in $k8s, got '${branch:-detached HEAD}'" >&2
  exit 1
fi
sha="$(git -C "$k8s" rev-parse HEAD)"
# The oracle is only reproducible against one exact commit. UPSTREAM holds the
# pin; moving it is a deliberate act: UPDATE_PIN=1 bash conformance/regen-kubelet-config.sh
pinned="$(sed -n 's/^commit: //p' "$here/kubelet-config/UPSTREAM" 2>/dev/null || true)"
if [ -n "$pinned" ] && [ "$sha" != "$pinned" ] && [ "${UPDATE_PIN:-}" != "1" ]; then
  echo "error: $k8s is at $sha but conformance/kubelet-config/UPSTREAM pins $pinned." >&2
  echo "       check out the pinned commit, or set UPDATE_PIN=1 to move the pin on purpose." >&2
  exit 1
fi
desc="$(git -C "$k8s" describe --tags --always)"
# Unique scratch dir: never touch or delete a pre-existing path.
dst="$(mktemp -d "$k8s/cmd/zz-kubelet-config-oracle.XXXXXX")"
trap 'rm -rf -- "$dst"' EXIT
cp "$here/kubelet-config/oracle/main.go" "$dst/main.go"
pkg="./cmd/$(basename "$dst")"
cd "$k8s"
fixtures=("$here"/kubelet-config/*.yaml)
GOFLAGS=-mod=vendor go run "$pkg" "${fixtures[@]}" > "$here/kubelet-config/.oracle.json"
python3 - "$here/kubelet-config" <<'P'
import json, os, sys
d = sys.argv[1]
raw = json.load(open(os.path.join(d, ".oracle.json")))
for path, res in raw.items():
    name = os.path.basename(path)[:-5]
    with open(os.path.join(d, name + ".expected.json"), "w") as f:
        json.dump(res, f, indent=2, sort_keys=True); f.write("\n")
os.remove(os.path.join(d, ".oracle.json"))
P
# cpuset differential corpus: hand-written edge cases + seeded random strings.
python3 - "$here/kubelet-config" <<'P'
import json, os, random, sys
d = sys.argv[1]
cases = ["", "0", "0-4", "0,2,4-6", "1-1", "5-1", "-1", "1-", "-", ",", "1,", ",1", "1,,2",
         " 1", "1 ", "0- 3", "a", "1-2-3", "+3", "+3-+5", "0x10", "1.5", "00", "007-009",
         "0-3,2-5", "3,3,3", "4294967296", "4294967296-4294967298", "9223372036854775807",
         "9223372036854775808", "-9223372036854775808", "0-199"]
rng = random.Random(1135)
alphabet = "0123456789,-- a+"
for _ in range(400):
    kind = rng.random()
    if kind < 0.5:
        parts = []
        for _ in range(rng.randint(1, 5)):
            a = rng.randint(0, 70)
            parts.append(str(a) if rng.random() < 0.4 else f"{a}-{a + rng.randint(-2, 9)}")
        cases.append(",".join(parts))
    else:
        cases.append("".join(rng.choice(alphabet) for _ in range(rng.randint(1, 10))))
cases = sorted(set(cases))
json.dump(cases, open(os.path.join(d, "cpuset-cases.json"), "w"), indent=1)
P
GOFLAGS=-mod=vendor go run "$pkg" cpuset "$here/kubelet-config/cpuset-cases.json" > "$here/kubelet-config/cpuset.expected.json"
printf 'branch: release-1.35\ncommit: %s\ndescribe: %s\n' "$sha" "$desc" > "$here/kubelet-config/UPSTREAM"
echo "regenerated $(ls "$here"/kubelet-config/*.expected.json | wc -l) expectations from upstream $sha ($desc)"

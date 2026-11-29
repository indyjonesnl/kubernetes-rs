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
[ "$branch" = "release-1.35" ] || echo "warning: $k8s is on '$branch', expected release-1.35" >&2
dst="$k8s/cmd/zz-kubelet-config-oracle"
trap 'rm -rf "$dst"' EXIT
mkdir -p "$dst"
cp "$here/kubelet-config/oracle/main.go" "$dst/main.go"
cd "$k8s"
fixtures=("$here"/kubelet-config/*.yaml)
GOFLAGS=-mod=vendor go run ./cmd/zz-kubelet-config-oracle "${fixtures[@]}" > "$here/kubelet-config/.oracle.json"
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
GOFLAGS=-mod=vendor go run ./cmd/zz-kubelet-config-oracle cpuset "$here/kubelet-config/cpuset-cases.json" > "$here/kubelet-config/cpuset.expected.json"
echo "regenerated $(ls "$here"/kubelet-config/*.expected.json | wc -l) expectations (k8s $(git -C "$k8s" describe --tags --always))"

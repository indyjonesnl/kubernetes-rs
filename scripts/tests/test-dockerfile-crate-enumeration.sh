#!/usr/bin/env bash
# Guard against Dockerfile crate-enumeration drift.
#
# The image Dockerfiles do NOT `COPY crates/` wholesale — for BuildKit layer
# caching they enumerate each workspace member's Cargo.toml by hand:
#   COPY crates/<c>/Cargo.toml crates/<c>/Cargo.toml
# cargo refuses to resolve the workspace if ANY `[workspace] members` manifest
# is absent, so adding a new member to the root Cargo.toml silently breaks every
# image build until it is added to these lists (see issues #1259, #1260).
#
# This test asserts that every `[workspace] members` crate has a matching
# Cargo.toml COPY in each enumerating Dockerfile. It does NOT check the
# dummy-source / real-src blocks — those only need the crates a given binary
# actually compiles, which varies per image.
#
# Requires: bash, grep, sed (no docker/cargo).
set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$PROJECT_ROOT"

# Dockerfiles that enumerate crate manifests by hand.
DOCKERFILES=(
    services.Dockerfile
    all-in-one.Dockerfile
)

# Workspace members → bare crate dir names (e.g. "api-server").
members="$(sed -n '/^\[workspace\]/,/^\]/p' Cargo.toml \
    | grep -oE '"crates/[a-z0-9_-]+"' \
    | sed -E 's#"crates/([a-z0-9_-]+)"#\1#' \
    | sort -u)"

if [ -z "$members" ]; then
    echo "FAIL: could not parse [workspace] members from Cargo.toml" >&2
    exit 1
fi

fail=0
for df in "${DOCKERFILES[@]}"; do
    if [ ! -f "$df" ]; then
        echo "FAIL: $df not found" >&2
        fail=1
        continue
    fi

    # Crate names from `... crates/<c>/Cargo.toml` COPY lines. Only manifest
    # COPYs end in /Cargo.toml; build.rs/proto/src COPYs don't, so they're
    # naturally excluded.
    copied="$(grep -oE 'crates/[a-z0-9_-]+/Cargo\.toml' "$df" \
        | sed -E 's#crates/([a-z0-9_-]+)/Cargo\.toml#\1#' \
        | sort -u)"

    missing="$(comm -23 <(printf '%s\n' "$members") <(printf '%s\n' "$copied"))"
    if [ -n "$missing" ]; then
        echo "FAIL: $df is missing Cargo.toml COPYs for workspace members:" >&2
        echo "$missing" | sed 's/^/    crates\//' >&2
        fail=1
    else
        echo "OK: $df enumerates all $(printf '%s\n' "$members" | wc -l | tr -d ' ') workspace members"
    fi
done


# ---- Every `COPY crates/<c>/...` source must exist in the tree ----
# A crate that was renamed or split out (cel-base -> cel) leaves stale COPY lines
# behind; BuildKit then fails with '"/crates/<c>/src": not found' and every image
# publish breaks while the member-enumeration check above still passes.
# The all-in-one Dockerfile prefixes sources with kubernetes-rs/ (a second build
# context), so strip that before testing the path.
for df in "${DOCKERFILES[@]}"; do
    [ -f "$df" ] || continue
    stale="$(grep -E '^COPY ' "$df" \
        | awk '{ for (i = 2; i <= NF; i++) if ($i !~ /^--/) { print $i; break } }' \
        | sed -E 's#^kubernetes-rs/##; s#/$##' \
        | grep -E '^crates/' | sort -u \
        | while read -r p; do [ -e "$p" ] || echo "$p"; done)"
    if [ -n "$stale" ]; then
        echo "FAIL: $df COPYs paths that do not exist in the tree:" >&2
        echo "$stale" | sed 's/^/    /' >&2
        fail=1
    fi
done

# ---- Every crate built with `-p` needs a dummy source in the same Dockerfile ----
# Pass 1 compiles the dependency graph against dummy sources. A workspace crate named
# in a `-p kubernetes-rs-<c>` line but absent from every `for c in ...; do` dummy loop
# has no lib.rs/main.rs, and the image build fails with "couldn't find file
# crates/<c>/src/lib.rs" (hit by apiserver-handlers-core-pod, #5543).
for df in "${DOCKERFILES[@]}"; do
    [ -f "$df" ] || continue
    stubbed="$(grep -E '^\s*for c in [a-z0-9_ -]+; do' "$df" \
        | sed -E 's/^\s*for c in //; s/; do.*//' | tr ' ' '\n' | grep -v '^$' | sort -u)"
    built="$(grep -oE '\-p kubernetes-rs[a-z0-9_-]*' "$df" | sed -E 's/^-p //; s/^kubernetes-rs-//' | sort -u)"
    nostub="$(comm -23 <(printf '%s\n' "$built") <(printf '%s\n' "$stubbed"))"
    if [ -n "$nostub" ]; then
        echo "FAIL: $df builds crates with -p but creates no dummy source for them:" >&2
        echo "$nostub" | sed 's/^/    crates\//' >&2
        fail=1
    fi
done

# ---- Dummy-source targets must match each crate's real [lib]/[[bin]] ----
# services.Dockerfile's Pass 1 creates dummy lib.rs / main.rs per crate. A crate
# built with `--bin X` that declares BOTH a [lib] and a [[bin]] needs both dummy
# files, or cargo fails with "couldn't find file crates/<c>/src/lib.rs" (hit when
# kubectl moved into the shared builder). Compare the Dockerfile's three loops
# with `cargo metadata`, for every crate that has a [[bin]] we build there.
if command -v cargo >/dev/null 2>&1 && command -v python3 >/dev/null 2>&1; then
    if ! python3 - <<'PY'
import json, re, subprocess, sys
meta = json.loads(subprocess.check_output(
    ["cargo", "metadata", "--no-deps", "--format-version", "1", "--offline"],
    stderr=subprocess.DEVNULL))
kinds = {}
for p in meta["packages"]:
    d = p["manifest_path"].split("/crates/")[-1].split("/")[0]
    k = set()
    for t in p["targets"]:
        if "lib" in t["kind"] or "proc-macro" in t["kind"]: k.add("lib")
        if "bin" in t["kind"]: k.add("bin")
    kinds[d] = k
df = open("services.Dockerfile").read()
blk = df[df.index("CRATE-ENUMERATION (2/3)"):df.index("Dummy bench files")]
dummy = {}
for m in re.finditer(r"for c in ([^;]+); do \\\n((?:.*\n)*?)\s*done", blk):
    body = m.group(2)
    have = set()
    if "lib.rs" in body: have.add("lib")
    if "main.rs" in body: have.add("bin")
    for c in m.group(1).split():
        dummy[c] = have
bad = []
for c, have in sorted(dummy.items()):
    want = kinds.get(c)
    if want is not None and have != want:
        bad.append(f"crates/{c}: Dockerfile creates {sorted(have)}, Cargo.toml declares {sorted(want)}")
if bad:
    print("FAIL: services.Dockerfile dummy sources do not match crate targets:", file=sys.stderr)
    print("\n".join("    " + b for b in bad), file=sys.stderr)
    sys.exit(1)
PY
    then
        fail=1
    fi
fi

if [ "$fail" -ne 0 ]; then
    echo "test-dockerfile-crate-enumeration: FAILED" >&2
    exit 1
fi
echo "test-dockerfile-crate-enumeration: OK"

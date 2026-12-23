#!/usr/bin/env bash
# The image Dockerfiles name every workspace crate (manifests, dummy sources,
# real sources, cargo clean). Those blocks are generated; a new, moved or removed
# crate that was not regenerated breaks every image build (#1259, #5543, #5854).
#
# No cluster needed. Exits non-zero when the committed blocks are stale.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
python3 scripts/gen-dockerfile-crates.py --check

fail=0
# ---- Every `COPY crates/<c>/...` source must exist in the tree ----
# Covers the hand-written lines outside the generated blocks too. The all-in-one
# Dockerfile prefixes sources with kubernetes-rs/ (a second build context).
for df in services.Dockerfile all-in-one.Dockerfile; do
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

    # ---- auto-discovered binaries need a dummy source in pass 1 ----
    stubs="$(sed -n '/^# BEGIN generated: crate stubs/,/^# END generated: crate stubs/p' "$df")"
    for bin in crates/*/src/bin/*.rs; do
        [ -e "$bin" ] || continue
        grep -qF -- "$bin " <<<"$stubs" || { echo "FAIL: $df has no dummy source for $bin" >&2; fail=1; }
    done
done
[ "$fail" -eq 0 ] || exit 1
echo "test-dockerfile-crate-enumeration: OK"

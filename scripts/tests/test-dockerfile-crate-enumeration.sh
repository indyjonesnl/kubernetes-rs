#!/usr/bin/env bash
# The image Dockerfiles name every workspace crate (manifests, dummy sources,
# real sources, cargo clean). Those blocks are generated; a new, moved or removed
# crate that was not regenerated breaks every image build (#1259, #5543, #5854).
#
# No cluster needed. Exits non-zero when the committed blocks are stale.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
python3 scripts/gen-dockerfile-crates.py --check

#!/usr/bin/env bash
# Remove the k3s baseline containers (server and agents) started by
# scripts/k3s-up.sh, the volumes they created and the private network. Safe to run when nothing is up.
#
# Usage: bash scripts/k3s-down.sh [--name k3s-baseline] [--logs FILE]
#   --logs FILE   write the container log to FILE first (kept when a run fails)
set -uo pipefail
RT="${CONTAINER_RT:-docker}"; NAME="k3s-baseline"; LOGS=""
while [[ $# -gt 0 ]]; do
    case "$1" in
        --name) NAME="${2:-}"; shift 2 ;;
        --logs) LOGS="${2:-}"; shift 2 ;;
        *) echo "[k3s-down] unknown flag: $1" >&2; exit 2 ;;
    esac
done
command -v "$RT" >/dev/null 2>&1 || exit 0
if [ -n "$LOGS" ] && "$RT" inspect "$NAME" >/dev/null 2>&1; then
    mkdir -p "$(dirname "$LOGS")"
    "$RT" logs "$NAME" >"$LOGS" 2>&1 || true
fi
for c in $("$RT" ps -aq --filter "name=^${NAME}-agent-[0-9]+$" 2>/dev/null); do
    "$RT" rm -f -v "$c" >/dev/null 2>&1 || true
done
"$RT" rm -f -v "$NAME" >/dev/null 2>&1 || true
"$RT" network rm "$NAME-net" >/dev/null 2>&1 || true
echo "[k3s-down] removed $NAME (and any agents and network)"

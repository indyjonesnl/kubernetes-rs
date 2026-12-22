#!/bin/bash
# Entrypoint of the all-in-one image: the binary runs the kubelet in-process.
# Sets RESOLV_ARGS: pods must not inherit a loopback resolver from the node.
# shellcheck source=deploy/resolv-conf.sh
. /app/resolv-conf.sh

# shellcheck disable=SC2086
exec /app/kubernetes-rs "$@" $RESOLV_ARGS

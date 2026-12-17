#!/usr/bin/env bash
# Install setup.sh into a clean ubuntu:24.04 container (NO_SERVICE=1, fake
# token: registration is expected to be rejected) and run the fmt job's
# commands as the runner user. Needs Docker and network.
set -euo pipefail
here="$(cd "$(dirname "$0")/../.." && pwd)"
docker run --rm -v "$here:/repo:ro" ubuntu:24.04 bash -euc '
  apt-get update -qq && apt-get install -y -qq sudo >/dev/null 2>&1
  cd /repo
  RUNNER_TOKEN=fake NO_SERVICE=1 bash ci/webserver-runner/setup.sh install >/dev/null 2>&1 && exit 1 # must fail at registration
  runuser -u gh-runner -- touch /home/gh-runner/actions-runner/.runner # pretend registered
  NO_SERVICE=1 bash ci/webserver-runner/setup.sh install
  grep -q "/.cargo/bin" /home/gh-runner/actions-runner/.path
  cp -r /repo /home/gh-runner/repo && chown -R gh-runner /home/gh-runner/repo
  runuser -u gh-runner -- env PATH="$(cat /home/gh-runner/actions-runner/.path)" bash -euc "
    cd ~/repo; rm -rf .git; git init -q
    pkgs=(); while IFS= read -r n; do pkgs+=(-p \"\$n\"); done < <(cargo metadata --no-deps --format-version 1 | jq -r \".packages[].name\")
    cargo fmt \"\${pkgs[@]}\" -- --check"
  echo "OK: fmt job commands pass as gh-runner"
'

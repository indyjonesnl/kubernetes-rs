#!/usr/bin/env bash
# Install a small, memory-capped GitHub Actions runner on a shared Ubuntu host
# (the "webserver" VM: 2 vCPU, ~1 GiB RAM, production services alongside) so it
# can serve the cheap CI jobs, i.e. `cargo fmt --check`. See README.md.
#
#   sudo RUNNER_TOKEN=<registration token> ci/webserver-runner/setup.sh install
#   sudo ci/webserver-runner/setup.sh status
#   sudo RUNNER_REMOVE_TOKEN=<remove token> ci/webserver-runner/setup.sh uninstall
#
# Idempotent: re-running install repairs the unit/toolchain and skips
# registration when the runner is already configured. The token is read from
# the environment only, never written to disk, and is spent by config.sh.
set -euo pipefail

REPO="${REPO:-indyjonesnl/kubernetes-rs}"
RUNNER_USER="${RUNNER_USER:-gh-runner}"
RUNNER_LABELS="${RUNNER_LABELS:-webserver}"
RUNNER_NAME="${RUNNER_NAME:-$(hostname)-fmt}"
# Pinned and verified: bump the version and both checksums together (the
# release notes list the SHA-256 per architecture).
RUNNER_VERSION="${RUNNER_VERSION:-2.339.1}"
case "$(uname -m)" in
  x86_64)  RUNNER_ARCH=x64;   DEFAULT_SHA256=54f810059f43463d2caf9d57fec2fc04fab8f57fd207c6d77be57ff7f07ba11f ;;
  aarch64) RUNNER_ARCH=arm64; DEFAULT_SHA256=e281e58381a03c67a5f4387b0323ac57c879e24872a46e14570b1ef0690f49d0 ;;
  *) echo "error: unsupported architecture $(uname -m) (x86_64 and aarch64 only)" >&2; exit 1 ;;
esac
RUNNER_SHA256="${RUNNER_SHA256:-${DEFAULT_SHA256}}"
# Extra apt packages the jobs need (clippy: protobuf-compiler pkg-config libssl-dev).
EXTRA_PACKAGES="${EXTRA_PACKAGES:-}"
# Must match rust-toolchain.toml in the repo.
RUST_TOOLCHAIN="${RUST_TOOLCHAIN:-1.100.1}"
# Hard cap for the whole unit (runner + jobs). The host also runs production
# services; the kernel OOM-kills inside this cgroup, not outside it.
# MEMORY_HIGH / CPU_QUOTA set to the empty string are left out of the unit.
MEMORY_MAX="${MEMORY_MAX:-400M}"
MEMORY_HIGH="${MEMORY_HIGH-320M}"
CPU_QUOTA="${CPU_QUOTA-100%}"
NICE="${NICE:-15}"
TASKS_MAX="${TASKS_MAX:-512}"
# NO_SERVICE=1: skip systemd (used to test the script in a plain container).
NO_SERVICE="${NO_SERVICE:-0}"

UNIT="github-runner-${RUNNER_USER}.service"
HOME_DIR="/home/${RUNNER_USER}"
RUNNER_DIR="${HOME_DIR}/actions-runner"

die() { echo "error: $*" >&2; exit 1; }
as_runner() { runuser -u "${RUNNER_USER}" -- env HOME="${HOME_DIR}" "$@"; }

[ "$(id -u)" = 0 ] || die "run as root (sudo)"

install_deps() {
  export DEBIAN_FRONTEND=noninteractive
  apt-get update -qq
  # shellcheck disable=SC2086  # EXTRA_PACKAGES is deliberately word-split
  apt-get install -y --no-install-recommends ca-certificates curl git jq tar gcc libc6-dev libicu74 libssl3t64 ${EXTRA_PACKAGES} >/dev/null 2>&1 \
    || apt-get install -y --no-install-recommends ca-certificates curl git jq tar gcc libc6-dev ${EXTRA_PACKAGES} >/dev/null
}

create_user() {
  if ! id "${RUNNER_USER}" >/dev/null 2>&1; then
    # No sudo, no docker group, no password: it can only touch its own home.
    useradd --create-home --shell /bin/bash --comment "GitHub Actions runner" "${RUNNER_USER}"
  fi
  # Other users' homes must not be readable by it.
  chmod 750 "${HOME_DIR}"
}

install_runner() {
  if [ -x "${RUNNER_DIR}/config.sh" ] && [ "$(as_runner cat "${RUNNER_DIR}/.runner_version" 2>/dev/null || true)" = "${RUNNER_VERSION}" ]; then
    return
  fi
  local tmp; tmp="$(mktemp -d)"; trap 'rm -rf "$tmp"' RETURN
  chmod 0755 "$tmp" # the runner user extracts the tarball
  local tgz="actions-runner-linux-${RUNNER_ARCH}-${RUNNER_VERSION}.tar.gz"
  curl -fsSL -o "$tmp/$tgz" "https://github.com/actions/runner/releases/download/v${RUNNER_VERSION}/$tgz"
  echo "${RUNNER_SHA256}  $tmp/$tgz" | sha256sum -c - >/dev/null || die "runner tarball checksum mismatch"
  install -d -o "${RUNNER_USER}" -g "${RUNNER_USER}" "${RUNNER_DIR}"
  as_runner tar xzf "$tmp/$tgz" -C "${RUNNER_DIR}"
  echo "${RUNNER_VERSION}" | as_runner tee "${RUNNER_DIR}/.runner_version" >/dev/null
}

install_rust() {
  if as_runner test -x "${HOME_DIR}/.cargo/bin/rustup"; then
    :
  else
    local tmp; tmp="$(mktemp)"; trap 'rm -f "$tmp"' RETURN
    curl --proto '=https' --tlsv1.2 -fsSL https://sh.rustup.rs -o "$tmp"
    chmod 0755 "$tmp"
    as_runner "$tmp" -y --profile minimal --default-toolchain none >/dev/null 2>&1
  fi
  as_runner "${HOME_DIR}/.cargo/bin/rustup" toolchain install "${RUST_TOOLCHAIN}" --profile minimal \
    --component rustfmt --component clippy >/dev/null 2>&1
  as_runner "${HOME_DIR}/.cargo/bin/rustup" default "${RUST_TOOLCHAIN}" >/dev/null 2>&1
}

set_path() {
  # Jobs run non-login shells: put cargo on PATH through the runner's own .path
  # file. config.sh rewrites it from its environment, so this runs AFTER register.
  echo "${HOME_DIR}/.cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin" | as_runner tee "${RUNNER_DIR}/.path" >/dev/null
}

register() {
  if as_runner test -f "${RUNNER_DIR}/.runner"; then
    echo "runner already registered; skipping config.sh"
    return
  fi
  [ -n "${RUNNER_TOKEN:-}" ] || die "RUNNER_TOKEN not set (gh api -X POST repos/${REPO}/actions/runners/registration-token --jq .token)"
  as_runner env RUNNER_TOKEN="${RUNNER_TOKEN}" bash -c "cd '${RUNNER_DIR}' && ./config.sh --unattended --replace \
    --url 'https://github.com/${REPO}' --token \"\$RUNNER_TOKEN\" --name '${RUNNER_NAME}' \
    --labels '${RUNNER_LABELS}' --work _work --disableupdate=false"
}

write_unit() {
  cat >"/etc/systemd/system/${UNIT}" <<EOF
[Unit]
Description=GitHub Actions runner (${REPO}, light jobs) 
After=network-online.target
Wants=network-online.target

[Service]
User=${RUNNER_USER}
WorkingDirectory=${RUNNER_DIR}
ExecStart=${RUNNER_DIR}/run.sh
Environment=PATH=${HOME_DIR}/.cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
Restart=always
RestartSec=10
# Default KillMode (control-group): a restart must not leave an old listener
# behind (it would keep the old environment and fight the new one for the session).
KillSignal=SIGTERM
TimeoutStopSec=5min

# Shared host: stay small and lose every contention.
${MEMORY_HIGH:+MemoryHigh=${MEMORY_HIGH}}
MemoryMax=${MEMORY_MAX}
MemorySwapMax=0
${CPU_QUOTA:+CPUQuota=${CPU_QUOTA}}
Nice=${NICE}
IOSchedulingClass=idle
TasksMax=${TASKS_MAX}
OOMScoreAdjust=800

# Sandbox: read-only system, no other users' homes, no privilege gain.
NoNewPrivileges=yes
PrivateTmp=yes
ProtectSystem=strict
ProtectHome=tmpfs
BindPaths=${HOME_DIR}
ProtectKernelTunables=yes
ProtectKernelModules=yes
ProtectControlGroups=yes
RestrictSUIDSGID=yes

[Install]
WantedBy=multi-user.target
EOF
  systemctl daemon-reload
}

cmd_install() {
  install_deps
  create_user
  install_runner
  install_rust
  register
  set_path
  if [ "${NO_SERVICE}" = 1 ]; then echo "NO_SERVICE=1: skipping systemd"; return; fi
  write_unit
  systemctl enable "${UNIT}"
  # restart (not just --now): a running unit must pick up a changed definition.
  # This interrupts a job that is running right now; install is an admin action.
  systemctl restart "${UNIT}"
  # The unit can still be "activating" right after the restart: poll, and show
  # the journal if it never becomes active, so the exit status is meaningful.
  local _
  for _ in $(seq 1 30); do
    systemctl is-active --quiet "${UNIT}" && { echo active; return 0; }
    sleep 1
  done
  journalctl -u "${UNIT}" -n 20 --no-pager >&2 || true
  die "${UNIT} did not become active"
}

cmd_status() {
  systemctl --no-pager status "${UNIT}" | head -15 || true
  systemctl show "${UNIT}" -p MemoryCurrent -p MemoryPeak -p MemoryMax -p CPUQuotaPerSecUSec -p NRestarts || true
}

cmd_uninstall() {
  systemctl disable --now "${UNIT}" 2>/dev/null || true
  rm -f "/etc/systemd/system/${UNIT}"; systemctl daemon-reload 2>/dev/null || true
  if [ -n "${RUNNER_REMOVE_TOKEN:-}" ] && as_runner test -f "${RUNNER_DIR}/.runner"; then
    as_runner bash -c "cd '${RUNNER_DIR}' && ./config.sh remove --token '${RUNNER_REMOVE_TOKEN}'"
  else
    echo "no RUNNER_REMOVE_TOKEN: delete the runner in GitHub (Settings > Actions > Runners) or with gh api -X DELETE repos/${REPO}/actions/runners/<id>"
  fi
  echo "user ${RUNNER_USER} and ${HOME_DIR} left in place; remove with: userdel -r ${RUNNER_USER}"
}

case "${1:-}" in
  install) cmd_install ;;
  status) cmd_status ;;
  uninstall) cmd_uninstall ;;
  *) die "usage: $0 install|status|uninstall" ;;
esac

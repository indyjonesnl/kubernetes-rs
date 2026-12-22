#!/usr/bin/env bash
# Single-node kubernetes-rs control plane + kubelet on a standard Linux host,
# with every non-Kubernetes layer being the stock upstream component:
#
#   storage     etcd (upstream release binary)            -- not rhino/sqlite
#   runtime     containerd + crun (system packages)       -- not containerd-rs
#   pod network Flannel (upstream kube-flannel.yml, vxlan) -- not flannel-rs
#   cluster DNS CoreDNS (kubeadm manifest)                -- not kubernetes-rs-dns
#   volumes     csi-driver-host-path + its stock sidecars  -- not the in-tree
#               --csi-provisioner/--csi-attacher controllers
#
# Only the Kubernetes components themselves are ours: api-server, scheduler,
# controller-manager, kubelet, kube-proxy (separate binaries, as kubeadm runs
# them). The all-in-one binary is NOT used: it hard-wires node-ipam off
# (crates/kubernetes-rs/src/main.rs, node_ipam: None) and Flannel needs
# node.spec.podCIDR.
#
# Authentication is ON, as in upstream conformance runs: no --skip-auth,
# --authorization-mode=Node,RBAC (kubeadm default), x509 client certs for the
# admin, kubelet (system:node:<name>), scheduler, controller-manager, kube-proxy.
#
# Runs as HOST processes (no compose, no docker). Needs root for containerd,
# kubelet and kube-proxy, so run it on a disposable VM or a dedicated box, not
# on a workstation that already runs containerd/docker/CNI. It owns:
#   /etc/cni/net.d, /opt/cni/bin (flannel), /var/lib/kubelet, iptables rules.
#
# Usage:  scripts/standard-stack.sh <command> [args]
#   fetch        download etcd + addon manifests into $STACK_DIR     (no root)
#   build        make build-fast for the five binaries               (no root)
#   preflight    check host prerequisites                            (no root)
#   up           start etcd, containerd, control plane, kubelet, kube-proxy
#   addons       apply bootstrap objects, Flannel, CoreDNS, CSI hostpath
#   wait         block until node Ready, Flannel/CoreDNS/CSI Ready
#   conformance  run the conformance suite (extra args go to the runner)
#   status       process + cluster summary
#   logs <comp>  tail a component log
#   down         stop everything (keeps $STACK_DIR data)
#   purge        down + delete etcd data, containerd root, kubelet dir, CNI conf
#   all          fetch build up addons wait conformance
#
# Env (defaults in brackets):
#   STACK_DIR          state, binaries, logs                [<repo>/.standard-stack]
#   BIN_DIR            kubernetes-rs binaries               [$CARGO_TARGET_DIR/release-fast]
#   KUBECONFIG_OUT     admin kubeconfig written by 'up'     [$STACK_DIR/admin.conf]
#   NODE_NAME / NODE_IP                                     [hostname / default-route address]
#   ETCD_VERSION [3.6.6]  FLANNEL_VERSION [v0.27.4]  HOSTPATH_CSI_VERSION [v1.17.0]
#                      (etcd and CoreDNS pins = kubeadm constants, release-1.35)
#   CONFORMANCE_RUNNER suite|hydrophone                     [suite]
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd -P)"

STACK_DIR="${STACK_DIR:-$REPO_ROOT/.standard-stack}"
CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-/media/jones/16TB1/cargo-targets/main}"
[ -d "$CARGO_TARGET_DIR" ] || CARGO_TARGET_DIR="${HOME}/.cache/kubernetes-rs-target"
BIN_DIR="${BIN_DIR:-$CARGO_TARGET_DIR/release-fast}"
KUBECONFIG_OUT="${KUBECONFIG_OUT:-$STACK_DIR/admin.conf}"
CERT_DIR="$REPO_ROOT/.kubernetes-rs/certs"          # scripts/generate-certs.sh output

ETCD_VERSION="${ETCD_VERSION:-3.6.6}"
FLANNEL_VERSION="${FLANNEL_VERSION:-v0.27.4}"
HOSTPATH_CSI_VERSION="${HOSTPATH_CSI_VERSION:-v1.17.0}"
PAUSE_IMAGE="registry.k8s.io/pause:3.10.1"          # kubeadm constants.PauseVersion

NODE_NAME="${NODE_NAME:-$(hostname | tr '[:upper:]' '[:lower:]')}"
NODE_IP="${NODE_IP:-$(ip -4 route get 1.1.1.1 2>/dev/null | sed -n 's/.* src \([0-9.]*\).*/\1/p' | head -n1)}"
POD_CIDR="10.244.0.0/16"                            # Flannel's default Network
NODE_CIDR_MASK=24
SERVICE_CIDR="10.96.0.0/12"
CLUSTER_DNS="10.96.0.10"                            # kube-dns Service IP in deploy/standard-stack/coredns.yaml
API="https://127.0.0.1:6443"

PKI_DIR="$STACK_DIR/pki"
RUN_DIR="$STACK_DIR/run"; LOG_DIR="$STACK_DIR/log"; ADDON_DIR="$STACK_DIR/addons"
TOOL_DIR="$STACK_DIR/bin"
CONTAINERD_SOCK="/run/kubernetes-rs-standard/containerd.sock"
KUBELET_ROOT="/var/lib/kubelet"                     # standard CSI manifests hardcode this
CONFORMANCE_RUNNER="${CONFORMANCE_RUNNER:-suite}"

log()  { printf '\033[0;32m==>\033[0m %s\n' "$*"; }
warn() { printf '\033[1;33mWARN\033[0m %s\n' "$*" >&2; }
die()  { printf '\033[0;31mERROR\033[0m %s\n' "$*" >&2; exit 1; }
need_root() { [ "$(id -u)" -eq 0 ] || die "'$1' needs root (containerd, kubelet, kube-proxy, iptables). Re-run as root on a disposable host."; }
need_cmd()  { command -v "$1" >/dev/null 2>&1 || die "missing command: $1"; }
kc() { kubectl --kubeconfig "$KUBECONFIG_OUT" "$@"; }

# --- process helpers --------------------------------------------------------
pidfile() { echo "$RUN_DIR/$1.pid"; }
is_running() { local p; p="$(cat "$(pidfile "$1")" 2>/dev/null)" || return 1; kill -0 "$p" 2>/dev/null; }
start_proc() {  # start_proc <name> <cmd...>   (env is inherited from the caller)
  local name="$1"; shift
  if is_running "$name"; then log "$name already running"; return 0; fi
  mkdir -p "$RUN_DIR" "$LOG_DIR"
  setsid nohup "$@" >>"$LOG_DIR/$name.log" 2>&1 </dev/null &
  echo $! >"$(pidfile "$name")"
  log "started $name (pid $(cat "$(pidfile "$name")"), log $LOG_DIR/$name.log)"
}
stop_proc() {
  local name="$1" p
  p="$(cat "$(pidfile "$name")" 2>/dev/null)" || return 0
  if kill -0 "$p" 2>/dev/null; then
    kill "$p" 2>/dev/null || true
    for _ in $(seq 1 30); do kill -0 "$p" 2>/dev/null || break; sleep 1; done
    kill -9 "$p" 2>/dev/null || true
    log "stopped $name"
  fi
  rm -f "$(pidfile "$name")"
}
wait_for() {  # wait_for <desc> <timeout-s> <cmd...>
  local desc="$1" t="$2"; shift 2
  local end=$((SECONDS + t))
  until "$@" >/dev/null 2>&1; do
    [ "$SECONDS" -lt "$end" ] || die "timed out after ${t}s waiting for $desc"
    sleep 2
  done
  log "$desc: ok"
}

# --- fetch ------------------------------------------------------------------
cmd_fetch() {
  need_cmd curl; need_cmd tar; need_cmd git
  mkdir -p "$TOOL_DIR" "$ADDON_DIR"
  # A downloaded artifact is reused only when it was fetched at the requested version
  # (a "<artifact>.version" stamp beside it); a changed *_VERSION re-downloads it.
  stamp_ok() { [ "$(cat "$1.version" 2>/dev/null)" = "$2" ]; }
  if [ ! -x "$TOOL_DIR/etcd" ] || ! stamp_ok "$TOOL_DIR/etcd" "$ETCD_VERSION"; then
    local arch; case "$(uname -m)" in x86_64) arch=amd64 ;; aarch64) arch=arm64 ;; *) die "unsupported arch $(uname -m)";; esac
    local base="https://github.com/etcd-io/etcd/releases/download/v${ETCD_VERSION}"
    local tgz="etcd-v${ETCD_VERSION}-linux-${arch}.tar.gz" tmp; tmp="$(mktemp -d)"
    log "downloading etcd v${ETCD_VERSION}"
    curl -fsSL -o "$tmp/$tgz" "$base/$tgz"
    curl -fsSL -o "$tmp/SHA256SUMS" "$base/SHA256SUMS"
    (cd "$tmp" && grep " $tgz\$" SHA256SUMS | sha256sum -c -) || die "etcd checksum mismatch"
    tar -xzf "$tmp/$tgz" -C "$tmp"
    install -m0755 "$tmp/etcd-v${ETCD_VERSION}-linux-${arch}/etcd" "$tmp/etcd-v${ETCD_VERSION}-linux-${arch}/etcdctl" "$TOOL_DIR/"
    printf '%s' "$ETCD_VERSION" >"$TOOL_DIR/etcd.version"
    rm -rf "$tmp"
  fi
  if [ ! -s "$ADDON_DIR/kube-flannel.yml" ] || ! stamp_ok "$ADDON_DIR/kube-flannel.yml" "$FLANNEL_VERSION"; then
    log "downloading Flannel ${FLANNEL_VERSION} manifest"
    curl -fsSL -o "$ADDON_DIR/kube-flannel.yml" \
      "https://github.com/flannel-io/flannel/releases/download/${FLANNEL_VERSION}/kube-flannel.yml"
    printf '%s' "$FLANNEL_VERSION" >"$ADDON_DIR/kube-flannel.yml.version"
  fi
  if [ ! -d "$ADDON_DIR/csi-driver-host-path/.git" ] || ! stamp_ok "$ADDON_DIR/csi-driver-host-path" "$HOSTPATH_CSI_VERSION"; then
    log "cloning csi-driver-host-path ${HOSTPATH_CSI_VERSION}"
    rm -rf "$ADDON_DIR/csi-driver-host-path"
    git clone --quiet --depth 1 --branch "$HOSTPATH_CSI_VERSION" \
      https://github.com/kubernetes-csi/csi-driver-host-path.git "$ADDON_DIR/csi-driver-host-path"
    printf '%s' "$HOSTPATH_CSI_VERSION" >"$ADDON_DIR/csi-driver-host-path.version"
  fi
  log "fetch done ($TOOL_DIR, $ADDON_DIR)"
}

# --- build ------------------------------------------------------------------
cmd_build() {
  # Local rule (CLAUDE.local.md): make build-fast, never cargo build --release.
  export CARGO_TARGET_DIR CARGO_INCREMENTAL=1 RUSTC_WRAPPER=
  local b args=()
  for b in api-server scheduler controller-manager kubelet kube-proxy; do args+=(-p "kubernetes-rs-$b" --bin "$b"); done
  (cd "$REPO_ROOT" && make build-fast ARGS="${args[*]}") \
    || die "build failed"
}

# --- preflight --------------------------------------------------------------
cmd_preflight() {
  local bad=0; miss() { warn "$*"; bad=1; }
  for c in containerd crun kubectl iptables ip curl openssl; do command -v "$c" >/dev/null || miss "missing command: $c"; done
  for b in api-server scheduler controller-manager kubelet kube-proxy; do [ -x "$BIN_DIR/$b" ] || miss "missing $BIN_DIR/$b (run: build)"; done
  [ -x "$TOOL_DIR/etcd" ] || miss "missing $TOOL_DIR/etcd (run: fetch)"
  for p in bridge host-local loopback portmap; do [ -x "/opt/cni/bin/$p" ] || miss "missing CNI plugin /opt/cni/bin/$p (install containernetworking-plugins; Flannel's init container adds only 'flannel')"; done
  [ -n "$NODE_IP" ] || miss "cannot detect NODE_IP; set it"
  # containerd 2.x writes a newer OCI runtime-spec version than distro crun
  # understands: crun 1.14.1 (Ubuntu 24.04) fails every container with "unknown
  # version specified"; crun 1.32 works. 1.20 is the floor we ask for; only those
  # two versions were actually tried.
  if command -v crun >/dev/null; then
    local crun_v; crun_v="$(crun --version 2>/dev/null | awk 'NR==1{print $3}')"
    [ -n "$crun_v" ] && [ "$(printf '%s\n1.20\n' "$crun_v" | sort -V | head -1)" = "1.20" ] \
      || miss "crun >= 1.20 expected (found '${crun_v:-unknown}'); older crun rejects containerd 2.x's OCI spec"
  fi
  case "$(containerd --version 2>/dev/null | awk '{print $3}')" in v2.*) ;; *) miss "containerd 2.x expected (config version 3 in deploy/containerd/config.toml)";; esac
  if [ "$(id -u)" -eq 0 ]; then
    for m in overlay br_netfilter vxlan; do modprobe "$m" 2>/dev/null || miss "kernel module $m unavailable"; done
    [ -z "$(ls -A /etc/cni/net.d 2>/dev/null)" ] || warn "/etc/cni/net.d is not empty; other CNI configs there can win over Flannel's"
    if swapon --noheadings 2>/dev/null | grep -q .; then warn "swap is on (kubelet runs with --fail-swap-on=false)"; fi
    if pgrep -x dockerd >/dev/null; then warn "dockerd is running; its iptables rules interact with kube-proxy/Flannel"; fi
  else
    warn "not root: kernel-module and /etc/cni checks skipped"
  fi
  if [ "$bad" -eq 0 ]; then log "preflight ok"; else die "preflight failed"; fi
}

# --- up ---------------------------------------------------------------------
write_containerd_config() {
  mkdir -p "$STACK_DIR/containerd" "$(dirname "$CONTAINERD_SOCK")"
  # Same CRI settings as deploy/containerd/config.toml (crun, cgroupfs), re-pathed
  # so this instance never touches a system containerd; CNI dirs stay standard.
  sed -e "s|^root = .*|root = \"$STACK_DIR/containerd/root\"|" \
      -e "s|^state = .*|state = \"/run/kubernetes-rs-standard/containerd\"|" \
      -e "s|address = \"/run/containerd/containerd.sock\"|address = \"$CONTAINERD_SOCK\"|" \
      -e "s|sandbox = 'registry.k8s.io/pause:[^']*'|sandbox = '$PAUSE_IMAGE'|" \
      -e "s|stream_server_address = '0.0.0.0'|stream_server_address = '127.0.0.1'|" \
      "$REPO_ROOT/deploy/containerd/config.toml" >"$STACK_DIR/containerd/config.toml"
  cat >"$STACK_DIR/crictl.yaml" <<EOF
runtime-endpoint: unix://$CONTAINERD_SOCK
image-endpoint: unix://$CONTAINERD_SOCK
EOF
}

# Client PKI, kubeadm parity (cmd/kubeadm/app/constants: AdminKubeConfig is
# CN=kubernetes-admin/O=system:masters; the kubelet is CN=system:node:<name>/
# O=system:nodes, which the Node authorizer + NodeRestriction admission key on).
# Signed by the cluster CA from scripts/generate-certs.sh. Scheduler,
# controller-manager and kube-proxy reuse the kubeconfigs generate-certs.sh
# already emits (CN=system:kube-scheduler, system:kube-controller-manager,
# system:kube-proxy), which match the bootstrap RBAC bindings.
issue_client_cert() {  # issue_client_cert <file-stem> <CN> <O>
  local stem="$PKI_DIR/$1"
  mkdir -p "$PKI_DIR"
  openssl ecparam -name prime256v1 -genkey -noout -out "$stem.key"
  openssl req -new -key "$stem.key" -subj "/CN=$2/O=$3" -out "$stem.csr"
  openssl x509 -req -in "$stem.csr" -CA "$CERT_DIR/ca.crt" -CAkey "$CERT_DIR/ca.key" -CAcreateserial \
    -out "$stem.crt" -days 365 -extfile <(printf 'extendedKeyUsage = clientAuth\n') 2>/dev/null
  rm -f "$stem.csr"
}
write_kubeconfig() {  # write_kubeconfig <path> <user> <cert> <key>
  cat >"$1" <<EOF
apiVersion: v1
kind: Config
clusters:
- name: standard-stack
  cluster: {server: $API, certificate-authority: $CERT_DIR/ca.crt}
users:
- name: $2
  user: {client-certificate: $3, client-key: $4}
contexts:
- name: $2@standard-stack
  context: {cluster: standard-stack, user: $2}
current-context: $2@standard-stack
EOF
  chmod 600 "$1"
}
write_client_credentials() {
  [ -f "$PKI_DIR/admin.crt" ] || issue_client_cert admin kubernetes-admin system:masters
  write_kubeconfig "$KUBECONFIG_OUT" kubernetes-admin "$PKI_DIR/admin.crt" "$PKI_DIR/admin.key"
  # The CN embeds the node name, so reissue when NODE_NAME changed.
  if [ ! -f "$PKI_DIR/kubelet.crt" ] || ! openssl x509 -in "$PKI_DIR/kubelet.crt" -noout -subject | grep -q "CN *= *system:node:$NODE_NAME\\b"; then
    issue_client_cert kubelet "system:node:$NODE_NAME" system:nodes
  fi
  write_kubeconfig "$STACK_DIR/kubelet.conf" "system:node:$NODE_NAME" "$PKI_DIR/kubelet.crt" "$PKI_DIR/kubelet.key"
}

host_sysctls() {
  sysctl -qw net.ipv4.ip_forward=1 net.bridge.bridge-nf-call-iptables=1 net.bridge.bridge-nf-call-ip6tables=1 \
    fs.inotify.max_user_instances=1024 fs.inotify.max_user_watches=1048576 || true
  # Pod volumes must propagate to CSI node plugin containers (mountPropagation:
  # Bidirectional on /var/lib/kubelet/pods), as on any kubeadm node.
  mkdir -p "$KUBELET_ROOT"
  mountpoint -q "$KUBELET_ROOT" || mount --bind "$KUBELET_ROOT" "$KUBELET_ROOT"
  mount --make-rshared "$KUBELET_ROOT"
}

# etcd PKI, as kubeadm lays it out (cmd/kubeadm/app/phases/certs: etcd/ca, etcd/server,
# etcd/peer, apiserver-etcd-client): its own CA, a server+peer cert for loopback, and a
# client cert for the API server. Client and peer certificates are required.
ETCD_PKI="$STACK_DIR/etcd-pki"
etcd_pki() {
  [ -s "$ETCD_PKI/ca.crt" ] && return 0
  need_cmd openssl; mkdir -p "$ETCD_PKI"
  openssl req -x509 -newkey rsa:2048 -nodes -days 3650 -subj "/CN=etcd-ca" \
    -keyout "$ETCD_PKI/ca.key" -out "$ETCD_PKI/ca.crt" 2>/dev/null
  printf 'subjectAltName=DNS:localhost,IP:127.0.0.1,IP:::1\nextendedKeyUsage=serverAuth,clientAuth\n' >"$ETCD_PKI/san.cnf"
  openssl req -newkey rsa:2048 -nodes -subj "/CN=standard-stack" -keyout "$ETCD_PKI/server.key" -out "$ETCD_PKI/server.csr" 2>/dev/null
  openssl x509 -req -in "$ETCD_PKI/server.csr" -CA "$ETCD_PKI/ca.crt" -CAkey "$ETCD_PKI/ca.key" -CAcreateserial \
    -days 3650 -extfile "$ETCD_PKI/san.cnf" -out "$ETCD_PKI/server.crt" 2>/dev/null
  printf 'extendedKeyUsage=clientAuth\n' >"$ETCD_PKI/client.cnf"
  openssl req -newkey rsa:2048 -nodes -subj "/CN=kube-apiserver-etcd-client" -keyout "$ETCD_PKI/apiserver-etcd-client.key" -out "$ETCD_PKI/client.csr" 2>/dev/null
  openssl x509 -req -in "$ETCD_PKI/client.csr" -CA "$ETCD_PKI/ca.crt" -CAkey "$ETCD_PKI/ca.key" -CAcreateserial \
    -days 3650 -extfile "$ETCD_PKI/client.cnf" -out "$ETCD_PKI/apiserver-etcd-client.crt" 2>/dev/null
  chmod 600 "$ETCD_PKI"/*.key
}
etcdctl_tls() { "$TOOL_DIR/etcdctl" --endpoints=https://127.0.0.1:2379 --cacert "$ETCD_PKI/ca.crt" \
  --cert "$ETCD_PKI/apiserver-etcd-client.crt" --key "$ETCD_PKI/apiserver-etcd-client.key" "$@"; }

cmd_up() {
  need_root up; cmd_preflight
  mkdir -p "$RUN_DIR" "$LOG_DIR" "$STACK_DIR/etcd"
  host_sysctls
  [ -f "$CERT_DIR/ca.crt" ] || { log "generating PKI (scripts/generate-certs.sh)"; bash "$SCRIPT_DIR/generate-certs.sh"; }

  etcd_pki
  # Flags as kubeadm's etcd static pod (cmd/kubeadm/app/phases/etcd/local.go getEtcdCommand):
  # a one-member cluster named by --initial-cluster, TLS with client-cert auth on both ports.
  start_proc etcd "$TOOL_DIR/etcd" --name standard-stack --data-dir "$STACK_DIR/etcd" \
    --listen-client-urls https://127.0.0.1:2379 --advertise-client-urls https://127.0.0.1:2379 \
    --listen-peer-urls https://127.0.0.1:2380 --initial-advertise-peer-urls https://127.0.0.1:2380 \
    --initial-cluster standard-stack=https://127.0.0.1:2380 --initial-cluster-state new \
    --cert-file "$ETCD_PKI/server.crt" --key-file "$ETCD_PKI/server.key" --client-cert-auth=true --trusted-ca-file "$ETCD_PKI/ca.crt" \
    --peer-cert-file "$ETCD_PKI/server.crt" --peer-key-file "$ETCD_PKI/server.key" --peer-client-cert-auth=true --peer-trusted-ca-file "$ETCD_PKI/ca.crt" \
    --auto-compaction-mode=periodic --auto-compaction-retention=5m
  wait_for "etcd" 60 etcdctl_tls endpoint health

  write_containerd_config
  start_proc containerd containerd --config "$STACK_DIR/containerd/config.toml"
  wait_for "containerd CRI socket" 60 test -S "$CONTAINERD_SOCK"

  export CONTAINER_RUNTIME_ENDPOINT="unix://$CONTAINERD_SOCK"
  KUBERNETES_RS_NO_DEFAULT_STORAGE_CLASS=1 RUST_LOG=info \
  start_proc api-server "$BIN_DIR/api-server" \
    --bind-address 0.0.0.0:6443 --advertise-address "$NODE_IP" --allow-privileged=true \
    --kubelet-preferred-address-types InternalIP,Hostname --enable-aggregator-routing=true \
    --service-cluster-ip-range "$SERVICE_CIDR" \
    --service-account-issuer https://kubernetes.default.svc.cluster.local \
    --service-account-key-file "$CERT_DIR/sa.pub" --service-account-signing-key-file "$CERT_DIR/sa.key" \
    --service-account-jwks-uri https://kubernetes.default.svc.cluster.local/openid/v1/jwks \
    --etcd-servers https://127.0.0.1:2379 --etcd-cafile "$ETCD_PKI/ca.crt" \
    --etcd-certfile "$ETCD_PKI/apiserver-etcd-client.crt" --etcd-keyfile "$ETCD_PKI/apiserver-etcd-client.key" \
    --enable-admission-plugins NodeRestriction \
    --tls --tls-cert-file "$CERT_DIR/api-server.crt" --tls-key-file "$CERT_DIR/api-server.key" \
    --client-ca-file "$CERT_DIR/ca.crt" \
    --proxy-client-cert-file "$CERT_DIR/front-proxy-client.crt" --proxy-client-key-file "$CERT_DIR/front-proxy-client.key" \
    --requestheader-client-ca-file "$CERT_DIR/front-proxy-ca.crt" --requestheader-allowed-names front-proxy-client \
    --requestheader-username-headers X-Remote-User --requestheader-group-headers X-Remote-Group \
    --requestheader-extra-headers-prefix X-Remote-Extra- \
    --authorization-mode Node,RBAC --log-level info
  write_client_credentials
  wait_for "api-server /readyz" 120 kc get --raw /readyz

  start_proc scheduler "$BIN_DIR/scheduler" --api-server-url "$API" --kubeconfig "$CERT_DIR/scheduler.conf" --interval 1

  # Node IPAM (--allocate-node-cidrs) hands the node its spec.podCIDR; Flannel's
  # --kube-subnet-mgr reads it. No --csi-* flags: CSI is the stock sidecars.
  # --attach-detach-controller creates the VolumeAttachments the stock
  # external-attacher fulfils; upstream runs that controller by default, ours is
  # opt-in (cli.rs: default false).
  start_proc controller-manager "$BIN_DIR/controller-manager" \
    --api-server-url "$API" --kubeconfig "$CERT_DIR/controller-manager.conf" --sync-interval 5 \
    --root-ca-file "$CERT_DIR/ca.crt" --service-account-private-key-file "$CERT_DIR/sa.key" \
    --cluster-signing-cert-file "$CERT_DIR/ca.crt" --cluster-signing-key-file "$CERT_DIR/ca.key" \
    --allocate-node-cidrs --cluster-cidr "$POD_CIDR" --node-cidr-mask-size "$NODE_CIDR_MASK" \
    --service-cluster-ip-range "$SERVICE_CIDR" \
    --use-service-account-credentials=true --controllers='*,bootstrapsigner,tokencleaner' \
    --attach-detach-controller

  local resolv=/etc/resolv.conf
  [ -f /run/systemd/resolve/resolv.conf ] && resolv=/run/systemd/resolve/resolv.conf   # kubeadm: avoid the 127.0.0.53 stub loop
  # --volume-dir is the kubelet root itself so pod volumes live in the standard
  # <root>/pods/<uid>/volumes/... (kubelet_getters.go getPodsDir). Stock CSI node
  # plugins hostPath-mount /var/lib/kubelet/pods; our default (<root>/volumes/pods)
  # is invisible to them and NodePublishVolume fails with ENOENT.
  RUST_LOG=info RUST_MIN_STACK=8388608 CONTAINERD_STREAM_HOST=127.0.0.1 \
  start_proc kubelet "$BIN_DIR/kubelet" \
    --hostname-override "$NODE_NAME" --node-ip "$NODE_IP" --fail-swap-on=false \
    --api-server-url "$API" --kubeconfig "$STACK_DIR/kubelet.conf" \
    --root-dir "$KUBELET_ROOT" --volume-dir "$KUBELET_ROOT" \
    --cluster-dns "$CLUSTER_DNS" --resolv-conf "$resolv" --metrics-port 10250 --sync-interval 3
  wait_for "node $NODE_NAME registered" 120 kc get node "$NODE_NAME"

  # No --configure-node-network: that agent writes a bridge conflist and would
  # fight Flannel for /etc/cni/net.d.
  RUST_LOG=info \
  start_proc kube-proxy "$BIN_DIR/kube-proxy" \
    --node-name "$NODE_NAME" --api-server-url "$API" --kubeconfig "$CERT_DIR/kube-proxy.conf" \
    --conntrack-max-per-core 0 --cluster-cidr "$POD_CIDR"
  log "control plane up; admin kubeconfig: $KUBECONFIG_OUT"
}

# --- addons -----------------------------------------------------------------
cmd_addons() {
  need_cmd kubectl; [ -s "$ADDON_DIR/kube-flannel.yml" ] || die "run: fetch"
  # No bootstrap-cluster.yaml: with authn/authz on, the api-server seeds the
  # system namespaces, priority classes, the kubernetes Service and the default
  # RBAC roles itself (crates/apiserver-bootstrap), as upstream does. Applying
  # the compose stack's trimmed roles over them would be wrong.
  kc label node "$NODE_NAME" node-role.kubernetes.io/control-plane= --overwrite

  # TEMPORARY WORKAROUND, not upstream behaviour (#4857). The controller-manager is
  # started with kubeadm's --use-service-account-credentials=true, so upstream
  # authenticates each controller as its own system:controller:<name> SA and keeps
  # the system:kube-controller-manager role narrow. Ours accepts and ignores the
  # flag (cli.rs, use_service_account_credentials), so every controller runs as the
  # one narrow identity and is Forbidden. Until per-controller SA credentials are
  # ported, give that identity cluster-admin so the rest of the stack can be
  # exercised, then delete this binding and re-run to see the per-controller roles
  # (cmd/kubeadm/app/phases/controlplane/manifests.go:338-339).
  kc create clusterrolebinding standard-stack-controller-manager-admin \
    --clusterrole=cluster-admin --user=system:kube-controller-manager --dry-run=client -o yaml | kc apply -f -

  log "Flannel ${FLANNEL_VERSION} (stock manifest, vxlan, Network $POD_CIDR)"
  kc apply -f "$ADDON_DIR/kube-flannel.yml"
  wait_for "node podCIDR" 120 bash -c "[ -n \"\$(kubectl --kubeconfig '$KUBECONFIG_OUT' get node '$NODE_NAME' -o jsonpath='{.spec.podCIDR}')\" ]"

  log "CoreDNS (deploy/standard-stack/coredns.yaml)"
  kc apply -f "$REPO_ROOT/deploy/standard-stack/coredns.yaml"

  # deploy.sh inspects the plugin pods right after creating them, so the node
  # must be schedulable first, which needs the CNI config Flannel just wrote.
  wait_for "node Ready (CNI up)" 300 bash -c "kubectl --kubeconfig '$KUBECONFIG_OUT' get node '$NODE_NAME' -o jsonpath='{.status.conditions[?(@.type==\"Ready\")].status}' | grep -q True"

  log "csi-driver-host-path ${HOSTPATH_CSI_VERSION}"
  local d="$ADDON_DIR/csi-driver-host-path"
  # Upstream's own deploy script: snapshot CRDs + snapshot-controller, sidecar
  # RBAC, the plugin StatefulSet and the CSIDriver object. It uses the current
  # kubectl context, so point it at our kubeconfig.
  (cd "$d" && KUBECONFIG="$KUBECONFIG_OUT" bash deploy/kubernetes-latest/deploy.sh)
  kc apply -f "$d/examples/csi-storageclass.yaml"
  kc annotate storageclass csi-hostpath-sc storageclass.kubernetes.io/is-default-class=true --overwrite
}

cmd_wait() {
  wait_for "node Ready" 300 bash -c "kubectl --kubeconfig '$KUBECONFIG_OUT' get node '$NODE_NAME' -o jsonpath='{.status.conditions[?(@.type==\"Ready\")].status}' | grep -q True"
  wait_for "Flannel DaemonSet" 300 kc -n kube-flannel rollout status ds/kube-flannel-ds --timeout=5s
  wait_for "CoreDNS" 300 kc -n kube-system rollout status deploy/coredns --timeout=5s
  wait_for "hostpath CSI plugin" 300 kc rollout status sts/csi-hostpathplugin --timeout=5s
  wait_for "CSINode lists the hostpath driver" 120 bash -c "kubectl --kubeconfig '$KUBECONFIG_OUT' get csinode '$NODE_NAME' -o jsonpath='{.spec.drivers[*].name}' | grep -q hostpath.csi.k8s.io"
  kc get nodes -o wide; kc get pods -A
}

# --- conformance ------------------------------------------------------------
cmd_conformance() {
  need_cmd hydrophone
  local out; out="$STACK_DIR/conformance-$(date +%Y%m%d-%H%M%S)"; mkdir -p "$out"
  export KUBECONFIG="$KUBECONFIG_OUT"
  # The existing runners' preflight is compose-specific (rhino, docker exec), so
  # it is skipped here; 'wait' above is this stack's health gate.
  case "$CONFORMANCE_RUNNER" in
    suite)      bash "$SCRIPT_DIR/conformance-suite-run.sh" --kubeconfig "$KUBECONFIG_OUT" --skip-preflight --output-dir "$out" "$@" ;;
    hydrophone) if [ "$#" -gt 0 ]; then hydrophone --kubeconfig "$KUBECONFIG_OUT" --output-dir "$out" --parallel 2 "$@"; else hydrophone --conformance --kubeconfig "$KUBECONFIG_OUT" --output-dir "$out" --parallel 2; fi ;;
    *) die "CONFORMANCE_RUNNER must be suite|hydrophone" ;;
  esac
  log "results in $out"
}

# --- status / logs / down ---------------------------------------------------
COMPONENTS=(kube-proxy kubelet controller-manager scheduler api-server containerd etcd)  # stop order
cmd_status() {
  local c; for c in etcd containerd api-server scheduler controller-manager kubelet kube-proxy; do
    if is_running "$c"; then printf '%-20s running (pid %s)\n' "$c" "$(cat "$(pidfile "$c")")"; else printf '%-20s stopped\n' "$c"; fi
  done
  if [ -f "$KUBECONFIG_OUT" ]; then kc get nodes -o wide 2>&1 | head; kc get pods -A 2>&1 | head -40; fi
}
cmd_logs() { [ -n "${1:-}" ] || die "usage: logs <component>"; tail -n "${LINES_TAIL:-200}" -f "$LOG_DIR/$1.log"; }
cmd_down() {
  need_root down
  local c; for c in "${COMPONENTS[@]}"; do stop_proc "$c"; done
  # Pod sandboxes are children of containerd-shim processes that outlive it.
  pkill -f "containerd-shim.*$STACK_DIR/containerd" 2>/dev/null || true
}
cmd_purge() {
  need_root purge; cmd_down
  umount -R "$KUBELET_ROOT" 2>/dev/null || true
  rm -rf "$STACK_DIR/etcd" "$STACK_DIR/containerd/root" "$KUBELET_ROOT" "$LOG_DIR" "$RUN_DIR" \
         /etc/cni/net.d/10-flannel.conflist /run/flannel
  ip link del flannel.1 2>/dev/null || true; ip link del cni0 2>/dev/null || true
  log "purged (kube-proxy iptables chains remain until reboot or 'kube-proxy --cleanup')"
}

case "${1:-}" in
  fetch) cmd_fetch ;; build) cmd_build ;; preflight) cmd_preflight ;; up) cmd_up ;;
  addons) cmd_addons ;; wait) cmd_wait ;; conformance) shift; cmd_conformance "$@" ;;
  status) cmd_status ;; logs) shift; cmd_logs "$@" ;; down) cmd_down ;; purge) cmd_purge ;;
  all) cmd_fetch; cmd_build; cmd_up; cmd_addons; cmd_wait; cmd_conformance ;;
  -h|--help|help|"") sed -n '2,41p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//' ;;
  *) die "unknown command: $1 (try --help)" ;;
esac

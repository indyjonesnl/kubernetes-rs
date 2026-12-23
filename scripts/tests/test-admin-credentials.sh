#!/usr/bin/env bash
# The administrator credentials of the shipped stacks are kubeadm's. Run with:
#   bash scripts/tests/test-admin-credentials.sh
# 1. scripts/generate-certs.sh issues admin.conf, super-admin.conf and
#    apiserver-kubelet-client with the identities of
#    cmd/kubeadm/app/phases/kubeconfig/kubeconfig.go (getKubeConfigSpecsBase) and
#    phases/certs/certlist.go (KubeadmCertKubeletClient), and reissues an
#    admin certificate an earlier version put in system:masters.
# 2. scripts/ensure-admin-rbac.sh creates the bindings as
#    EnsureAdminClusterRoleBindingImpl does: with admin.conf, and with
#    super-admin.conf when that is forbidden.
set -euo pipefail
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
fail=0
ok() { echo "PASS: $1"; }
bad() { echo "FAIL: $1"; fail=1; }

mkdir -p "$tmp/scripts"
cp "$REPO_ROOT/scripts/generate-certs.sh" "$tmp/scripts/"
certs="$tmp/.kubernetes-rs/certs"
generate() { bash "$tmp/scripts/generate-certs.sh" >/dev/null 2>&1; }
subject() { openssl x509 -in "$certs/$1.crt" -noout -subject -nameopt compat | sed 's/^subject= *//'; }
expect() {
  [ "$(subject "$1")" = "$2" ] && ok "$1 is $2" || bad "$1 is $(subject "$1"), want $2"
}
embeds() {
  [ "$(sed -n 's/^ *client-certificate-data: //p' "$certs/$1.conf" | base64 -d)" = "$(cat "$certs/$2.crt")" ] \
    && ok "$1.conf embeds $2.crt" || bad "$1.conf does not embed $2.crt"
}

generate
expect admin "/CN=kubernetes-admin/O=kubeadm:cluster-admins"
expect super-admin "/CN=kubernetes-super-admin/O=system:masters"
expect apiserver-kubelet-client "/CN=kube-apiserver-kubelet-client"
embeds admin admin
embeds super-admin super-admin

# kubeadm's file modes: keys and kubeconfigs 0600, certificates 0644.
modes() {
  local f want wrong=""
  for f in "$certs"/*.key "$certs"/*.conf "$certs"/*.crt "$certs"/*.pub; do
    case "$f" in *.key | *.conf) want=600 ;; *) want=644 ;; esac
    [ "$(stat -c %a "$f")" = "$want" ] || wrong="$wrong ${f##*/}=$(stat -c %a "$f")"
  done
  [ -z "$wrong" ] && ok "$1" || bad "$1:$wrong"
}
modes "new keys and kubeconfigs are private"
chmod 664 "$certs"/*
generate
modes "a rerun restricts files an earlier version left readable"

# An admin certificate from before this layout.
openssl req -new -key "$certs/admin.key" -subj "/CN=kubernetes-admin/O=system:masters" -out "$tmp/old.csr"
openssl x509 -req -in "$tmp/old.csr" -CA "$certs/ca.crt" -CAkey "$certs/ca.key" -CAcreateserial \
  -out "$certs/admin.crt" -days 1 2>/dev/null
generate
expect admin "/CN=kubernetes-admin/O=kubeadm:cluster-admins"
embeds admin admin

# generate-kubeconfig.sh embeds the administrator key, also over an older file.
cp "$REPO_ROOT/scripts/generate-kubeconfig.sh" "$tmp/scripts/"
: >"$tmp/config" && chmod 644 "$tmp/config"
bash "$tmp/scripts/generate-kubeconfig.sh" "$tmp/config" >/dev/null
[ "$(stat -c %a "$tmp/config") $(stat -c %a "$tmp/config.bak")" = "600 600" ] \
  && ok "generate-kubeconfig.sh restricts an existing kubeconfig and its backup" \
  || bad "generate-kubeconfig.sh left $(stat -c '%n=%a' "$tmp/config" "$tmp/config.bak")"

# A kubectl that records each call and forbids admin.conf to create the binding.
cat >"$tmp/kubectl" <<'FAKE'
#!/usr/bin/env bash
conf=""
args=("$@")
for ((i = 0; i < ${#args[@]}; i++)); do
  [ "${args[$i]}" = "--kubeconfig" ] && conf="$(basename "${args[$((i + 1))]}")"
done
case " $* " in *" config view "*) echo https://127.0.0.1:6443; exit 0 ;; esac
manifest="$(cat)"
name="$(sed -n 's/^  name: //p' <<<"$manifest" | head -1)"
verb=create
case " $* " in *" apply "*) verb=apply ;; esac
echo "$conf $verb $name" >>"$CALLS"
if [ "$conf $verb $name" = "admin.conf create kubeadm:cluster-admins" ] && [ -n "${FORBID:-}" ]; then
  echo 'Error from server (Forbidden): clusterrolebindings is forbidden' >&2
  exit 1
fi
FAKE
chmod +x "$tmp/kubectl"
run_ensure() {
  : >"$tmp/calls"
  CALLS="$tmp/calls" FORBID="$1" KUBECTL="$tmp/kubectl" CERT_DIR="$certs" KUBECONFIG="$certs/admin.conf" \
    bash "$REPO_ROOT/scripts/ensure-admin-rbac.sh" >/dev/null
}
calls_are() {
  [ "$(cat "$tmp/calls")" = "$1" ] && ok "$2" || { bad "$2"; cat "$tmp/calls"; }
}
run_ensure 1
calls_are "admin.conf create kubeadm:cluster-admins
super-admin.conf create kubeadm:cluster-admins
admin.conf apply kubeadm:apiserver-kubelet-client" "forbidden admin.conf falls back to super-admin.conf"
run_ensure ""
calls_are "admin.conf create kubeadm:cluster-admins
admin.conf apply kubeadm:apiserver-kubelet-client" "a permitted admin.conf needs no super-admin"

exit "$fail"

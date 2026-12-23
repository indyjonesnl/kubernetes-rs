#!/usr/bin/env bash
# The RBAC `kubeadm init` adds on top of the bootstrap policy, for a stack whose
# api-server is up:
#
# - ClusterRoleBinding kubeadm:cluster-admins, which authorizes admin.conf
#   (cmd/kubeadm/app/phases/kubeconfig/kubeconfig.go
#   EnsureAdminClusterRoleBindingImpl: create it with admin.conf, and with
#   super-admin.conf when that is forbidden);
# - ClusterRoleBinding kubeadm:apiserver-kubelet-client, which lets the
#   api-server's kubelet client certificate use the kubelet API
#   (phases/bootstraptoken/node/tlsbootstrap.go AllowAPIServerToAccessKubeletAPI).
#
# Environment: KUBECONFIG (the administrator, default CERT_DIR/admin.conf),
# SUPER_ADMIN_KUBECONFIG (default CERT_DIR/super-admin.conf), CERT_DIR, KUBECTL,
# KUBECTL_FLAGS.
set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CERT_DIR="${CERT_DIR:-$PROJECT_ROOT/.kubernetes-rs/certs}"
KUBECTL="${KUBECTL:-kubectl}"
ADMIN="${KUBECONFIG:-$CERT_DIR/admin.conf}"
SUPER_ADMIN="${SUPER_ADMIN_KUBECONFIG:-$CERT_DIR/super-admin.conf}"
read -r -a FLAGS <<<"${KUBECTL_FLAGS:-}"

kc() { # kc <kubeconfig> <args...>
    local conf="$1"
    shift
    "$KUBECTL" --kubeconfig "$conf" ${FLAGS[@]+"${FLAGS[@]}"} "$@"
}

# The server the administrator talks to: a stack may publish it on another port
# than the one written into super-admin.conf.
SERVER="$(kc "$ADMIN" config view --minify -o 'jsonpath={.clusters[0].cluster.server}')"
case " ${KUBECTL_FLAGS:-} " in *" --server "*) SERVER="" ;; esac

admins_binding() {
    cat <<'YAML'
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: kubeadm:cluster-admins
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: cluster-admin
subjects:
- apiGroup: rbac.authorization.k8s.io
  kind: Group
  name: kubeadm:cluster-admins
YAML
}

# create_admins_binding <kubeconfig> <args...>: 0 when the binding exists, 2
# when the identity may not create it. Other errors are retried
# (kubeadm's KubernetesAPICall timeout, 1 minute).
create_admins_binding() {
    local out
    for _ in $(seq 30); do
        if out="$(admins_binding | kc "$@" create -f - 2>&1)"; then
            return 0
        fi
        case "$out" in
        *AlreadyExists* | *"already exists"*) return 0 ;;
        *Forbidden* | *forbidden*) return 2 ;;
        esac
        sleep 2
    done
    echo "unable to create ClusterRoleBinding kubeadm:cluster-admins: $out" >&2
    return 1
}

rc=0
create_admins_binding "$ADMIN" || rc=$?
if [ "$rc" = 2 ]; then
    if [ ! -f "$SUPER_ADMIN" ]; then
        echo "the ClusterRoleBinding kubeadm:cluster-admins is missing and there is no $SUPER_ADMIN to create it" >&2
        exit 1
    fi
    create_admins_binding "$SUPER_ADMIN" ${SERVER:+--server "$SERVER"}
elif [ "$rc" != 0 ]; then
    exit "$rc"
fi

kc "$ADMIN" apply -f - <<'YAML'
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: kubeadm:apiserver-kubelet-client
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: system:kubelet-api-admin
subjects:
- apiGroup: rbac.authorization.k8s.io
  kind: User
  name: kube-apiserver-kubelet-client
YAML

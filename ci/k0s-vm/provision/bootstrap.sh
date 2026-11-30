#!/bin/bash
# Runs once, as root, from cloud-init `runcmd` (microcompose `command:`).
# Output: /var/log/cloud-init-output.log. Re-runnable.
set -euo pipefail
K0S_VERSION="${K0S_VERSION:-v1.35.10+k0s.1}"
HELM_VERSION="${HELM_VERSION:-v3.16.4}"
LOCAL_PATH_VERSION="${LOCAL_PATH_VERSION:-v0.0.31}"
export DEBIAN_FRONTEND=noninteractive

apt-get update -q
apt-get install -y -q curl ca-certificates conntrack ipset iptables

# Kernel prerequisites: overlay/netfilter for pods, ip_vs* so jobs that test
# IPVS (kube-proxy ipvs mode) can load them inside this VM, not on the host.
cat > /etc/modules-load.d/ci-k0s.conf <<M
overlay
br_netfilter
ip_vs
ip_vs_rr
ip_vs_wrr
ip_vs_sh
nf_conntrack
vxlan
M
systemctl restart systemd-modules-load
cat > /etc/sysctl.d/99-ci-k0s.conf <<S
net.ipv4.ip_forward=1
net.bridge.bridge-nf-call-iptables=1
net.bridge.bridge-nf-call-ip6tables=1
fs.inotify.max_user_instances=8192
fs.inotify.max_user_watches=1048576
S
sysctl --system >/dev/null

if ! command -v k0s >/dev/null; then
  curl -sSfL https://get.k0s.sh | K0S_VERSION="$K0S_VERSION" sh
fi
mkdir -p /etc/k0s
install -m 644 /opt/ci-k0s/k0s.yaml /etc/k0s/k0s.yaml
if ! systemctl is-enabled k0scontroller >/dev/null 2>&1; then
  k0s install controller --single -c /etc/k0s/k0s.yaml
fi
systemctl start k0scontroller

if ! command -v helm >/dev/null; then
  curl -sSfL https://raw.githubusercontent.com/helm/helm/main/scripts/get-helm-3 | DESIRED_VERSION="$HELM_VERSION" bash
fi

export KUBECONFIG=/var/lib/k0s/pki/admin.conf
until k0s kubectl get nodes 2>/dev/null | grep -q ' Ready'; do sleep 5; done

# local-path-provisioner as the default StorageClass (replaces Cinder).
k0s kubectl apply -f "https://raw.githubusercontent.com/rancher/local-path-provisioner/${LOCAL_PATH_VERSION}/deploy/local-path-storage.yaml"
k0s kubectl patch storageclass local-path \
  -p '{"metadata":{"annotations":{"storageclass.kubernetes.io/is-default-class":"true"}}}'
# sccache dir shared (hostPath) by every runner pod; runner uid != root.
install -d -m 1777 /var/cache/sccache
echo "bootstrap done"

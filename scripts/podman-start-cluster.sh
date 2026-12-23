#!/bin/bash
# Start kubernetes-rs cluster using podman directly (bypasses podman-compose macOS issues)
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

cd "$PROJECT_ROOT"

# Ensure network exists
echo "Creating network..."
podman network create kubernetes-rs-network 2>&1 || echo "Network already exists"

# Stop and remove any existing containers
echo "Cleaning up existing containers..."
for container in kubernetes-rs-etcd kubernetes-rs-api-server kubernetes-rs-scheduler kubernetes-rs-controller-manager kubernetes-rs-kubelet kubernetes-rs-kubelet2 kubernetes-rs-kube-proxy; do
    podman stop "$container" 2>/dev/null || true
    podman rm "$container" 2>/dev/null || true
done

# Set volumes path
export KUBELET_VOLUMES_PATH=$(pwd)/.kubernetes-rs/volumes
echo "Using volumes path: $KUBELET_VOLUMES_PATH"

# Start etcd
echo "Starting etcd..."
podman run -d \
  --name kubernetes-rs-etcd \
  --network kubernetes-rs-network \
  --network-alias etcd \
  -p 2379:2379 -p 2380:2380 \
  -v kubernetes-rs-etcd-data:/etcd-data \
  -e ETCDCTL_API=3 \
  --health-cmd "/usr/local/bin/etcdctl --endpoints=http://localhost:2379 endpoint health" \
  --health-interval 10s \
  --health-timeout 5s \
  --health-retries 5 \
  quay.io/coreos/etcd:v3.5.17 \
  /usr/local/bin/etcd \
  --name=etcd \
  --data-dir=/etcd-data \
  --listen-client-urls=http://0.0.0.0:2379 \
  --advertise-client-urls=http://etcd:2379 \
  --listen-peer-urls=http://0.0.0.0:2380 \
  --auto-compaction-retention=10m \
  --auto-compaction-mode=periodic \
  --snapshot-count=5000 \
  --quota-backend-bytes=8589934592

# Wait for etcd to be healthy
echo "Waiting for etcd to be healthy..."
sleep 5
while ! podman healthcheck run kubernetes-rs-etcd 2>/dev/null; do
  echo "Waiting for etcd..."
  sleep 2
done
echo "etcd is healthy"

# Start API server
echo "Starting api-server..."
podman run -d \
  --name kubernetes-rs-api-server \
  --network kubernetes-rs-network \
  --network-alias api-server \
  -p 6443:6443 \
  -v ./.kubernetes-rs/certs:/etc/kubernetes/pki:ro \
  -v /var/run/docker.sock:/var/run/docker.sock:rw \
  -e RUST_LOG=info \
  -e DOCKER_HOST=unix:///var/run/docker.sock \
  localhost/kubernetes_rs_api-server \
  --bind-address 0.0.0.0:6443 \
  --enable-aggregator-routing=true \
  --etcd-servers http://etcd:2379 \
  --tls \
  --tls-cert-file /etc/kubernetes/pki/api-server.crt \
  --tls-key-file /etc/kubernetes/pki/api-server.key \
  --client-ca-file /etc/kubernetes/pki/ca.crt \
  --proxy-client-cert-file /etc/kubernetes/pki/front-proxy-client.crt --proxy-client-key-file /etc/kubernetes/pki/front-proxy-client.key \
  --requestheader-client-ca-file /etc/kubernetes/pki/front-proxy-ca.crt \
  --requestheader-allowed-names front-proxy-client \
  --requestheader-username-headers X-Remote-User \
  --requestheader-group-headers X-Remote-Group \
  --requestheader-extra-headers-prefix X-Remote-Extra- \
  --authorization-mode=Node,RBAC \
  --kubelet-client-certificate /etc/kubernetes/pki/apiserver-kubelet-client.crt \
  --kubelet-client-key /etc/kubernetes/pki/apiserver-kubelet-client.key \
  --log-level info

# Wait for api-server to start
echo "Waiting for api-server..."
sleep 3

# Start scheduler
echo "Starting scheduler..."
podman run -d \
  --name kubernetes-rs-scheduler \
  --network kubernetes-rs-network \
  -v ./.kubernetes-rs/certs:/etc/kubernetes/pki:ro \
  -e RUST_LOG=info \
  localhost/kubernetes_rs_scheduler \
  --api-server-url https://api-server:6443 \
  --kubeconfig /etc/kubernetes/pki/scheduler.conf \
  --interval 1

# Start controller-manager
echo "Starting controller-manager..."
podman run -d \
  --name kubernetes-rs-controller-manager \
  --network kubernetes-rs-network \
  -v ./.kubernetes-rs/certs:/etc/kubernetes/pki:ro \
  -e RUST_LOG=info \
  localhost/kubernetes_rs_controller-manager \
  --api-server-url https://api-server:6443 \
  --kubeconfig /etc/kubernetes/pki/controller-manager.conf \
  --use-service-account-credentials=true \
  --sync-interval 1

# Start kubelets
echo "Starting kubelet node-1..."
podman run -d \
  --name kubernetes-rs-kubelet \
  --network kubernetes-rs-network \
  --privileged \
  -v /var/run/docker.sock:/var/run/docker.sock:rw \
  -v ${KUBELET_VOLUMES_PATH}:${KUBELET_VOLUMES_PATH}:rw \
  -v ./.kubernetes-rs/certs:/root/.kubernetes-rs/certs:ro \
  -e RUST_LOG=info \
  -e DOCKER_HOST=unix:///var/run/docker.sock \
  -e KUBERNETES_SERVICE_HOST_OVERRIDE=api-server \
  -e KUBELET_VOLUMES_PATH=${KUBELET_VOLUMES_PATH} \
  localhost/kubernetes_rs_kubelet \
  --hostname-override node-1 \
  --fail-swap-on=false \
  --api-server-url https://api-server:6443 \
  --kubeconfig /root/.kubernetes-rs/certs/kubelet-node-1.conf \
  --cluster-dns 10.96.0.10 \
  --cluster-domain cluster.local \
  --metrics-port 10250 \
  --sync-interval 3

echo "Starting kubelet node-2..."
podman run -d \
  --name kubernetes-rs-kubelet2 \
  --network kubernetes-rs-network \
  --privileged \
  -v /var/run/docker.sock:/var/run/docker.sock:rw \
  -v ${KUBELET_VOLUMES_PATH}:${KUBELET_VOLUMES_PATH}:rw \
  -v ./.kubernetes-rs/certs:/root/.kubernetes-rs/certs:ro \
  -e RUST_LOG=info \
  -e DOCKER_HOST=unix:///var/run/docker.sock \
  -e KUBERNETES_SERVICE_HOST_OVERRIDE=api-server \
  -e KUBELET_VOLUMES_PATH=${KUBELET_VOLUMES_PATH} \
  localhost/kubernetes_rs_kubelet \
  --hostname-override node-2 \
  --fail-swap-on=false \
  --api-server-url https://api-server:6443 \
  --kubeconfig /root/.kubernetes-rs/certs/kubelet-node-2.conf \
  --cluster-dns 10.96.0.10 \
  --cluster-domain cluster.local \
  --metrics-port 10250 \
  --sync-interval 3

# Start kube-proxy
echo "Starting kube-proxy..."
podman run -d \
  --name kubernetes-rs-kube-proxy \
  --network host \
  --privileged \
  --user 0:0 \
  --cap-add NET_ADMIN \
  --cap-add NET_RAW \
  --cap-add SYS_ADMIN \
  -v ./.kubernetes-rs/certs:/etc/kubernetes/pki:ro \
  -e RUST_LOG=info \
  localhost/kubernetes_rs_kube-proxy \
  --node-name node-1 \
  --api-server-url https://localhost:6443 \
  --kubeconfig /etc/kubernetes/pki/kube-proxy.conf

echo ""
echo "Cluster started successfully!"
echo ""
echo "Container status:"
podman ps --format "{{.Names}}\t{{.Status}}" | grep kubernetes-rs

echo ""
echo "To bootstrap the cluster (CoreDNS, services, etc):"
echo "  bash scripts/bootstrap-cluster.sh"

#!/bin/bash
# Script to generate TLS certificates for the API server
# These certificates are persisted and reused across restarts

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
CERT_DIR="${PROJECT_ROOT}/.kubernetes-rs/certs"
CERT_FILE="${CERT_DIR}/api-server.crt"
KEY_FILE="${CERT_DIR}/api-server.key"
# Cluster CA — a real CA (CA:TRUE) that signs the api-server's leaf serving cert
# and every client cert, and is distributed as ca.crt (kubeconfigs + SA tokens).
# Kept distinct from the serving cert: a CA:TRUE leaf is rejected by strict TLS
# stacks (rustls/webpki: "CaUsedAsEndEntity"), which breaks Rust in-cluster
# clients such as kube-rs (flannel-rs). Go's crypto/tls tolerates it, hence the
# old single-cert shortcut went unnoticed until a CNI written in Rust appeared.
CA_CERT="${CERT_DIR}/ca.crt"
CA_KEY="${CERT_DIR}/ca.key"

# File modes as kubeadm writes them: private keys and kubeconfigs 0600
# (client-go util/keyutil WriteKey, tools/clientcmd WriteToFile), certificates
# and public keys 0644 (util/cert WriteCert). umask covers the time a file is
# being written; restrict_modes also fixes files an earlier version wrote.
mkdir -p "$CERT_DIR"
umask 077
restrict_modes() {
    local f
    for f in "$CERT_DIR"/*.key "$CERT_DIR"/*.conf; do
        if [ -f "$f" ]; then chmod 600 "$f"; fi
    done
    for f in "$CERT_DIR"/*.crt "$CERT_DIR"/*.pub; do
        if [ -f "$f" ]; then chmod 644 "$f"; fi
    done
}
trap restrict_modes EXIT

# Generate SA signing key pair (always — even if TLS certs exist)
SA_KEY="${CERT_DIR}/sa.key"
SA_PUB="${CERT_DIR}/sa.pub"
if [ ! -f "$SA_KEY" ]; then
    mkdir -p "$CERT_DIR"
    echo "Generating ServiceAccount signing key pair..."
    openssl genrsa -out "$SA_KEY" 2048 2>/dev/null
    openssl rsa -in "$SA_KEY" -pubout -out "$SA_PUB" 2>/dev/null
    echo "  SA private key: $SA_KEY"
    echo "  SA public key:  $SA_PUB"
fi

# Front-proxy (aggregation layer) PKI, kubeadm parity: a dedicated CA plus the
# client cert the api-server presents to extension API servers. Ported from
# cmd/kubeadm/app/phases/certs/certlist.go KubeadmCertFrontProxyCA ("front-proxy-ca")
# and KubeadmCertFrontProxyClient (CN=front-proxy-client, clientAuth, signed by
# front-proxy-ca) and constants.FrontProxyClientCertCommonName. The CA MUST be
# distinct from the cluster CA: --requestheader-client-ca-file may not overlap
# --client-ca-file unless --requestheader-allowed-names is set (upstream
# options/authentication.go Validate), and an extension apiserver trusts
# X-Remote-* headers only from a client cert chaining to this CA. The api-server
# publishes this CA in kube-system/extension-apiserver-authentication
# (requestheader-client-ca-file) and the aggregator proxy presents
# front-proxy-client.{crt,key} (handlers/aggregator.rs PROXY_CLIENT_CERT).
# Runs whether or not the api-server TLS cert exists, and is idempotent (#3423).
generate_front_proxy_certs() {
    local fp_ca_crt="${CERT_DIR}/front-proxy-ca.crt"
    local fp_ca_key="${CERT_DIR}/front-proxy-ca.key"
    local fp_crt="${CERT_DIR}/front-proxy-client.crt"
    local fp_key="${CERT_DIR}/front-proxy-client.key"

    mkdir -p "$CERT_DIR"
    if [ ! -f "$fp_ca_crt" ] || [ ! -f "$fp_ca_key" ]; then
        echo "Generating front-proxy CA..."
        openssl ecparam -name prime256v1 -genkey -noout -out "$fp_ca_key"
        openssl req -new -x509 \
            -key "$fp_ca_key" \
            -out "$fp_ca_crt" \
            -days 3650 \
            -subj "/CN=front-proxy-ca" \
            -addext "basicConstraints = critical, CA:TRUE" \
            -addext "keyUsage = critical, digitalSignature, keyCertSign, cRLSign" \
            -set_serial 01
        # A new CA invalidates any client cert signed by the previous one.
        rm -f "$fp_crt" "$fp_key"
    fi

    if [ ! -f "$fp_crt" ] || [ ! -f "$fp_key" ]; then
        echo "Generating front-proxy client cert..."
        # PKCS#8 so the reqwest identity loader (aggregator proxy) accepts it.
        openssl ecparam -name prime256v1 -genkey -noout \
            | openssl pkcs8 -topk8 -nocrypt -out "$fp_key"
        openssl req -new -key "$fp_key" -out "${CERT_DIR}/front-proxy-client.csr" \
            -subj "/CN=front-proxy-client"
        openssl x509 -req -in "${CERT_DIR}/front-proxy-client.csr" \
            -CA "$fp_ca_crt" -CAkey "$fp_ca_key" -CAcreateserial \
            -out "$fp_crt" -days 3650 \
            -extfile <(printf "extendedKeyUsage = clientAuth\n") 2>/dev/null
        rm -f "${CERT_DIR}/front-proxy-client.csr"
        echo "  Front-proxy CA:   $fp_ca_crt"
        echo "  Front-proxy cert: $fp_crt (CN=front-proxy-client)"
    fi
}
generate_front_proxy_certs

# Client identities, kubeadm parity: each component authenticates with its own
# x509 client certificate (CommonName = user, each Organization = group) signed
# by the cluster CA, and the api-server authorizes it with
# --authorization-mode=Node,RBAC against the bootstrap policy
# (plugin/pkg/auth/authorizer/rbac/bootstrappolicy/policy.go ClusterRoleBindings).
#
# issue_client_cert <stem> <subject>: <stem>.{crt,key} in CERT_DIR. PKCS#8 keys,
# which every TLS identity loader in the stack accepts. A certificate with
# another subject, from an earlier layout, is issued again.
issue_client_cert() {
    local stem="${CERT_DIR}/$1"
    if [ -f "${stem}.crt" ] && [ -f "${stem}.key" ]; then
        local have
        have="$(openssl x509 -in "${stem}.crt" -noout -subject -nameopt compat)"
        have="${have#subject=}"
        [ "${have# }" = "$2" ] && return 0
    fi
    openssl ecparam -name prime256v1 -genkey -noout \
        | openssl pkcs8 -topk8 -nocrypt -out "${stem}.key"
    openssl req -new -key "${stem}.key" -subj "$2" -out "${stem}.csr"
    openssl x509 -req -in "${stem}.csr" \
        -CA "$CA_CERT" -CAkey "$CA_KEY" -CAcreateserial \
        -out "${stem}.crt" -days 3650 \
        -extfile <(printf "extendedKeyUsage = clientAuth\n") 2>/dev/null
    rm -f "${stem}.csr"
    echo "  Client cert: ${stem}.crt ($2)"
}

# write_kubeconfig <conf> <stem> <user> <server>: a self-contained kubeconfig
# embedding the CA and the <stem> client certificate.
write_kubeconfig() {
    local conf="${CERT_DIR}/$1" stem="${CERT_DIR}/$2" user="$3" server="$4"
    [ -f "$conf" ] && [ "$conf" -nt "${stem}.crt" ] && return 0
    cat > "$conf" <<KUBECONFIG
apiVersion: v1
kind: Config
current-context: ${user}@kubernetes-rs
clusters:
- name: kubernetes-rs
  cluster:
    server: ${server}
    certificate-authority-data: $(base64 -w0 < "$CA_CERT")
users:
- name: ${user}
  user:
    client-certificate-data: $(base64 -w0 < "${stem}.crt")
    client-key-data: $(base64 -w0 < "${stem}.key")
contexts:
- name: ${user}@kubernetes-rs
  context:
    cluster: kubernetes-rs
    user: ${user}
KUBECONFIG
    echo "  Kubeconfig:  $conf"
}

# Runs whether or not the api-server TLS cert already exists, so it is
# idempotently produced on reruns. Does nothing until the CA exists.
generate_client_kubeconfigs() {
    [ -f "$CA_CERT" ] && [ -f "$CA_KEY" ] || return 0

    # The administrators, as kubeadm's getKubeConfigSpecsBase
    # (cmd/kubeadm/app/phases/kubeconfig/kubeconfig.go), pointing at the
    # api-server port published on the host. admin.conf is authorized through
    # the kubeadm:cluster-admins binding scripts/ensure-admin-rbac.sh creates;
    # super-admin.conf (system:masters) is the credential that creates it and
    # the one to use when RBAC is broken.
    issue_client_cert admin "/CN=kubernetes-admin/O=kubeadm:cluster-admins"
    write_kubeconfig admin.conf admin kubernetes-admin https://localhost:6443
    issue_client_cert super-admin "/CN=kubernetes-super-admin/O=system:masters"
    write_kubeconfig super-admin.conf super-admin kubernetes-super-admin https://localhost:6443

    # --kubelet-client-certificate/-key of the api-server (kubeadm certlist.go
    # KubeadmCertKubeletClient: no organization; ensure-admin-rbac.sh binds the
    # user to system:kubelet-api-admin).
    issue_client_cert apiserver-kubelet-client "/CN=kube-apiserver-kubelet-client"

    issue_client_cert kube-scheduler "/CN=system:kube-scheduler"
    write_kubeconfig scheduler.conf kube-scheduler system:kube-scheduler https://api-server:6443

    issue_client_cert kube-controller-manager "/CN=system:kube-controller-manager"
    write_kubeconfig controller-manager.conf kube-controller-manager \
        system:kube-controller-manager https://api-server:6443

    issue_client_cert kube-proxy "/CN=system:kube-proxy"
    write_kubeconfig kube-proxy.conf kube-proxy system:kube-proxy https://api-server:6443

    # One identity per node: the Node authorizer and the NodeRestriction
    # admission plugin key on CN=system:node:<nodeName>, O=system:nodes
    # (pkg/auth/nodeidentifier/default.go).
    local node
    # KUBELET_NODE_NAMES: stacks whose nodes are named differently.
    for node in ${KUBELET_NODE_NAMES:-node-1 node-2}; do
        issue_client_cert "kubelet-${node}" "/CN=system:node:${node}/O=system:nodes"
        write_kubeconfig "kubelet-${node}.conf" "kubelet-${node}" "system:node:${node}" \
            https://api-server:6443
    done
}

# Check if TLS certificates already exist
if [ -f "$CERT_FILE" ] && [ -f "$KEY_FILE" ]; then
    echo "Certificates already exist at:"
    echo "  Cert: $CERT_FILE"
    echo "  Key:  $KEY_FILE"
    # Still (re)generate the client kubeconfigs — they depend on the existing CA,
    # not on regenerating the api-server cert.
    generate_client_kubeconfigs
    echo ""
    echo "To regenerate certificates, delete them first:"
    echo "  rm $CERT_FILE $KEY_FILE"
    exit 0
fi

echo "Generating TLS certificates for API server..."

# Create certs directory if it doesn't exist
mkdir -p "$CERT_DIR"

# Two-tier PKI: a self-signed CA (CA:TRUE) signs a separate api-server leaf
# serving cert (CA:FALSE, serverAuth). Distributing the CA as ca.crt — rather
# than the old shortcut of serving the CA cert itself — keeps strict TLS stacks
# (rustls/webpki) happy: a CA:TRUE cert presented as the leaf is rejected with
# "CaUsedAsEndEntity", which is exactly what blocked flannel-rs's kube-rs client.

# Generate the CA key + self-signed CA cert (only if absent, so reruns keep the
# CA stable and previously-signed client certs remain valid).
if [ ! -f "$CA_KEY" ] || [ ! -f "$CA_CERT" ]; then
    echo "Generating cluster CA..."
    openssl ecparam -name prime256v1 -genkey -noout -out "$CA_KEY"
    openssl req -new -x509 \
        -key "$CA_KEY" \
        -out "$CA_CERT" \
        -days 3650 \
        -subj "/CN=kubernetes-rs-ca/O=kubernetes-rs/C=US" \
        -addext "basicConstraints = critical, CA:TRUE" \
        -addext "keyUsage = critical, digitalSignature, keyCertSign, cRLSign" \
        -set_serial 01
fi

# Generate the api-server leaf serving-cert private key
openssl ecparam -name prime256v1 -genkey -noout -out "$KEY_FILE"

# Detect container runtime and get network subnet
# Try podman first, then docker
CONTAINER_RT=""
NETWORK_SUBNET=""
NETWORK_GATEWAY=""

if command -v podman &>/dev/null && podman network inspect kubernetes-rs-network &>/dev/null 2>&1; then
    CONTAINER_RT="podman"
    NETWORK_SUBNET=$(podman network inspect kubernetes-rs-network 2>/dev/null | jq -r '.[0].subnets[0].subnet // empty')
    NETWORK_GATEWAY=$(podman network inspect kubernetes-rs-network 2>/dev/null | jq -r '.[0].subnets[0].gateway // empty')
elif command -v docker &>/dev/null && docker network inspect kubernetes-rs-network &>/dev/null 2>&1; then
    CONTAINER_RT="docker"
    NETWORK_SUBNET=$(docker network inspect kubernetes-rs-network 2>/dev/null | jq -r '.[0].IPAM.Config[0].Subnet // empty')
    NETWORK_GATEWAY=$(docker network inspect kubernetes-rs-network 2>/dev/null | jq -r '.[0].IPAM.Config[0].Gateway // empty')
fi

# Extract base IP from gateway (e.g., 10.89.0.1 -> 10.89.0)
BASE_IP=""
if [ -n "$NETWORK_GATEWAY" ]; then
    BASE_IP=$(echo "$NETWORK_GATEWAY" | sed 's/\.[0-9]*$//')
fi

# Create certificate configuration
cat > "${CERT_DIR}/cert.conf" <<EOF
[req]
distinguished_name = req_distinguished_name
req_extensions = v3_req
prompt = no

[req_distinguished_name]
CN = kubernetes-rs-api
O = kubernetes-rs
C = US

[v3_req]
keyUsage = critical, digitalSignature, keyEncipherment
extendedKeyUsage = serverAuth, clientAuth
basicConstraints = critical, CA:FALSE
subjectAltName = @alt_names

[alt_names]
DNS.1 = localhost
DNS.2 = api-server
DNS.3 = kubernetes-rs-api-server
DNS.4 = kubernetes
DNS.5 = kubernetes.default
DNS.6 = kubernetes.default.svc
DNS.7 = kubernetes.default.svc.cluster.local
IP.1 = 127.0.0.1
IP.2 = 10.96.0.1
EOF

# Add container network IPs to certificate SANs
# Include gateway + first 10 IPs to cover typical pod IP assignments
if [ -n "$BASE_IP" ]; then
    echo "# Container network: $CONTAINER_RT ($NETWORK_SUBNET)" >> "${CERT_DIR}/cert.conf"
    IP_INDEX=3
    for i in {1..10}; do
        echo "IP.$IP_INDEX = ${BASE_IP}.${i}" >> "${CERT_DIR}/cert.conf"
        IP_INDEX=$((IP_INDEX + 1))
    done
fi

# Generate the api-server leaf serving cert: CSR signed by the CA (valid 10y).
# The leaf carries the SANs + serverAuth EKU; the CA stays in ca.crt.
openssl req -new \
    -key "$KEY_FILE" \
    -out "${CERT_DIR}/api-server.csr" \
    -config "${CERT_DIR}/cert.conf"
openssl x509 -req \
    -in "${CERT_DIR}/api-server.csr" \
    -CA "$CA_CERT" -CAkey "$CA_KEY" -CAcreateserial \
    -out "$CERT_FILE" \
    -days 3650 \
    -extfile "${CERT_DIR}/cert.conf" \
    -extensions v3_req

# Clean up config + CSR
rm "${CERT_DIR}/cert.conf" "${CERT_DIR}/api-server.csr"

# ca.crt is already the cluster CA (written as $CA_CERT in the CA-generation
# block above) — do NOT copy the serving cert over it (that was the old
# single-cert model). CoreDNS SA-volume CA prestaging was dropped upstream as
# dead (f3bbb1fa), so there is nothing further to distribute here.

# Now that the api-server cert + CA exist, emit every component's client
# certificate + kubeconfig.
generate_client_kubeconfigs

echo ""
echo "Certificates generated successfully:"
echo "  Cert: $CERT_FILE"
echo "  Key:  $KEY_FILE"
echo "  CA:   ${CERT_DIR}/ca.crt"
echo "  SA Key: ${CERT_DIR}/sa.key"
echo ""
echo "Certificate details:"
openssl x509 -in "$CERT_FILE" -text -noout | grep -E "(Subject:|Issuer:|Not Before|Not After|DNS:|IP:)"

#!/bin/bash
# kubelet entrypoint.
#
# The kubelet dials pod IPs directly for liveness/readiness/startup probes
# (httpGet/tcpSocket) and for HTTP lifecycle hooks (postStart/preStop). In the
# multi-container compose stack every pod runs inside the shared `containerd`
# CRI service's CNI bridge (pod CIDR 10.244.0.0/16 on cni0) — a different
# network namespace from this kubelet container. With no route to that CIDR the
# probe/hook dial fails, the kubelet marks the container unhealthy and restarts
# it in a loop, and probe/lifecycle-hook NodeConformance specs fail.
#
# Install a route to the pod CIDR via the containerd container, mirroring the
# api-server entrypoint (and the node route a real cluster's CNI / route
# controller programs for the pod network). Best-effort: never block startup —
# on stacks without a separate containerd service (all-in-one) it is simply
# skipped.
POD_CIDR="${POD_CIDR:-10.244.0.0/16}"
POD_NET_GW="${POD_NET_GW:-}"
if [ -z "$POD_NET_GW" ]; then
    # The containerd CRI service owns the pod network; resolve it via compose DNS.
    POD_NET_GW="$(getent hosts containerd 2>/dev/null | awk '{ print $1; exit }')"
fi
# A kubelet sharing its runtime's network namespace (network_mode:
# service:containerd) resolves "containerd" to itself. It already reaches the
# pods over cni0, and a route via its own address would shadow that one.
if [ -n "$POD_NET_GW" ] && ip -o addr show 2>/dev/null | grep -qF " inet $POD_NET_GW/"; then
    echo "kubelet entrypoint: sharing the runtime's network namespace; no pod CIDR route needed"
elif [ -n "$POD_NET_GW" ]; then
    if ip route replace "$POD_CIDR" via "$POD_NET_GW" 2>/dev/null; then
        echo "kubelet entrypoint: routed pod CIDR $POD_CIDR via $POD_NET_GW (containerd) for probes/lifecycle hooks"
    else
        echo "kubelet entrypoint: WARNING: could not add route $POD_CIDR via $POD_NET_GW (need cap_add NET_ADMIN / privileged?); probes and HTTP lifecycle hooks to pod IPs may fail" >&2
    fi
else
    echo "kubelet entrypoint: note: no 'containerd' host to route pod CIDR via; skipping pod-network route (expected on all-in-one / non-CRI stacks)"
fi

# Sets RESOLV_ARGS: pods must not inherit a loopback resolver from the node.
# shellcheck source=deploy/resolv-conf.sh
. /app/resolv-conf.sh

# Kubelet serving certificate. Upstream's kubelet serves a self-signed cert when
# --tls-cert-file/--tls-private-key-file are unset (cmd/kubelet/app/server.go),
# which nothing can verify: metrics-server scrapes https://<nodeIP>:10250 and
# checks the cert against the cluster CA. k3s hands the kubelet a CA-signed
# serving cert instead: the server signs it in pkg/server/handlers/handlers.go
# (ServingKubeletCert: CN=<node>, SANs <node>, localhost, 127.0.0.1, ::1 and the
# node IPs, ExtKeyUsage serverAuth, response = leaf + CA bundle) and the agent
# passes it as --tls-cert-file/--tls-private-key-file
# (pkg/daemons/agent/agent.go). There is no server endpoint for this here, so
# the node signs the same cert itself from the CA mounted with the other certs.
# An explicit --tls-cert-file is left alone; with no CA key mounted the kubelet
# falls back to its self-signed cert.
CERT_DIR="${KUBERNETES_RS_CERT_DIR:-/root/.kubernetes-rs/certs}"
TLS_ARGS=""
case " $* " in
    *" --tls-cert-file"*) ;;
    *)
        if [ -r "$CERT_DIR/ca.crt" ] && [ -r "$CERT_DIR/ca.key" ] && command -v openssl >/dev/null 2>&1; then
            node_name=""
            prev=""
            for a in "$@"; do
                case "$prev" in --hostname-override) node_name="$a" ;; esac
                case "$a" in --hostname-override=*) node_name="${a#*=}" ;; esac
                prev="$a"
            done
            [ -n "$node_name" ] || node_name="$(hostname)"
            san="DNS:${node_name},DNS:localhost,IP:127.0.0.1,IP:::1"
            for ip in $(ip -o addr show scope global 2>/dev/null | awk '{ split($4, a, "/"); print a[1] }'); do
                san="${san},IP:${ip}"
            done
            d=/run/kubernetes-rs
            mkdir -p "$d"
            if openssl ecparam -name prime256v1 -genkey -noout -out "$d/serving-kubelet.key" 2>/dev/null \
                && openssl req -new -key "$d/serving-kubelet.key" -subj "/CN=${node_name}" -out "$d/serving-kubelet.csr" 2>/dev/null \
                && openssl x509 -req -in "$d/serving-kubelet.csr" -CA "$CERT_DIR/ca.crt" -CAkey "$CERT_DIR/ca.key" \
                    -CAcreateserial -CAserial "$d/serving-kubelet.srl" -days 365 -out "$d/serving-kubelet.leaf.crt" \
                    -extfile <(printf 'extendedKeyUsage = serverAuth\nsubjectAltName = %s\n' "$san") 2>/dev/null; then
                cat "$d/serving-kubelet.leaf.crt" "$CERT_DIR/ca.crt" > "$d/serving-kubelet.crt"
                TLS_ARGS="--tls-cert-file $d/serving-kubelet.crt --tls-private-key-file $d/serving-kubelet.key"
                echo "kubelet entrypoint: serving cert for ${node_name} signed by the cluster CA (SANs: ${san})"
            else
                echo "kubelet entrypoint: WARNING: could not sign a kubelet serving cert; the kubelet will use a self-signed one" >&2
            fi
        fi
        ;;
esac

# The in-container kubectl uses this kubelet's own credential (--kubeconfig).
prev=""
for a in "$@"; do
    case "$prev" in --kubeconfig) mkdir -p /root/.kube && ln -sfn "$a" /root/.kube/config ;; esac
    prev="$a"
done

# shellcheck disable=SC2086
exec /app/kubelet "$@" $RESOLV_ARGS $TLS_ARGS

# kubernetes-rs Authentication & Authorization Guide

This guide covers how to configure authentication and authorization in kubernetes-rs, how to create user tokens, and what the shipped stacks configure.

## Defaults

Authentication and authorization are always on; there is no switch that bypasses them (kube-apiserver has none).

- Every shipped stack (the compose files, the microcompose units) runs the api-server with `--client-ca-file` and `--authorization-mode=Node,RBAC`, kubeadm's default. Each component has its own client certificate.
- The binaries' own default for `--authorization-mode` is `AlwaysAllow`, as in upstream kube-apiserver. Every authenticated user may then do anything, so anonymous requests are turned off in that mode (`--anonymous-auth` is reset to false). Use `--authorization-mode=Node,RBAC` for any server that others can reach.
- The all-in-one binary's in-process components authenticate with the api-server's loopback token, which exists only with `--tls`. To run it with `Node,RBAC`, pass `--tls` and `--client-ca-file` as well.

## How Authentication Works

A request is authenticated by the first of: a client certificate signed by `--client-ca-file` (CN is the user name, each O a group), a front-proxy request header, a bearer token (token file, loopback, ServiceAccount JWT, bootstrap token, webhook or OIDC when configured), and otherwise `system:anonymous` in `system:unauthenticated`. The authorizer chain of `--authorization-mode` then decides.

## Credentials

`scripts/generate-certs.sh` writes the cluster CA and one kubeconfig per identity into `.kubernetes-rs/certs/`:

| File | Identity |
|------|----------|
| `admin.conf` | `kubernetes-admin`, group `kubeadm:cluster-admins` |
| `super-admin.conf` | `kubernetes-super-admin`, group `system:masters` |
| `scheduler.conf` | `system:kube-scheduler` |
| `controller-manager.conf` | `system:kube-controller-manager` |
| `kube-proxy.conf` | `system:kube-proxy` |
| `kubelet-<node>.conf` | `system:node:<node>`, group `system:nodes` |

As with kubeadm, `admin.conf` is authorized by the `kubeadm:cluster-admins` ClusterRoleBinding, which can be removed, and `super-admin.conf` bypasses RBAC: keep it for breaking the glass. The api-server presents `apiserver-kubelet-client.crt` (user `kube-apiserver-kubelet-client`, no group) to the kubelets; the `kubeadm:apiserver-kubelet-client` binding grants it `system:kubelet-api-admin`. `scripts/ensure-admin-rbac.sh` creates both bindings; `scripts/bootstrap-cluster.sh` runs it, so until a new cluster is bootstrapped `admin.conf` may do nothing.

`KUBELET_NODE_NAMES` changes the node names (default `node-1 node-2`).

```bash
export KUBECONFIG=$PWD/.kubernetes-rs/certs/admin.conf
# or write ~/.kube/kubernetes-rs-config with the same identity
bash scripts/generate-kubeconfig.sh
```

## Token Types

### ServiceAccount Tokens (JWT)

The primary token type. Signed with RS256 (RSA + SHA256) for OIDC compatibility, or HS256 (HMAC) as a fallback.

JWT claims include:
- `sub`: `system:serviceaccount:<namespace>:<name>`
- `iss`: `https://kubernetes.default.svc.cluster.local`
- `aud`: `["kubernetes-rs"]`
- `kubernetes.io`: namespace, serviceaccount name/uid, optional pod/node binding

Tokens are validated against the signing key on every request.

### Bootstrap Tokens

Short-lived tokens in the format `<token-id>.<token-secret>` (6 + 16 characters). Used for node bootstrapping and cluster join operations. Stored in-memory on the API server.

### Anonymous Access

Requests without a token are treated as `system:anonymous` in the `system:unauthenticated` group. By default, anonymous users have no permissions when RBAC is enabled. You can grant limited access by creating a ClusterRoleBinding:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: anonymous-read
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: view
subjects:
- kind: User
  name: system:anonymous
```

## RBAC Authorization

With `RBAC` in `--authorization-mode`, the RBAC authorizer checks permissions for every request:

1. Extracts the user, groups, and resource being accessed from the request
2. Searches for matching RoleBindings (namespaced) and ClusterRoleBindings (cluster-wide)
3. Checks if any bound Role or ClusterRole contains a matching rule
4. Returns Allow or Deny

The `system:masters` group always gets full access.

### Built-in ClusterRoles

kubernetes-rs bootstraps with the standard Kubernetes ClusterRoles:

| ClusterRole | Access |
|-------------|--------|
| `cluster-admin` | Full access to all resources |
| `admin` | Full access within a namespace |
| `edit` | Read/write to most resources (no RBAC) |
| `view` | Read-only access to most resources |

### Example: Read-Only User

```yaml
# Create a ServiceAccount for the read-only user
apiVersion: v1
kind: ServiceAccount
metadata:
  name: viewer
  namespace: default
---
# Bind it to the view ClusterRole
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: viewer-binding
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: view
subjects:
- kind: ServiceAccount
  name: viewer
  namespace: default
```

## Security Checklist

Before exposing a kubernetes-rs cluster to a network:

- [ ] Pass `--authorization-mode=Node,RBAC` (the default is `AlwaysAllow`)
- [ ] Pass `--anonymous-auth=false` if nothing needs anonymous access
- [ ] Generate RSA signing keys for ServiceAccount tokens
- [ ] Enable TLS (`--tls` with cert/key files) and set `--client-ca-file`
- [ ] Create limited-scope identities for non-admin users

## CLI Flags Reference

| Flag | Default | Description |
|------|---------|-------------|
| `--authorization-mode` | `AlwaysAllow` | Ordered, comma-delimited authorizers: AlwaysAllow,AlwaysDeny,ABAC,Webhook,RBAC,Node. Pass `Node,RBAC` for a secured cluster |
| `--jwt-secret` | `kubernetes-rs-secret-change-in-production` | HMAC secret for JWT signing (fallback when no RSA keys) |
| `--tls` | `false` | Enable TLS/HTTPS |
| `--tls-cert-file` | — | Path to TLS certificate (PEM) |
| `--tls-key-file` | — | Path to TLS private key (PEM) |
| `--tls-self-signed` | `false` | Generate self-signed certificate |
| `--client-ca-file` | — | Client CA certificate for mTLS authentication |

## Signing Key Locations

The TokenManager searches for RSA keys in this order:

1. `/etc/kubernetes/pki/sa.key` + `sa.pub` (Docker Compose / production)
2. `~/.kubernetes-rs/certs/sa.key` + `sa.pub` (local development)
3. `~/.kubernetes-rs/keys/sa-signing-key.pem` + `sa-signing-key.pub` (legacy)

If none are found, HMAC-SHA256 is used with the `--jwt-secret` value. RSA is strongly preferred because it enables OIDC token verification by external systems (the public key can be distributed without exposing the signing secret).

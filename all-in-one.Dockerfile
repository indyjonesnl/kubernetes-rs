# syntax=docker/dockerfile:1.6
# Dockerfile for the all-in-one kubernetes-rs binary.
#
# Build context is the PARENT directory of kubernetes-rs/ (which now vendors
# rhino in-tree as kubernetes-rs/rhino) so the rhino crate path (../../rhino
# from crates/storage) resolves.
#
# Build args:
#   CARGO_FEATURES — cargo features to enable (default: "sqlite")
#                    use "redis" for Redis backend, "sqlite,redis" for both
#
# Usage (from compose):
#   build:
#     context: ..
#     dockerfile: kubernetes-rs/all-in-one.Dockerfile
#     args:
#       CARGO_FEATURES: redis
#
# Two-stage cargo build (matches services.Dockerfile pattern):
#   Pass 1 — copy crate manifests + dummy src files, compile dep graph
#            into cache-mounted target/. Cached until a Cargo.toml /
#            Cargo.lock / build.rs / proto/ changes.
#   Pass 2 — copy real src, touch Cargo.toml fingerprints, rebuild.
#            Only changed workspace crates recompile.
#
# Workspace member list (Cargo.toml [workspace] members) — the manifest
# COPY block (CRATE-ENUMERATION 1/3) must list ALL of them or cargo can't
# resolve the workspace; the dummy/real-src blocks only need the crates the
# all-in-one binary actually compiles. scripts/tests/test-dockerfile-crate-
# enumeration.sh enforces the manifest block stays complete:
#   admission-webhook, api-server, client, common,
#   controller-manager, cri, discovery, dns, kubectl, kubelet, kube-proxy,
#   middleware, protobuf, kubernetes-rs, scheduler, storage,
#   test_support

# Stage 2: Build the Rust binary.
#
# Pin the toolchain — keep in lock-step with `services.Dockerfile` so
# both compose stacks share the same rustc and the BuildKit
# /app/target cache stays valid. See the comment in
# services.Dockerfile for the rationale.
FROM rust:1.100.1 AS builder

# sccache wraps rustc so identical (crate, source, flags) compilations
# hit the BuildKit cache mount below. Shares cache id `sccache-kubernetes-rs`
# with services.Dockerfile so a build of any of
# them warms the cache for the others.
ARG SCCACHE_VERSION=v0.8.2
# TARGETARCH (amd64 | arm64) is injected by BuildKit; map it to sccache's
# release triple so this Dockerfile builds multi-arch.
ARG TARGETARCH
RUN apt-get update && apt-get install -y \
    pkg-config \
    libssl-dev \
    protobuf-compiler \
    curl \
    && rm -rf /var/lib/apt/lists/* \
    && case "${TARGETARCH}" in \
         amd64) SCCACHE_ARCH=x86_64-unknown-linux-musl ;; \
         arm64) SCCACHE_ARCH=aarch64-unknown-linux-musl ;; \
         *) echo "unsupported TARGETARCH=${TARGETARCH}" >&2; exit 1 ;; \
       esac \
    && curl -fsSL --retry 5 --retry-all-errors --retry-delay 5 \
        "https://github.com/mozilla/sccache/releases/download/${SCCACHE_VERSION}/sccache-${SCCACHE_VERSION}-${SCCACHE_ARCH}.tar.gz" \
        -o /tmp/sccache.tar.gz \
    && tar -xzf /tmp/sccache.tar.gz -C /tmp \
    && rm /tmp/sccache.tar.gz \
    && install -m 0755 "/tmp/sccache-${SCCACHE_VERSION}-${SCCACHE_ARCH}/sccache" /usr/local/bin/sccache \
    && rm -rf "/tmp/sccache-${SCCACHE_VERSION}-${SCCACHE_ARCH}"

ENV RUSTC_WRAPPER=sccache \
    SCCACHE_DIR=/sccache \
    SCCACHE_CACHE_SIZE=20G \
    SCCACHE_IDLE_TIMEOUT=0 \
    CARGO_INCREMENTAL=0

WORKDIR /build

# ----- PASS 1: dependency-only compile (cache-friendly) -----

# Workspace manifest + lockfile.
COPY kubernetes-rs/Cargo.toml kubernetes-rs/Cargo.lock* ./kubernetes-rs/

# CRATE-ENUMERATION (1/3): each crate's Cargo.toml, plus build.rs and its protos.
# BEGIN generated: crate manifests (scripts/gen-dockerfile-crates.py)
COPY kubernetes-rs/crates/api-server/Cargo.toml ./kubernetes-rs/crates/api-server/Cargo.toml
COPY kubernetes-rs/crates/apiserver-defaults/Cargo.toml ./kubernetes-rs/crates/apiserver-defaults/Cargo.toml
COPY kubernetes-rs/crates/apiserver-core/Cargo.toml ./kubernetes-rs/crates/apiserver-core/Cargo.toml
COPY kubernetes-rs/crates/apiserver-plumbing/Cargo.toml ./kubernetes-rs/crates/apiserver-plumbing/Cargo.toml
COPY kubernetes-rs/crates/apiserver-plumbing/build.rs ./kubernetes-rs/crates/apiserver-plumbing/build.rs
COPY kubernetes-rs/crates/apiserver-plumbing/proto ./kubernetes-rs/crates/apiserver-plumbing/proto
COPY kubernetes-rs/crates/apiserver-admission/Cargo.toml ./kubernetes-rs/crates/apiserver-admission/Cargo.toml
COPY kubernetes-rs/crates/apiserver-endpoints/Cargo.toml ./kubernetes-rs/crates/apiserver-endpoints/Cargo.toml
COPY kubernetes-rs/crates/apiserver-handlers-core/Cargo.toml ./kubernetes-rs/crates/apiserver-handlers-core/Cargo.toml
COPY kubernetes-rs/crates/apiserver-handlers-admissionregistration/Cargo.toml ./kubernetes-rs/crates/apiserver-handlers-admissionregistration/Cargo.toml
COPY kubernetes-rs/crates/apiserver-handlers-core-misc/Cargo.toml ./kubernetes-rs/crates/apiserver-handlers-core-misc/Cargo.toml
COPY kubernetes-rs/crates/apiserver-handlers-core-network/Cargo.toml ./kubernetes-rs/crates/apiserver-handlers-core-network/Cargo.toml
COPY kubernetes-rs/crates/apiserver-handlers-core-config/Cargo.toml ./kubernetes-rs/crates/apiserver-handlers-core-config/Cargo.toml
COPY kubernetes-rs/crates/apiserver-handlers-core-capacity/Cargo.toml ./kubernetes-rs/crates/apiserver-handlers-core-capacity/Cargo.toml
COPY kubernetes-rs/crates/apiserver-handlers-openapi/Cargo.toml ./kubernetes-rs/crates/apiserver-handlers-openapi/Cargo.toml
COPY kubernetes-rs/crates/apiserver-bootstrap/Cargo.toml ./kubernetes-rs/crates/apiserver-bootstrap/Cargo.toml
COPY kubernetes-rs/crates/apiserver-handlers-ops/Cargo.toml ./kubernetes-rs/crates/apiserver-handlers-ops/Cargo.toml
COPY kubernetes-rs/crates/apiserver-aggregator/Cargo.toml ./kubernetes-rs/crates/apiserver-aggregator/Cargo.toml
COPY kubernetes-rs/crates/apiserver-handlers-apiextensions/Cargo.toml ./kubernetes-rs/crates/apiserver-handlers-apiextensions/Cargo.toml
COPY kubernetes-rs/crates/apiserver-handlers-sched-net/Cargo.toml ./kubernetes-rs/crates/apiserver-handlers-sched-net/Cargo.toml
COPY kubernetes-rs/crates/apiserver-handlers-auth/Cargo.toml ./kubernetes-rs/crates/apiserver-handlers-auth/Cargo.toml
COPY kubernetes-rs/crates/apiserver-handlers-storage/Cargo.toml ./kubernetes-rs/crates/apiserver-handlers-storage/Cargo.toml
COPY kubernetes-rs/crates/apiserver-handlers-core-pod/Cargo.toml ./kubernetes-rs/crates/apiserver-handlers-core-pod/Cargo.toml
COPY kubernetes-rs/crates/apiserver-handlers-workloads/Cargo.toml ./kubernetes-rs/crates/apiserver-handlers-workloads/Cargo.toml
COPY kubernetes-rs/crates/apiserver-registry/Cargo.toml ./kubernetes-rs/crates/apiserver-registry/Cargo.toml
COPY kubernetes-rs/crates/apiserver-registry-core/Cargo.toml ./kubernetes-rs/crates/apiserver-registry-core/Cargo.toml
COPY kubernetes-rs/crates/apiserver-registry-apiextensions/Cargo.toml ./kubernetes-rs/crates/apiserver-registry-apiextensions/Cargo.toml
COPY kubernetes-rs/crates/apiserver-service-alloc/Cargo.toml ./kubernetes-rs/crates/apiserver-service-alloc/Cargo.toml
COPY kubernetes-rs/crates/middleware/Cargo.toml ./kubernetes-rs/crates/middleware/Cargo.toml
COPY kubernetes-rs/crates/discovery/Cargo.toml ./kubernetes-rs/crates/discovery/Cargo.toml
COPY kubernetes-rs/crates/scheduler/Cargo.toml ./kubernetes-rs/crates/scheduler/Cargo.toml
COPY kubernetes-rs/crates/controller-core/Cargo.toml ./kubernetes-rs/crates/controller-core/Cargo.toml
COPY kubernetes-rs/crates/logging/Cargo.toml ./kubernetes-rs/crates/logging/Cargo.toml
COPY kubernetes-rs/crates/controller-support/Cargo.toml ./kubernetes-rs/crates/controller-support/Cargo.toml
COPY kubernetes-rs/crates/controller-ephemeral/Cargo.toml ./kubernetes-rs/crates/controller-ephemeral/Cargo.toml
COPY kubernetes-rs/crates/controller-pdb/Cargo.toml ./kubernetes-rs/crates/controller-pdb/Cargo.toml
COPY kubernetes-rs/crates/controller-hpa/Cargo.toml ./kubernetes-rs/crates/controller-hpa/Cargo.toml
COPY kubernetes-rs/crates/controller-pv/Cargo.toml ./kubernetes-rs/crates/controller-pv/Cargo.toml
COPY kubernetes-rs/crates/controller-csi/Cargo.toml ./kubernetes-rs/crates/controller-csi/Cargo.toml
COPY kubernetes-rs/crates/controller-batch/Cargo.toml ./kubernetes-rs/crates/controller-batch/Cargo.toml
COPY kubernetes-rs/crates/controller-apps/Cargo.toml ./kubernetes-rs/crates/controller-apps/Cargo.toml
COPY kubernetes-rs/crates/controller-endpoints/Cargo.toml ./kubernetes-rs/crates/controller-endpoints/Cargo.toml
COPY kubernetes-rs/crates/controller-node/Cargo.toml ./kubernetes-rs/crates/controller-node/Cargo.toml
COPY kubernetes-rs/crates/controller-lifecycle/Cargo.toml ./kubernetes-rs/crates/controller-lifecycle/Cargo.toml
COPY kubernetes-rs/crates/controller-certs/Cargo.toml ./kubernetes-rs/crates/controller-certs/Cargo.toml
COPY kubernetes-rs/crates/controller-manager/Cargo.toml ./kubernetes-rs/crates/controller-manager/Cargo.toml
COPY kubernetes-rs/crates/kubelet/Cargo.toml ./kubernetes-rs/crates/kubelet/Cargo.toml
COPY kubernetes-rs/crates/kubelet/build.rs ./kubernetes-rs/crates/kubelet/build.rs
COPY kubernetes-rs/crates/kubelet/proto ./kubernetes-rs/crates/kubelet/proto
COPY kubernetes-rs/crates/kubelet-core/Cargo.toml ./kubernetes-rs/crates/kubelet-core/Cargo.toml
COPY kubernetes-rs/crates/kubelet-volume/Cargo.toml ./kubernetes-rs/crates/kubelet-volume/Cargo.toml
COPY kubernetes-rs/crates/kubelet-runtime/Cargo.toml ./kubernetes-rs/crates/kubelet-runtime/Cargo.toml
COPY kubernetes-rs/crates/cri/Cargo.toml ./kubernetes-rs/crates/cri/Cargo.toml
COPY kubernetes-rs/crates/cri/build.rs ./kubernetes-rs/crates/cri/build.rs
COPY kubernetes-rs/crates/cri/proto ./kubernetes-rs/crates/cri/proto
COPY kubernetes-rs/crates/kube-proxy/Cargo.toml ./kubernetes-rs/crates/kube-proxy/Cargo.toml
COPY kubernetes-rs/crates/kubectl/Cargo.toml ./kubernetes-rs/crates/kubectl/Cargo.toml
COPY kubernetes-rs/crates/common/Cargo.toml ./kubernetes-rs/crates/common/Cargo.toml
COPY kubernetes-rs/crates/common/build.rs ./kubernetes-rs/crates/common/build.rs
COPY kubernetes-rs/crates/validation-base/Cargo.toml ./kubernetes-rs/crates/validation-base/Cargo.toml
COPY kubernetes-rs/crates/validation-meta/Cargo.toml ./kubernetes-rs/crates/validation-meta/Cargo.toml
COPY kubernetes-rs/crates/types/Cargo.toml ./kubernetes-rs/crates/types/Cargo.toml
COPY kubernetes-rs/crates/resources/Cargo.toml ./kubernetes-rs/crates/resources/Cargo.toml
COPY kubernetes-rs/crates/validation/Cargo.toml ./kubernetes-rs/crates/validation/Cargo.toml
COPY kubernetes-rs/crates/cel/Cargo.toml ./kubernetes-rs/crates/cel/Cargo.toml
COPY kubernetes-rs/crates/protobuf/Cargo.toml ./kubernetes-rs/crates/protobuf/Cargo.toml
COPY kubernetes-rs/crates/admission-webhook/Cargo.toml ./kubernetes-rs/crates/admission-webhook/Cargo.toml
COPY kubernetes-rs/crates/storage/Cargo.toml ./kubernetes-rs/crates/storage/Cargo.toml
COPY kubernetes-rs/crates/client/Cargo.toml ./kubernetes-rs/crates/client/Cargo.toml
COPY kubernetes-rs/crates/dns/Cargo.toml ./kubernetes-rs/crates/dns/Cargo.toml
COPY kubernetes-rs/crates/kubernetes-rs/Cargo.toml ./kubernetes-rs/crates/kubernetes-rs/Cargo.toml
COPY kubernetes-rs/crates/test_support/Cargo.toml ./kubernetes-rs/crates/test_support/Cargo.toml
COPY kubernetes-rs/crates/streamproxy/Cargo.toml ./kubernetes-rs/crates/streamproxy/Cargo.toml
COPY kubernetes-rs/crates/csi/Cargo.toml ./kubernetes-rs/crates/csi/Cargo.toml
COPY kubernetes-rs/crates/csi/build.rs ./kubernetes-rs/crates/csi/build.rs
COPY kubernetes-rs/crates/csi/proto ./kubernetes-rs/crates/csi/proto
COPY kubernetes-rs/crates/cel-checker/Cargo.toml ./kubernetes-rs/crates/cel-checker/Cargo.toml
# END generated: crate manifests

# CRATE-ENUMERATION (2/3): dummy sources for every crate, bench targets included.
# BEGIN generated: crate stubs (scripts/gen-dockerfile-crates.py)
RUN set -eux; \
    cd /build/kubernetes-rs; \
    for f in \
        crates/api-server/src/lib.rs \
        crates/apiserver-defaults/src/lib.rs \
        crates/apiserver-core/src/lib.rs \
        crates/apiserver-plumbing/src/lib.rs \
        crates/apiserver-admission/src/lib.rs \
        crates/apiserver-endpoints/src/lib.rs \
        crates/apiserver-handlers-core/src/lib.rs \
        crates/apiserver-handlers-admissionregistration/src/lib.rs \
        crates/apiserver-handlers-core-misc/src/lib.rs \
        crates/apiserver-handlers-core-network/src/lib.rs \
        crates/apiserver-handlers-core-config/src/lib.rs \
        crates/apiserver-handlers-core-capacity/src/lib.rs \
        crates/apiserver-handlers-openapi/src/lib.rs \
        crates/apiserver-bootstrap/src/lib.rs \
        crates/apiserver-handlers-ops/src/lib.rs \
        crates/apiserver-aggregator/src/lib.rs \
        crates/apiserver-handlers-apiextensions/src/lib.rs \
        crates/apiserver-handlers-sched-net/src/lib.rs \
        crates/apiserver-handlers-auth/src/lib.rs \
        crates/apiserver-handlers-storage/src/lib.rs \
        crates/apiserver-handlers-core-pod/src/lib.rs \
        crates/apiserver-handlers-workloads/src/lib.rs \
        crates/apiserver-registry/src/lib.rs \
        crates/apiserver-registry-core/src/lib.rs \
        crates/apiserver-registry-apiextensions/src/lib.rs \
        crates/apiserver-service-alloc/src/lib.rs \
        crates/middleware/src/lib.rs \
        crates/discovery/src/lib.rs \
        crates/scheduler/src/lib.rs \
        crates/controller-core/src/lib.rs \
        crates/logging/src/lib.rs \
        crates/controller-support/src/lib.rs \
        crates/controller-ephemeral/src/lib.rs \
        crates/controller-pdb/src/lib.rs \
        crates/controller-hpa/src/lib.rs \
        crates/controller-pv/src/lib.rs \
        crates/controller-csi/src/lib.rs \
        crates/controller-batch/src/lib.rs \
        crates/controller-apps/src/lib.rs \
        crates/controller-endpoints/src/lib.rs \
        crates/controller-node/src/lib.rs \
        crates/controller-lifecycle/src/lib.rs \
        crates/controller-certs/src/lib.rs \
        crates/controller-manager/src/lib.rs \
        crates/kubelet/src/lib.rs \
        crates/kubelet-core/src/lib.rs \
        crates/kubelet-volume/src/lib.rs \
        crates/kubelet-runtime/src/lib.rs \
        crates/cri/src/lib.rs \
        crates/kube-proxy/src/lib.rs \
        crates/kubectl/src/lib.rs \
        crates/common/src/lib.rs \
        crates/validation-base/src/lib.rs \
        crates/validation-meta/src/lib.rs \
        crates/types/src/lib.rs \
        crates/resources/src/lib.rs \
        crates/validation/src/lib.rs \
        crates/cel/src/lib.rs \
        crates/protobuf/src/lib.rs \
        crates/admission-webhook/src/lib.rs \
        crates/storage/src/lib.rs \
        crates/client/src/lib.rs \
        crates/dns/src/lib.rs \
        crates/test_support/src/lib.rs \
        crates/streamproxy/src/lib.rs \
        crates/csi/src/lib.rs \
        crates/cel-checker/src/lib.rs \
    ; do mkdir -p "$(dirname "$f")" && : > "$f"; done; \
    for f in \
        crates/api-server/src/main.rs \
        crates/scheduler/src/main.rs \
        crates/controller-manager/src/main.rs \
        crates/kubelet/src/main.rs \
        crates/kube-proxy/src/main.rs \
        crates/kubectl/src/main.rs \
        crates/common/benches/regex_cache.rs \
        crates/storage/benches/watch_latency.rs \
        crates/dns/src/main.rs \
        crates/kubernetes-rs/src/main.rs \
    ; do mkdir -p "$(dirname "$f")" && echo "fn main(){}" > "$f"; done
# END generated: crate stubs

ARG CARGO_FEATURES=sqlite
WORKDIR /build/kubernetes-rs

# Pass 1: compile dep graph with dummy sources. Populates the
# cache-mounted target/ with every external dep's .rlib.
#
# Then wipe the dummy workspace artefacts (the empty stubs cargo built
# for our own crates) so Pass 2 compiles them from real source without
# falling for the cached dummy. This replaces the older `find … touch`
# hack which forced ALL workspace crates to recompile on Pass 2 — even
# unchanged ones. With the cleanup, only crates whose real src differs
# from the previous build's cached rlib get recompiled.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/build/kubernetes-rs/target \
    --mount=type=cache,target=/sccache,id=sccache-kubernetes-rs,sharing=locked \
    cargo build --profile release-fast --features ${CARGO_FEATURES} -p kubernetes-rs \
 && cargo clean --profile release-fast \
# BEGIN generated: crate cleanup (scripts/gen-dockerfile-crates.py)
        -p kubernetes-rs-api-server \
        -p kubernetes-rs-apiserver-defaults \
        -p kubernetes-rs-apiserver-core \
        -p kubernetes-rs-apiserver-plumbing \
        -p kubernetes-rs-apiserver-admission \
        -p kubernetes-rs-apiserver-endpoints \
        -p kubernetes-rs-apiserver-handlers-core \
        -p kubernetes-rs-apiserver-handlers-admissionregistration \
        -p kubernetes-rs-apiserver-handlers-core-misc \
        -p kubernetes-rs-apiserver-handlers-core-network \
        -p kubernetes-rs-apiserver-handlers-core-config \
        -p kubernetes-rs-apiserver-handlers-core-capacity \
        -p kubernetes-rs-apiserver-handlers-openapi \
        -p kubernetes-rs-apiserver-bootstrap \
        -p kubernetes-rs-apiserver-handlers-ops \
        -p kubernetes-rs-apiserver-aggregator \
        -p kubernetes-rs-apiserver-handlers-apiextensions \
        -p kubernetes-rs-apiserver-handlers-sched-net \
        -p kubernetes-rs-apiserver-handlers-auth \
        -p kubernetes-rs-apiserver-handlers-storage \
        -p kubernetes-rs-apiserver-handlers-core-pod \
        -p kubernetes-rs-apiserver-handlers-workloads \
        -p kubernetes-rs-apiserver-registry \
        -p kubernetes-rs-apiserver-registry-core \
        -p kubernetes-rs-apiserver-registry-apiextensions \
        -p kubernetes-rs-apiserver-service-alloc \
        -p kubernetes-rs-middleware \
        -p kubernetes-rs-discovery \
        -p kubernetes-rs-scheduler \
        -p kubernetes-rs-controller-core \
        -p kubernetes-rs-logging \
        -p kubernetes-rs-controller-support \
        -p kubernetes-rs-controller-ephemeral \
        -p kubernetes-rs-controller-pdb \
        -p kubernetes-rs-controller-hpa \
        -p kubernetes-rs-controller-pv \
        -p kubernetes-rs-controller-csi \
        -p kubernetes-rs-controller-batch \
        -p kubernetes-rs-controller-apps \
        -p kubernetes-rs-controller-endpoints \
        -p kubernetes-rs-controller-node \
        -p kubernetes-rs-controller-lifecycle \
        -p kubernetes-rs-controller-certs \
        -p kubernetes-rs-controller-manager \
        -p kubernetes-rs-kubelet \
        -p kubernetes-rs-kubelet-core \
        -p kubernetes-rs-kubelet-volume \
        -p kubernetes-rs-kubelet-runtime \
        -p kubernetes-rs-cri \
        -p kubernetes-rs-kube-proxy \
        -p kubernetes-rs-kubectl \
        -p kubernetes-rs-common \
        -p kubernetes-rs-validation-base \
        -p kubernetes-rs-validation-meta \
        -p kubernetes-rs-types \
        -p kubernetes-rs-resources \
        -p kubernetes-rs-validation \
        -p kubernetes-rs-cel \
        -p kubernetes-rs-protobuf \
        -p kubernetes-rs-admission-webhook \
        -p kubernetes-rs-storage \
        -p kubernetes-rs-client \
        -p kubernetes-rs-dns \
        -p kubernetes-rs \
        -p kubernetes-rs-test-support \
        -p kubernetes-rs-streamproxy \
        -p kubernetes-rs-csi \
        -p kubernetes-rs-cel-checker \
# END generated: crate cleanup
 && sccache --show-stats

# ----- PASS 2: real source compile -----

# CRATE-ENUMERATION (3/3): real source COPYs, per crate.
# BEGIN generated: crate sources (scripts/gen-dockerfile-crates.py)
COPY kubernetes-rs/crates/api-server/src ./crates/api-server/src
COPY kubernetes-rs/crates/apiserver-defaults/src ./crates/apiserver-defaults/src
COPY kubernetes-rs/crates/apiserver-core/src ./crates/apiserver-core/src
COPY kubernetes-rs/crates/apiserver-plumbing/src ./crates/apiserver-plumbing/src
COPY kubernetes-rs/crates/apiserver-admission/src ./crates/apiserver-admission/src
COPY kubernetes-rs/crates/apiserver-endpoints/src ./crates/apiserver-endpoints/src
COPY kubernetes-rs/crates/apiserver-handlers-core/src ./crates/apiserver-handlers-core/src
COPY kubernetes-rs/crates/apiserver-handlers-admissionregistration/src ./crates/apiserver-handlers-admissionregistration/src
COPY kubernetes-rs/crates/apiserver-handlers-core-misc/src ./crates/apiserver-handlers-core-misc/src
COPY kubernetes-rs/crates/apiserver-handlers-core-network/src ./crates/apiserver-handlers-core-network/src
COPY kubernetes-rs/crates/apiserver-handlers-core-config/src ./crates/apiserver-handlers-core-config/src
COPY kubernetes-rs/crates/apiserver-handlers-core-capacity/src ./crates/apiserver-handlers-core-capacity/src
COPY kubernetes-rs/crates/apiserver-handlers-openapi/src ./crates/apiserver-handlers-openapi/src
COPY kubernetes-rs/crates/apiserver-bootstrap/src ./crates/apiserver-bootstrap/src
COPY kubernetes-rs/crates/apiserver-handlers-ops/src ./crates/apiserver-handlers-ops/src
COPY kubernetes-rs/crates/apiserver-aggregator/src ./crates/apiserver-aggregator/src
COPY kubernetes-rs/crates/apiserver-handlers-apiextensions/src ./crates/apiserver-handlers-apiextensions/src
COPY kubernetes-rs/crates/apiserver-handlers-sched-net/src ./crates/apiserver-handlers-sched-net/src
COPY kubernetes-rs/crates/apiserver-handlers-auth/src ./crates/apiserver-handlers-auth/src
COPY kubernetes-rs/crates/apiserver-handlers-storage/src ./crates/apiserver-handlers-storage/src
COPY kubernetes-rs/crates/apiserver-handlers-core-pod/src ./crates/apiserver-handlers-core-pod/src
COPY kubernetes-rs/crates/apiserver-handlers-workloads/src ./crates/apiserver-handlers-workloads/src
COPY kubernetes-rs/crates/apiserver-registry/src ./crates/apiserver-registry/src
COPY kubernetes-rs/crates/apiserver-registry-core/src ./crates/apiserver-registry-core/src
COPY kubernetes-rs/crates/apiserver-registry-apiextensions/src ./crates/apiserver-registry-apiextensions/src
COPY kubernetes-rs/crates/apiserver-service-alloc/src ./crates/apiserver-service-alloc/src
COPY kubernetes-rs/crates/middleware/src ./crates/middleware/src
COPY kubernetes-rs/crates/discovery/src ./crates/discovery/src
COPY kubernetes-rs/crates/scheduler/src ./crates/scheduler/src
COPY kubernetes-rs/crates/controller-core/src ./crates/controller-core/src
COPY kubernetes-rs/crates/logging/src ./crates/logging/src
COPY kubernetes-rs/crates/controller-support/src ./crates/controller-support/src
COPY kubernetes-rs/crates/controller-ephemeral/src ./crates/controller-ephemeral/src
COPY kubernetes-rs/crates/controller-pdb/src ./crates/controller-pdb/src
COPY kubernetes-rs/crates/controller-hpa/src ./crates/controller-hpa/src
COPY kubernetes-rs/crates/controller-pv/src ./crates/controller-pv/src
COPY kubernetes-rs/crates/controller-csi/src ./crates/controller-csi/src
COPY kubernetes-rs/crates/controller-batch/src ./crates/controller-batch/src
COPY kubernetes-rs/crates/controller-apps/src ./crates/controller-apps/src
COPY kubernetes-rs/crates/controller-endpoints/src ./crates/controller-endpoints/src
COPY kubernetes-rs/crates/controller-node/src ./crates/controller-node/src
COPY kubernetes-rs/crates/controller-lifecycle/src ./crates/controller-lifecycle/src
COPY kubernetes-rs/crates/controller-certs/src ./crates/controller-certs/src
COPY kubernetes-rs/crates/controller-manager/src ./crates/controller-manager/src
COPY kubernetes-rs/crates/kubelet/src ./crates/kubelet/src
COPY kubernetes-rs/crates/kubelet-core/src ./crates/kubelet-core/src
COPY kubernetes-rs/crates/kubelet-volume/src ./crates/kubelet-volume/src
COPY kubernetes-rs/crates/kubelet-runtime/src ./crates/kubelet-runtime/src
COPY kubernetes-rs/crates/cri/src ./crates/cri/src
COPY kubernetes-rs/crates/kube-proxy/src ./crates/kube-proxy/src
COPY kubernetes-rs/crates/kubectl/src ./crates/kubectl/src
COPY kubernetes-rs/crates/common/src ./crates/common/src
COPY kubernetes-rs/crates/validation-base/src ./crates/validation-base/src
COPY kubernetes-rs/crates/validation-meta/src ./crates/validation-meta/src
COPY kubernetes-rs/crates/types/src ./crates/types/src
COPY kubernetes-rs/crates/resources/src ./crates/resources/src
COPY kubernetes-rs/crates/validation/src ./crates/validation/src
COPY kubernetes-rs/crates/cel/src ./crates/cel/src
COPY kubernetes-rs/crates/protobuf/src ./crates/protobuf/src
COPY kubernetes-rs/crates/admission-webhook/src ./crates/admission-webhook/src
COPY kubernetes-rs/crates/storage/src ./crates/storage/src
COPY kubernetes-rs/crates/client/src ./crates/client/src
COPY kubernetes-rs/crates/dns/src ./crates/dns/src
COPY kubernetes-rs/crates/kubernetes-rs/src ./crates/kubernetes-rs/src
COPY kubernetes-rs/crates/test_support/src ./crates/test_support/src
COPY kubernetes-rs/crates/streamproxy/src ./crates/streamproxy/src
COPY kubernetes-rs/crates/csi/src ./crates/csi/src
COPY kubernetes-rs/crates/cel-checker/src ./crates/cel-checker/src
COPY kubernetes-rs/crates/api-server/tests ./crates/api-server/tests
COPY kubernetes-rs/crates/apiserver-defaults/tests ./crates/apiserver-defaults/tests
COPY kubernetes-rs/crates/apiserver-core/tests ./crates/apiserver-core/tests
COPY kubernetes-rs/crates/apiserver-plumbing/tests ./crates/apiserver-plumbing/tests
COPY kubernetes-rs/crates/apiserver-admission/tests ./crates/apiserver-admission/tests
COPY kubernetes-rs/crates/apiserver-endpoints/tests ./crates/apiserver-endpoints/tests
COPY kubernetes-rs/crates/apiserver-handlers-core/tests ./crates/apiserver-handlers-core/tests
COPY kubernetes-rs/crates/apiserver-handlers-admissionregistration/tests ./crates/apiserver-handlers-admissionregistration/tests
COPY kubernetes-rs/crates/apiserver-handlers-core-misc/tests ./crates/apiserver-handlers-core-misc/tests
COPY kubernetes-rs/crates/apiserver-handlers-openapi/tests ./crates/apiserver-handlers-openapi/tests
COPY kubernetes-rs/crates/apiserver-handlers-ops/tests ./crates/apiserver-handlers-ops/tests
COPY kubernetes-rs/crates/apiserver-aggregator/tests ./crates/apiserver-aggregator/tests
COPY kubernetes-rs/crates/apiserver-handlers-apiextensions/tests ./crates/apiserver-handlers-apiextensions/tests
COPY kubernetes-rs/crates/apiserver-handlers-sched-net/tests ./crates/apiserver-handlers-sched-net/tests
COPY kubernetes-rs/crates/apiserver-handlers-auth/tests ./crates/apiserver-handlers-auth/tests
COPY kubernetes-rs/crates/apiserver-handlers-storage/tests ./crates/apiserver-handlers-storage/tests
COPY kubernetes-rs/crates/apiserver-handlers-core-pod/tests ./crates/apiserver-handlers-core-pod/tests
COPY kubernetes-rs/crates/apiserver-handlers-workloads/tests ./crates/apiserver-handlers-workloads/tests
COPY kubernetes-rs/crates/apiserver-registry/tests ./crates/apiserver-registry/tests
COPY kubernetes-rs/crates/apiserver-registry-core/tests ./crates/apiserver-registry-core/tests
COPY kubernetes-rs/crates/apiserver-registry-apiextensions/tests ./crates/apiserver-registry-apiextensions/tests
COPY kubernetes-rs/crates/middleware/tests ./crates/middleware/tests
COPY kubernetes-rs/crates/discovery/tests ./crates/discovery/tests
COPY kubernetes-rs/crates/scheduler/tests ./crates/scheduler/tests
COPY kubernetes-rs/crates/controller-core/tests ./crates/controller-core/tests
COPY kubernetes-rs/crates/logging/tests ./crates/logging/tests
COPY kubernetes-rs/crates/controller-support/tests ./crates/controller-support/tests
COPY kubernetes-rs/crates/controller-ephemeral/tests ./crates/controller-ephemeral/tests
COPY kubernetes-rs/crates/controller-pdb/tests ./crates/controller-pdb/tests
COPY kubernetes-rs/crates/controller-hpa/tests ./crates/controller-hpa/tests
COPY kubernetes-rs/crates/controller-pv/tests ./crates/controller-pv/tests
COPY kubernetes-rs/crates/controller-csi/tests ./crates/controller-csi/tests
COPY kubernetes-rs/crates/controller-batch/tests ./crates/controller-batch/tests
COPY kubernetes-rs/crates/controller-apps/tests ./crates/controller-apps/tests
COPY kubernetes-rs/crates/controller-endpoints/tests ./crates/controller-endpoints/tests
COPY kubernetes-rs/crates/controller-node/tests ./crates/controller-node/tests
COPY kubernetes-rs/crates/controller-lifecycle/tests ./crates/controller-lifecycle/tests
COPY kubernetes-rs/crates/controller-certs/tests ./crates/controller-certs/tests
COPY kubernetes-rs/crates/controller-manager/tests ./crates/controller-manager/tests
COPY kubernetes-rs/crates/kubelet/tests ./crates/kubelet/tests
COPY kubernetes-rs/crates/kubelet-core/tests ./crates/kubelet-core/tests
COPY kubernetes-rs/crates/kubelet-volume/tests ./crates/kubelet-volume/tests
COPY kubernetes-rs/crates/kubelet-runtime/tests ./crates/kubelet-runtime/tests
COPY kubernetes-rs/crates/cri/tests ./crates/cri/tests
COPY kubernetes-rs/crates/kube-proxy/tests ./crates/kube-proxy/tests
COPY kubernetes-rs/crates/kubectl/tests ./crates/kubectl/tests
COPY kubernetes-rs/crates/common/tests ./crates/common/tests
COPY kubernetes-rs/crates/validation-meta/tests ./crates/validation-meta/tests
COPY kubernetes-rs/crates/types/tests ./crates/types/tests
COPY kubernetes-rs/crates/validation/tests ./crates/validation/tests
COPY kubernetes-rs/crates/cel/tests ./crates/cel/tests
COPY kubernetes-rs/crates/protobuf/tests ./crates/protobuf/tests
COPY kubernetes-rs/crates/admission-webhook/tests ./crates/admission-webhook/tests
COPY kubernetes-rs/crates/storage/tests ./crates/storage/tests
COPY kubernetes-rs/crates/client/tests ./crates/client/tests
COPY kubernetes-rs/crates/dns/tests ./crates/dns/tests
COPY kubernetes-rs/crates/kubernetes-rs/tests ./crates/kubernetes-rs/tests
COPY kubernetes-rs/crates/test_support/tests ./crates/test_support/tests
COPY kubernetes-rs/crates/streamproxy/tests ./crates/streamproxy/tests
COPY kubernetes-rs/crates/cel-checker/tests ./crates/cel-checker/tests
# END generated: crate sources
COPY kubernetes-rs/crates/api-server/openapi       ./crates/api-server/openapi

# Git SHA for the version banner. `.git` is excluded from the build context,
# so the SHA is injected as a build-arg (compose passes ${KUBERNETES_RS_GIT_SHA});
# common/build.rs picks it up and bakes it into the binary. Empty default =>
# build.rs falls back to "unknown".
ARG KUBERNETES_RS_GIT_SHA=""
ENV KUBERNETES_RS_GIT_SHA=${KUBERNETES_RS_GIT_SHA}

# Pass 2: rebuild with real sources. No `touch` hack needed — Pass 1
# already removed the dummy workspace artefacts, so cargo compiles
# every workspace crate from the real src it just copied in.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/build/kubernetes-rs/target \
    --mount=type=cache,target=/sccache,id=sccache-kubernetes-rs,sharing=locked \
    cargo build --profile release-fast --features ${CARGO_FEATURES} -p kubernetes-rs && \
    sccache --show-stats && \
    mkdir -p /out && cp target/release-fast/kubernetes-rs /out/kubernetes-rs

# Stage 3: Runtime image
FROM debian:sid-slim

# iptables + iproute2 are required by the in-process kube-proxy task: it
# programs DNAT rules so pods can reach the kubernetes Service ClusterIP
# (10.96.0.1) the same way upstream kubelet expects. Without these binaries
# the all-in-one stack had to disable kube-proxy and inject a docker-
# network alias as KUBERNETES_SERVICE_HOST — a workaround that broke any
# in-cluster client that did a DNS lookup of the hostname.
RUN apt-get update && apt-get install -y \
    ca-certificates \
    libssl3 \
    iptables \
    iproute2 \
    && apt-get install -y --no-install-recommends nfs-common \
    && rm -rf /var/lib/apt/lists/*
# ^ nfs-common = /sbin/mount.nfs for the in-process kubelet's nfs volume
# plugin (#3333); see services.Dockerfile. Own apt step: no recommends.

WORKDIR /app

COPY --from=builder /out/kubernetes-rs /app/kubernetes-rs

EXPOSE 6443 10250

ENTRYPOINT ["/app/kubernetes-rs"]
CMD ["--storage-backend", "sqlite", "--tls"]

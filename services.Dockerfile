# syntax=docker/dockerfile:1.6
#
# Combined Dockerfile for all five long-running kubernetes-rs service
# components: api-server, kubelet, scheduler, controller-manager,
# kube-proxy.
#
# Why a single file instead of one per service:
#
# The five legacy Dockerfile.{api-server,kubelet,scheduler,
# controller-manager,kube-proxy} files were 90% identical, and each
# kicked off its own `cargo build --release --bin <name>` against the
# whole workspace. Because BuildKit cache mounts are scoped per
# Dockerfile *target*, the cargo registry / git / target caches were
# not shared across the five images either — a cold `docker compose
# build` therefore compiled the same dependency graph 5x, blowing the
# 30-min conformance-canary timeout (run 26126002894).
#
# Collapsing into one `cargo-builder` stage that produces all five
# binaries in a single `cargo build` invocation lets BuildKit dedupe
# the work: one compile, five thin runtime images that each `COPY
# --from=cargo-builder` the binary they need. The runtime stages
# differ only in their apt-package set and ENTRYPOINT/CMD.
#
# Compose selects the target stage via `build.target: <name>`.
# Cargo features can be plumbed through with `--build-arg
# CARGO_FEATURES=...` (e.g. `--features kubernetes-rs-storage/sqlite`).
#
# ---- TWO-STAGE CARGO BUILD ----
#
# The cargo-builder stage uses a two-pass cargo build to maximise
# layer cache reuse:
#
#   Pass 1: COPY only Cargo.toml + Cargo.lock + build.rs + proto/ +
#           dummy src/lib.rs / src/main.rs files for every crate.
#           Run `cargo build --profile release-fast ... <bins>`. This
#           compiles the entire dependency graph (the dominant cost —
#           hundreds of crates from crates.io) into the cache-mounted
#           target/.
#           The Docker layer that caches this RUN is invalidated only
#           when a Cargo.toml, Cargo.lock, build.rs, or proto/ file
#           changes — which is rare.
#
#   Pass 2: COPY the real src/ + tests/ contents. `touch` every
#           Cargo.toml so cargo's mtime-based change detection picks
#           up the new source. Run cargo build again — this only
#           recompiles workspace crates whose source actually changed
#           plus the final link step. The dep graph is reused.
#
# Net effect: a leaf-crate edit goes from ~18 min (rebuild whole dep
# graph) to <5 min (recompile just that crate + link).
#
# ---- ADDING A NEW WORKSPACE CRATE ----
#
# When you add a new crate under `crates/<n>/`, update THREE blocks
# below labelled `# CRATE-ENUMERATION:` — they MUST stay in sync with
# the `[workspace] members` list in Cargo.toml. Each block has a
# one-line comment listing every crate so the matching set is easy
# to audit. Forgetting to update them will not always fail loudly:
# the build may succeed by accident if your new crate has no deps
# unique to itself, then break the moment someone changes its source.
#
# Current workspace members (Cargo.toml [workspace] members):
#   api-server, common, controller-manager, dns,
#   kubectl, kubelet, kube-proxy, kubernetes-rs, scheduler,
#   storage

# ---------------------------------------------------------------------
# Stage 2: shared cargo builder — compiles ALL service binaries in a
# single cargo invocation so dependency compile time is paid once.
# ---------------------------------------------------------------------
# Pin rust toolchain explicitly so the BuildKit cache mounts at
# `/usr/local/cargo/registry` / `/usr/local/cargo/git` / `/app/target`
# survive across rebuilds. With `rust:latest` the `target/` cache is
# silently invalidated every time upstream rolls a new minor version
# (each rustc has its own ABI-stable artifact directory layout), so
# a Wednesday `docker compose build` after a Tuesday Rust release
# pays the full ~25 min uncached cost. Bump this pin in a deliberate
# PR when the toolchain genuinely needs to move; do not chase nightly.
# Pin the full patch version (keep equal to `rust-toolchain.toml`): the
# `rust:1.100` tag floats to every 1.100.x patch release, which changes rustc
# and silently invalidates the dependency cache the same way `latest` does.
FROM rust:1.100.1 AS cargo-builder

# sccache wraps rustc so identical (crate, source, flags) compilations
# hit the BuildKit cache mount below instead of re-running rustc.
# Across ten workspace crates + ~300 deps this drops a cold rebuild from
# ~25 min to ~6 min on a warm cache. The cache id is shared with the
# kubectl and all-in-one Dockerfiles so the api-server build here warms
# the cache for those too. The sccache binary itself is downloaded once
# from upstream releases — installing via `cargo install` would re-compile
# a 100+ crate dep tree.
ARG SCCACHE_VERSION=v0.8.2
# TARGETARCH is injected by BuildKit (amd64 | arm64). Map it to sccache's
# release triple so multi-arch builds (linux/amd64 + linux/arm64, published by
# .github/workflows/publish-images.yml) each pull the matching binary instead
# of a hardcoded x86_64 one that would exec-format-error on arm64.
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

# sccache vs cargo-incremental — chosen per-build via USE_SCCACHE (set in
# the cargo RUN blocks below), NOT baked into ENV. Measured on this repo's
# cargo-builder stage (all 6 service bins):
#
#   build                       cold        incremental (1 leaf-crate edit)
#   ----------------------      --------    -------------------------------
#   sccache + INCREMENTAL=0     459s        39s   (cargo 36.2s, 0% sccache hits)
#   no-sccache + INCREMENTAL=1  486s         4s   (cargo  1.9s)
#
# sccache wraps rustc so identical (crate, source, flags) compilations hit
# the /sccache BuildKit mount instead of re-running rustc. But that mount is
# single-machine: on a persistent dev box cargo's own fingerprinting already
# skips unchanged crates for free, and forcing CARGO_INCREMENTAL=0 (sccache
# requires it) makes every dirty-crate rebuild pay full codegen — ~10x slower
# iteration. On the ephemeral ARC DinD runner the mount is cold every job
# (0% hits), so sccache buys nothing there either; the canary build is always
# cold (~tie). Net: sccache only helps a SHARED/distributed cache, which this
# docker path does not have (the sccache->MinIO backend is host-cargo only —
# clippy/nextest via RUSTC_WRAPPER, never this build).
#
# So: default ON for safety/parity (USE_SCCACHE=1) — CI keeps the exact prior
# behavior — but compose.sqlite.yml flips it OFF locally (USE_SCCACHE="" when
# GITHUB_ACTIONS is unset), giving the dev box incremental's ~10x iteration win.
# Override anywhere with `USE_SCCACHE=1 docker compose ... build`.
ARG USE_SCCACHE=1

# Static sccache config (only consulted when USE_SCCACHE=1 turns the wrapper
# on inside the cargo RUN blocks). RUSTC_WRAPPER / CARGO_INCREMENTAL are set
# there, not here, so the two modes don't leak into each other.
ENV SCCACHE_DIR=/sccache \
    SCCACHE_CACHE_SIZE=20G \
    SCCACHE_IDLE_TIMEOUT=0

WORKDIR /app

# ----- PASS 1: dependency-only compile (cache-friendly) -----

# Workspace manifest + lockfile (rare changes, dep-graph layer cache
# survives across ordinary source edits).
COPY Cargo.toml Cargo.lock* ./

# CRATE-ENUMERATION (1/3): one COPY per crate's Cargo.toml.
# Must mirror `[workspace] members` in Cargo.toml.
# Crates: api-server, common, controller-manager, dns,
#         kubectl, kubelet, kube-proxy, kubernetes-rs, scheduler,
#         storage
COPY crates/admission-webhook/Cargo.toml  crates/admission-webhook/Cargo.toml
COPY crates/api-server/Cargo.toml         crates/api-server/Cargo.toml
COPY crates/client/Cargo.toml             crates/client/Cargo.toml
COPY crates/common/Cargo.toml             crates/common/Cargo.toml
COPY crates/validation-base/Cargo.toml             crates/validation-base/Cargo.toml
COPY crates/validation-meta/Cargo.toml             crates/validation-meta/Cargo.toml
COPY crates/logging/Cargo.toml             crates/logging/Cargo.toml
COPY crates/types/Cargo.toml             crates/types/Cargo.toml
COPY crates/resources/Cargo.toml             crates/resources/Cargo.toml
COPY crates/validation/Cargo.toml             crates/validation/Cargo.toml
COPY crates/cel/Cargo.toml             crates/cel/Cargo.toml
COPY crates/controller-manager/Cargo.toml crates/controller-manager/Cargo.toml
COPY crates/controller-core/Cargo.toml   crates/controller-core/Cargo.toml
COPY crates/controller-support/Cargo.toml   crates/controller-support/Cargo.toml
COPY crates/controller-ephemeral/Cargo.toml   crates/controller-ephemeral/Cargo.toml
COPY crates/controller-pdb/Cargo.toml   crates/controller-pdb/Cargo.toml
COPY crates/controller-hpa/Cargo.toml   crates/controller-hpa/Cargo.toml
COPY crates/controller-pv/Cargo.toml   crates/controller-pv/Cargo.toml
COPY crates/controller-csi/Cargo.toml   crates/controller-csi/Cargo.toml
COPY crates/controller-batch/Cargo.toml   crates/controller-batch/Cargo.toml
COPY crates/controller-apps/Cargo.toml   crates/controller-apps/Cargo.toml
COPY crates/controller-endpoints/Cargo.toml   crates/controller-endpoints/Cargo.toml
COPY crates/controller-node/Cargo.toml   crates/controller-node/Cargo.toml
COPY crates/controller-lifecycle/Cargo.toml   crates/controller-lifecycle/Cargo.toml
COPY crates/controller-certs/Cargo.toml   crates/controller-certs/Cargo.toml
COPY crates/cri/Cargo.toml                crates/cri/Cargo.toml
COPY crates/discovery/Cargo.toml          crates/discovery/Cargo.toml
COPY crates/dns/Cargo.toml                crates/dns/Cargo.toml
COPY crates/kubectl/Cargo.toml            crates/kubectl/Cargo.toml
COPY crates/kubelet/Cargo.toml            crates/kubelet/Cargo.toml
COPY crates/kubelet-core/Cargo.toml            crates/kubelet-core/Cargo.toml
COPY crates/kubelet-volume/Cargo.toml            crates/kubelet-volume/Cargo.toml
COPY crates/kubelet-runtime/Cargo.toml            crates/kubelet-runtime/Cargo.toml
COPY crates/kube-proxy/Cargo.toml         crates/kube-proxy/Cargo.toml
COPY crates/middleware/Cargo.toml         crates/middleware/Cargo.toml
COPY crates/protobuf/Cargo.toml           crates/protobuf/Cargo.toml
COPY crates/kubernetes-rs/Cargo.toml        crates/kubernetes-rs/Cargo.toml
COPY crates/scheduler/Cargo.toml          crates/scheduler/Cargo.toml
COPY crates/storage/Cargo.toml            crates/storage/Cargo.toml
COPY crates/streamproxy/Cargo.toml        crates/streamproxy/Cargo.toml
COPY crates/cel-checker/Cargo.toml        crates/cel-checker/Cargo.toml
COPY crates/apiserver-defaults/Cargo.toml crates/apiserver-defaults/Cargo.toml
COPY crates/apiserver-plumbing/Cargo.toml crates/apiserver-plumbing/Cargo.toml
COPY crates/apiserver-admission/Cargo.toml crates/apiserver-admission/Cargo.toml
COPY crates/apiserver-endpoints/Cargo.toml crates/apiserver-endpoints/Cargo.toml
COPY crates/apiserver-handlers-core/Cargo.toml crates/apiserver-handlers-core/Cargo.toml
COPY crates/apiserver-handlers-admissionregistration/Cargo.toml crates/apiserver-handlers-admissionregistration/Cargo.toml
COPY crates/apiserver-handlers-core-misc/Cargo.toml crates/apiserver-handlers-core-misc/Cargo.toml
COPY crates/apiserver-handlers-core-network/Cargo.toml crates/apiserver-handlers-core-network/Cargo.toml
COPY crates/apiserver-handlers-core-config/Cargo.toml crates/apiserver-handlers-core-config/Cargo.toml
COPY crates/apiserver-handlers-core-capacity/Cargo.toml crates/apiserver-handlers-core-capacity/Cargo.toml
COPY crates/apiserver-handlers-openapi/Cargo.toml crates/apiserver-handlers-openapi/Cargo.toml
COPY crates/apiserver-bootstrap/Cargo.toml crates/apiserver-bootstrap/Cargo.toml
COPY crates/apiserver-handlers-ops/Cargo.toml crates/apiserver-handlers-ops/Cargo.toml
COPY crates/apiserver-aggregator/Cargo.toml crates/apiserver-aggregator/Cargo.toml
COPY crates/apiserver-handlers-apiextensions/Cargo.toml crates/apiserver-handlers-apiextensions/Cargo.toml
COPY crates/apiserver-handlers-sched-net/Cargo.toml crates/apiserver-handlers-sched-net/Cargo.toml
COPY crates/apiserver-handlers-auth/Cargo.toml crates/apiserver-handlers-auth/Cargo.toml
COPY crates/apiserver-handlers-storage/Cargo.toml crates/apiserver-handlers-storage/Cargo.toml
COPY crates/apiserver-handlers-core-pod/Cargo.toml crates/apiserver-handlers-core-pod/Cargo.toml
COPY crates/apiserver-handlers-workloads/Cargo.toml crates/apiserver-handlers-workloads/Cargo.toml
COPY crates/apiserver-core/Cargo.toml crates/apiserver-core/Cargo.toml
COPY crates/apiserver-registry/Cargo.toml crates/apiserver-registry/Cargo.toml
COPY crates/apiserver-registry-core/Cargo.toml crates/apiserver-registry-core/Cargo.toml
COPY crates/apiserver-registry-apiextensions/Cargo.toml crates/apiserver-registry-apiextensions/Cargo.toml
COPY crates/apiserver-service-alloc/Cargo.toml crates/apiserver-service-alloc/Cargo.toml
COPY crates/csi/Cargo.toml        crates/csi/Cargo.toml
COPY crates/test_support/Cargo.toml       crates/test_support/Cargo.toml

# build.rs scripts + proto/ files belong with the manifests because
# they participate in dependency resolution / codegen during the
# Pass-1 build. common/build.rs stamps the version/SHA; apiserver-plumbing/build.rs
# compiles protos.
COPY crates/common/build.rs     crates/common/build.rs
COPY crates/apiserver-plumbing/build.rs crates/apiserver-plumbing/build.rs
COPY crates/apiserver-plumbing/proto    crates/apiserver-plumbing/proto
# crates/cri/build.rs runs tonic-build over the vendored CRI proto at compile
# time, so the proto must be present from Pass-1.
COPY crates/cri/build.rs        crates/cri/build.rs
COPY crates/cri/proto           crates/cri/proto
# kubelet/build.rs runs tonic-build over the CSI v1 proto (#2313); without both
# in Pass-1 the generated `proto` module is empty and kubelet fails to compile.
COPY crates/csi/build.rs     crates/csi/build.rs
COPY crates/csi/proto        crates/csi/proto
COPY crates/kubelet/build.rs     crates/kubelet/build.rs
COPY crates/kubelet/proto        crates/kubelet/proto

# CRATE-ENUMERATION (2/3): dummy lib.rs / main.rs per crate. Lib vs
# bin choice MUST match each Cargo.toml's [lib] + [[bin]] entries.
#   - lib only:   common, controller-core, storage, cri, test_support
#   - bin only:   kubernetes-rs
#   - lib + bin:  api-server, controller-manager, dns, kubectl, kubelet,
#                 kube-proxy, scheduler
# `echo "fn main(){}"` in every main.rs; empty lib.rs is fine.
RUN set -eux; \
    for c in client common validation-base validation-meta logging types resources validation cel controller-core controller-support controller-ephemeral controller-pdb controller-hpa controller-pv controller-csi controller-batch controller-apps controller-endpoints controller-node controller-lifecycle controller-certs storage protobuf middleware admission-webhook discovery cri streamproxy cel-checker apiserver-defaults apiserver-registry apiserver-registry-core apiserver-registry-apiextensions apiserver-service-alloc apiserver-core apiserver-plumbing apiserver-admission apiserver-endpoints apiserver-handlers-core apiserver-handlers-core-pod apiserver-handlers-core-misc apiserver-handlers-core-network apiserver-handlers-core-config apiserver-handlers-core-capacity apiserver-handlers-storage apiserver-handlers-admissionregistration apiserver-bootstrap apiserver-handlers-openapi apiserver-aggregator apiserver-handlers-ops apiserver-handlers-apiextensions apiserver-handlers-sched-net apiserver-handlers-auth apiserver-handlers-workloads csi test_support kubelet-core; do \
        mkdir -p crates/$c/src && : > crates/$c/src/lib.rs; \
    done; \
    for c in kubernetes-rs; do \
        mkdir -p crates/$c/src && echo "fn main(){}" > crates/$c/src/main.rs; \
    done; \
    for c in api-server controller-manager dns kubectl kubelet kube-proxy scheduler; do \
        mkdir -p crates/$c/src && \
        : > crates/$c/src/lib.rs && \
        echo "fn main(){}" > crates/$c/src/main.rs; \
    done

# Dummy bench files for crates that declare [[bench]] in Cargo.toml.
# Cargo fails to parse the manifest if the referenced bench file is
# missing — the Pass-1 dummy-source trick above doesn't create benches,
# so any `[[bench]] name = "..."` entry would break the dep-only build
# without an explicit dummy here. Keep this list in sync with every
# crate's [[bench]] declarations.
RUN mkdir -p crates/common/benches \
 && echo "fn main(){}" > crates/common/benches/regex_cache.rs \
 && mkdir -p crates/storage/benches \
 && echo "fn main(){}" > crates/storage/benches/watch_latency.rs

ARG CARGO_FEATURES=""

# Pass 1: compile the dep graph using dummy sources. The point of
# this RUN is to populate the cache-mounted target/ with every
# external dependency's .rlib so Pass 2 only has to recompile the
# workspace crates whose source actually changed. BuildKit invalidates
# this layer only when one of the COPYs above (manifests / build.rs /
# proto/) changes, which is rare.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/app/target \
    --mount=type=cache,target=/sccache,id=sccache-kubernetes-rs,sharing=locked \
    if [ "$USE_SCCACHE" = "1" ]; then \
        export RUSTC_WRAPPER=sccache CARGO_INCREMENTAL=0; \
    else \
        export CARGO_INCREMENTAL=1; \
    fi; \
    cargo build --profile release-fast $CARGO_FEATURES \
        --bin api-server \
        --bin kubelet \
        --bin scheduler \
        --bin controller-manager \
        --bin kube-proxy \
        --bin kubernetes-rs-dns \
        --bin kubectl \
 && cargo clean --profile release-fast \
        -p kubernetes-rs-admission-webhook \
        -p kubernetes-rs-api-server \
        -p kubernetes-rs-client \
        -p kubernetes-rs-common \
        -p kubernetes-rs-validation-base \
        -p kubernetes-rs-validation-meta \
        -p kubernetes-rs-logging \
        -p kubernetes-rs-types \
        -p kubernetes-rs-resources \
        -p kubernetes-rs-validation \
        -p kubernetes-rs-cel \
        -p kubernetes-rs-cel-checker \
        -p kubernetes-rs-apiserver-defaults \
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
        -p kubernetes-rs-apiserver-core \
        -p kubernetes-rs-apiserver-registry \
        -p kubernetes-rs-apiserver-registry-core \
        -p kubernetes-rs-apiserver-registry-apiextensions \
        -p kubernetes-rs-apiserver-service-alloc \
        -p kubernetes-rs-cri \
        -p kubernetes-rs-middleware \
        -p kubernetes-rs-protobuf \
        -p kubernetes-rs-controller-manager \
        -p kubernetes-rs-discovery \
        -p kubernetes-rs-dns \
        -p kubernetes-rs-kubectl \
        -p kubernetes-rs-kubelet \
        -p kubernetes-rs-kube-proxy \
        -p kubernetes-rs \
        -p kubernetes-rs-scheduler \
        -p kubernetes-rs-storage \
        -p kubernetes-rs-streamproxy \
        -p kubernetes-rs-csi \
 && { [ "$USE_SCCACHE" = "1" ] && sccache --show-stats || true; } \
 && rm -rf /app/target-deps \
 && cp -a target /app/target-deps

# ----- PASS 2: real source compile (only changed workspace crates rebuild) -----

# CRATE-ENUMERATION (3/3): copy each crate's real src/ (and tests/
# when present). Splitting per crate keeps BuildKit content-hash
# invalidation scoped: editing crates/kubelet/src/foo.rs only
# invalidates the kubelet COPY layers, leaving the other nine
# untouched. Tests/ aren't strictly required for the release build
# but are kept so future `cargo test` inside this image works
# without an extra COPY pass.
COPY crates/admission-webhook/src    crates/admission-webhook/src
COPY crates/api-server/src           crates/api-server/src
COPY crates/api-server/openapi       crates/api-server/openapi
COPY crates/api-server/tests         crates/api-server/tests
COPY crates/middleware/src           crates/middleware/src
COPY crates/protobuf/src             crates/protobuf/src
COPY crates/client/src               crates/client/src
COPY crates/common/src               crates/common/src
COPY crates/validation-base/src               crates/validation-base/src
COPY crates/validation-meta/src               crates/validation-meta/src
COPY crates/logging/src               crates/logging/src
COPY crates/types/src               crates/types/src
COPY crates/resources/src               crates/resources/src
COPY crates/validation/src               crates/validation/src
COPY crates/cel/src               crates/cel/src
COPY crates/cel-checker/src               crates/cel-checker/src
COPY crates/apiserver-defaults/src        crates/apiserver-defaults/src
COPY crates/apiserver-plumbing/src        crates/apiserver-plumbing/src
COPY crates/apiserver-admission/src        crates/apiserver-admission/src
COPY crates/apiserver-endpoints/src        crates/apiserver-endpoints/src
COPY crates/apiserver-handlers-core/src        crates/apiserver-handlers-core/src
COPY crates/apiserver-handlers-admissionregistration/src        crates/apiserver-handlers-admissionregistration/src
COPY crates/apiserver-handlers-core-misc/src        crates/apiserver-handlers-core-misc/src
COPY crates/apiserver-handlers-core-network/src        crates/apiserver-handlers-core-network/src
COPY crates/apiserver-handlers-core-config/src        crates/apiserver-handlers-core-config/src
COPY crates/apiserver-handlers-core-capacity/src        crates/apiserver-handlers-core-capacity/src
COPY crates/apiserver-handlers-openapi/src        crates/apiserver-handlers-openapi/src
COPY crates/apiserver-bootstrap/src        crates/apiserver-bootstrap/src
COPY crates/apiserver-handlers-ops/src        crates/apiserver-handlers-ops/src
COPY crates/apiserver-aggregator/src        crates/apiserver-aggregator/src
COPY crates/apiserver-handlers-apiextensions/src        crates/apiserver-handlers-apiextensions/src
COPY crates/apiserver-handlers-sched-net/src        crates/apiserver-handlers-sched-net/src
COPY crates/apiserver-handlers-auth/src        crates/apiserver-handlers-auth/src
COPY crates/apiserver-handlers-storage/src        crates/apiserver-handlers-storage/src
COPY crates/apiserver-handlers-core-pod/src        crates/apiserver-handlers-core-pod/src
COPY crates/apiserver-handlers-workloads/src        crates/apiserver-handlers-workloads/src
COPY crates/apiserver-core/src        crates/apiserver-core/src
COPY crates/apiserver-registry/src        crates/apiserver-registry/src
COPY crates/apiserver-registry-core/src   crates/apiserver-registry-core/src
COPY crates/apiserver-registry-apiextensions/src   crates/apiserver-registry-apiextensions/src
COPY crates/apiserver-service-alloc/src   crates/apiserver-service-alloc/src
COPY crates/common/tests             crates/common/tests
COPY crates/controller-core/src      crates/controller-core/src
COPY crates/controller-support/src      crates/controller-support/src
COPY crates/controller-ephemeral/src      crates/controller-ephemeral/src
COPY crates/controller-pdb/src      crates/controller-pdb/src
COPY crates/controller-hpa/src      crates/controller-hpa/src
COPY crates/controller-pv/src      crates/controller-pv/src
COPY crates/controller-csi/src      crates/controller-csi/src
COPY crates/controller-batch/src      crates/controller-batch/src
COPY crates/controller-apps/src      crates/controller-apps/src
COPY crates/controller-endpoints/src      crates/controller-endpoints/src
COPY crates/controller-node/src      crates/controller-node/src
COPY crates/controller-lifecycle/src      crates/controller-lifecycle/src
COPY crates/controller-certs/src      crates/controller-certs/src
COPY crates/controller-manager/src   crates/controller-manager/src
COPY crates/controller-manager/tests crates/controller-manager/tests
COPY crates/cri/src                  crates/cri/src
COPY crates/discovery/src            crates/discovery/src
COPY crates/dns/src                  crates/dns/src
COPY crates/kubectl/src              crates/kubectl/src
COPY crates/kubectl/tests            crates/kubectl/tests
COPY crates/kubelet/src              crates/kubelet/src
COPY crates/kubelet-core/src              crates/kubelet-core/src
COPY crates/kubelet-volume/src              crates/kubelet-volume/src
COPY crates/kubelet-runtime/src              crates/kubelet-runtime/src
COPY crates/kubelet/tests            crates/kubelet/tests
COPY crates/kubelet-core/tests            crates/kubelet-core/tests
COPY crates/kubelet-volume/tests            crates/kubelet-volume/tests
COPY crates/kubelet-runtime/tests            crates/kubelet-runtime/tests
COPY crates/kube-proxy/src           crates/kube-proxy/src
COPY crates/kube-proxy/tests         crates/kube-proxy/tests
COPY crates/kubernetes-rs/src          crates/kubernetes-rs/src
COPY crates/scheduler/src            crates/scheduler/src
COPY crates/scheduler/tests          crates/scheduler/tests
COPY crates/storage/src              crates/storage/src
COPY crates/streamproxy/src          crates/streamproxy/src
COPY crates/csi/src          crates/csi/src
# test_support: the in-process api-server test harness. A workspace member, so
# its manifest is required for `cargo` to resolve the workspace even though the
# release bins don't depend on it (dev-dependency); src is copied so in-image
# `cargo test` works (#1202 added the crate; the build broke until it was
# enumerated here — keep in sync with the [workspace] members list).
COPY crates/test_support/src         crates/test_support/src

# Rebuild with real sources. Pass 1 already wiped the dummy workspace
# artefacts via `cargo clean -p`, so cargo compiles every workspace
# crate from the real src copied in above without trusting any cached
# dummy rlib. (Previous iterations of this Dockerfile used a
# `find … -exec touch` hack to force rebuild — that worked but
# invalidated ALL workspace crates on every edit, even unchanged ones.
# The cleanup-after-Pass-1 approach scopes the rebuild to genuinely
# changed crates.)
#
# The binaries are copied out of the cache-mounted target/ into /out
# so the runtime stages can pick them up (cache-mount contents are
# discarded after the RUN finishes — they only persist across builds,
# not into the image layer).
#
# Inject the git SHA here (Pass 2 only) so common's build.rs bakes the real
# commit into every binary — `.git` is dockerignored, so without this the
# version banner would read "unknown". Scoped to Pass 2 to keep the Pass-1
# dependency cache from busting on every commit.
ARG KUBERNETES_RS_GIT_SHA=""
ENV KUBERNETES_RS_GIT_SHA=${KUBERNETES_RS_GIT_SHA}
# Cache-mount contents are NOT part of the image layer and are NOT exported
# by `--cache-to` (type=gha / registry): on an ephemeral CI runner the
# /app/target mount is empty even when the Pass-1 layer is a cache hit, so
# Pass 2 would recompile every external crate. Pass 1 therefore also copies
# the finished dependency build into the layer (/app/target-deps), and Pass 2
# restores it when the mount is empty. A warm local mount already holds
# target/release-fast and is left alone (keeps the incremental fast path).
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/app/target \
    --mount=type=cache,target=/sccache,id=sccache-kubernetes-rs,sharing=locked \
    if [ ! -d target/release-fast ]; then \
        mkdir -p target && cp -a /app/target-deps/. target/; \
    fi; \
    if [ "$USE_SCCACHE" = "1" ]; then \
        export RUSTC_WRAPPER=sccache CARGO_INCREMENTAL=0; \
    else \
        export CARGO_INCREMENTAL=1; \
    fi; \
    cargo build --profile release-fast $CARGO_FEATURES \
        --bin api-server \
        --bin kubelet \
        --bin scheduler \
        --bin controller-manager \
        --bin kube-proxy \
        --bin kubernetes-rs-dns \
        --bin kubectl \
 && { [ "$USE_SCCACHE" = "1" ] && sccache --show-stats || true; } \
 && mkdir -p /out \
 && cp target/release-fast/api-server         /out/api-server \
 && cp target/release-fast/kubelet            /out/kubelet \
 && cp target/release-fast/scheduler          /out/scheduler \
 && cp target/release-fast/controller-manager /out/controller-manager \
 && cp target/release-fast/kube-proxy         /out/kube-proxy \
 && cp target/release-fast/kubernetes-rs-dns    /out/kubernetes-rs-dns \
 && cp target/release-fast/kubectl            /out/kubectl \
 && printf '{"gitSha":"%s","profile":"release-fast","cargoFeatures":"%s","targetArch":"%s","rustc":"%s"}\n' \
        "$KUBERNETES_RS_GIT_SHA" "$CARGO_FEATURES" "$(uname -m)" "$(rustc --version)" \
        > /out/build-info.json

# ---------------------------------------------------------------------
# Stage 2b: `binaries` — the canonical production build output.
#
# This is the ONE place production binaries are compiled. Everything
# below (the runtime stages) only COPYs from `binaries`; none of them
# runs cargo. CI (publish-images.yml) builds this target once per
# architecture, pushes it as ghcr.io/.../binaries:sha-<git-sha>-<arch>, and
# then packages the runtime images with
#   --build-context binaries=docker-image://<that image>@sha256:<digest>
# so BuildKit never even instantiates cargo-builder for packaging. A plain
# `docker compose build` (no override) still works: `binaries` then resolves to
# this in-file stage and compiles locally.
# ---------------------------------------------------------------------
FROM scratch AS binaries
COPY --from=cargo-builder /out/ /
ARG KUBERNETES_RS_GIT_SHA=""
LABEL org.opencontainers.image.revision="${KUBERNETES_RS_GIT_SHA}" \
      org.opencontainers.image.source="https://github.com/indyjonesnl/kubernetes-rs" \
      org.opencontainers.image.title="kubernetes-rs production binaries"

# ---------------------------------------------------------------------
# Stage 3: api-server runtime.
# ---------------------------------------------------------------------
FROM debian:sid-slim AS api-server

# 8 MiB tokio worker stacks (the default is 2 MiB): the api-server aborts with
# "thread 'tokio-rt-worker' has overflowed its stack" (exit 139) under
# parallel pod churn otherwise. Compose files that set it explicitly still win.
ENV RUST_MIN_STACK=8388608

# iproute2: the entrypoint installs a route to the pod CIDR via the containerd
# container so the pod/service proxy subresources can reach pod IPs (see
# deploy/api-server/entrypoint.sh). Needs cap_add: NET_ADMIN at runtime.
RUN apt-get update && apt-get install -y \
    ca-certificates \
    libssl3 \
    iproute2 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY --from=binaries /api-server /app/api-server
# Upstream's server images install the binary at /usr/local/bin/<name>
# (build/server-image/kube-apiserver/Dockerfile); kubeadm/Talos manifests exec
# it by that name (#3908).
RUN ln -s /app/api-server /usr/local/bin/kube-apiserver
COPY deploy/api-server/entrypoint.sh /app/entrypoint.sh
RUN chmod +x /app/entrypoint.sh

EXPOSE 6443

# Revision label last, so a new commit only invalidates metadata, not the
# apt/COPY layers above it.
ARG KUBERNETES_RS_GIT_SHA=""
LABEL org.opencontainers.image.revision="${KUBERNETES_RS_GIT_SHA}" \
      org.opencontainers.image.source="https://github.com/indyjonesnl/kubernetes-rs"
ENTRYPOINT ["/app/entrypoint.sh"]
CMD ["--bind-address", "0.0.0.0:6443", "--etcd-servers", "http://etcd:2379"]

# ---------------------------------------------------------------------
# Stage 4: kubelet runtime. Needs CNI plugins on /opt/cni/bin and the
# kubernetes-rs CNI conflist on /etc/cni/net.d/.
# ---------------------------------------------------------------------
FROM debian:sid-slim AS kubelet

# 8 MiB tokio worker stacks (the default is 2 MiB): the kubelet aborts with
# "thread 'tokio-rt-worker' has overflowed its stack" (exit 139) under
# parallel pod churn otherwise. Compose files that set it explicitly still win.
ENV RUST_MIN_STACK=8388608

# nfs-common provides /sbin/mount.nfs, the helper `mount -t nfs` execs for the
# nfs volume plugin (#3333). mount(8)/umount come from the base util-linux.
# Upstream's mount-utils execs plain `mount`/`umount`
# (staging/src/k8s.io/mount-utils/mount_linux.go: `exec.Command("umount", ...)`,
# defaultMountCommand "mount") and leaves the nfs helper to the host; kind's
# node image installs it (`nfs-common` in images/base/Dockerfile). Hosts
# without an NFS server/client are unaffected: the helper is only exec'd when a
# pod uses an nfs volume. Installed with --no-install-recommends in its own
# apt step: ~+4.7 MiB on disk (rpcbind, libnfsidmap, libtirpc, ...), versus
# ~+47 MiB if recommends were pulled in.
RUN apt-get update && apt-get install -y \
    ca-certificates \
    libssl3 \
    openssl \
    iproute2 \
    iptables \
    curl \
    && apt-get install -y --no-install-recommends nfs-common \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Install CNI plugins. Use `--retry` to survive transient GitHub
# download resets — an earlier canary build hit `curl: (35) Recv
# failure: Connection reset by peer` 150s into this URL because plain
# `curl -L` does not retry on connection-level errors. Download to a
# temp file rather than piping to tar so curl's non-zero exit is not
# masked by tar's success on a truncated stream.
RUN mkdir -p /opt/cni/bin && \
    ARCH=$(dpkg --print-architecture) && \
    curl -fSL --retry 5 --retry-all-errors --retry-delay 5 \
        https://github.com/containernetworking/plugins/releases/download/v1.4.0/cni-plugins-linux-${ARCH}-v1.4.0.tgz \
        -o /tmp/cni-plugins.tgz && \
    tar -C /opt/cni/bin -xzf /tmp/cni-plugins.tgz && \
    rm /tmp/cni-plugins.tgz

RUN mkdir -p /etc/cni/net.d
COPY cni-config/10-kubernetes-rs.conflist /etc/cni/net.d/

COPY --from=binaries /kubelet /app/kubelet
RUN ln -s /app/kubelet /usr/local/bin/kubelet

# Upstream (Go) kubectl, release-1.35 binary from dl.k8s.io, sha256-verified.
# It reaches the api-server with the kubelet's own client kubeconfig, mounted at
# /root/.kubernetes-rs/certs (compose), via kubectl's default ~/.kube/config.
ARG KUBECTL_VERSION=v1.35.9
RUN ARCH=$(dpkg --print-architecture) && \
    curl -fSL --retry 5 --retry-all-errors --retry-delay 5 \
        "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/${ARCH}/kubectl" -o /usr/local/bin/kubectl && \
    curl -fSL --retry 5 --retry-all-errors --retry-delay 5 \
        "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/${ARCH}/kubectl.sha256" -o /tmp/kubectl.sha256 && \
    echo "$(cat /tmp/kubectl.sha256)  /usr/local/bin/kubectl" | sha256sum -c - && \
    chmod +x /usr/local/bin/kubectl && rm /tmp/kubectl.sha256 && \
    mkdir -p /root/.kube && ln -s /root/.kubernetes-rs/certs/kubelet.conf /root/.kube/config

# Entrypoint installs a route to the pod CIDR via the containerd container so
# the kubelet can dial pod IPs for probes + HTTP lifecycle hooks (mirrors the
# api-server entrypoint). iproute2 is installed above; needs NET_ADMIN /
# privileged (the compose kubelet is privileged).
COPY deploy/kubelet/entrypoint.sh /app/entrypoint.sh
RUN chmod +x /app/entrypoint.sh

# NOTE: do NOT declare `VOLUME ["/var/run"]` here. The container runtime
# socket is provided by the compose *bind* mount (/run/.../podman.sock or
# /var/run/docker.sock), not by a Docker volume. Declaring /var/run a VOLUME
# makes Docker create a fresh anonymous volume at /var/run on every container
# start; the bind-mounted sockets then live inside that volume, and with the
# rshared KUBELET_VOLUMES_PATH bind joining the host's shared mount peer group,
# each kubelet restart recursively copies the socket mounts into the
# accumulating anonymous volumes' _data dirs — a 2^n host mount-table explosion
# that exhausts fs.mount-max during crash-loops. See #66.

# Revision label last, so a new commit only invalidates metadata, not the
# apt/COPY layers above it.
ARG KUBERNETES_RS_GIT_SHA=""
LABEL org.opencontainers.image.revision="${KUBERNETES_RS_GIT_SHA}" \
      org.opencontainers.image.source="https://github.com/indyjonesnl/kubernetes-rs"
ENTRYPOINT ["/app/entrypoint.sh"]
CMD ["--hostname-override", "node-1", "--fail-swap-on=false", "--etcd-servers", "http://etcd:2379"]

# ---------------------------------------------------------------------
# Stage 5: scheduler runtime.
# ---------------------------------------------------------------------
FROM debian:sid-slim AS scheduler

RUN apt-get update && apt-get install -y \
    ca-certificates \
    libssl3 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY --from=binaries /scheduler /app/scheduler
RUN ln -s /app/scheduler /usr/local/bin/kube-scheduler

# Revision label last, so a new commit only invalidates metadata, not the
# apt/COPY layers above it.
ARG KUBERNETES_RS_GIT_SHA=""
LABEL org.opencontainers.image.revision="${KUBERNETES_RS_GIT_SHA}" \
      org.opencontainers.image.source="https://github.com/indyjonesnl/kubernetes-rs"
ENTRYPOINT ["/app/scheduler"]
CMD ["--etcd-servers", "http://etcd:2379"]

# ---------------------------------------------------------------------
# Stage 6: controller-manager runtime.
# ---------------------------------------------------------------------
FROM debian:sid-slim AS controller-manager

RUN apt-get update && apt-get install -y \
    ca-certificates \
    libssl3 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY --from=binaries /controller-manager /app/controller-manager
RUN ln -s /app/controller-manager /usr/local/bin/kube-controller-manager

# Revision label last, so a new commit only invalidates metadata, not the
# apt/COPY layers above it.
ARG KUBERNETES_RS_GIT_SHA=""
LABEL org.opencontainers.image.revision="${KUBERNETES_RS_GIT_SHA}" \
      org.opencontainers.image.source="https://github.com/indyjonesnl/kubernetes-rs"
ENTRYPOINT ["/app/controller-manager"]
CMD ["--etcd-servers", "http://etcd:2379"]

# ---------------------------------------------------------------------
# Stage 7: kube-proxy runtime. Needs iptables for service routing, and kmod
# (modprobe) to load br_netfilter on startup so bridge-nf-call-iptables can be
# enabled — required for NodePort traffic to a node's bridge IP to hit the
# host-netns DNAT rules. The host module tree is bind-mounted at /lib/modules.
# ---------------------------------------------------------------------
FROM debian:sid-slim AS kube-proxy

RUN apt-get update && apt-get install -y \
    ca-certificates \
    libssl3 \
    iptables \
    iproute2 \
    kmod \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY --from=binaries /kube-proxy /app/kube-proxy
RUN ln -s /app/kube-proxy /usr/local/bin/kube-proxy

# Revision label last, so a new commit only invalidates metadata, not the
# apt/COPY layers above it.
ARG KUBERNETES_RS_GIT_SHA=""
LABEL org.opencontainers.image.revision="${KUBERNETES_RS_GIT_SHA}" \
      org.opencontainers.image.source="https://github.com/indyjonesnl/kubernetes-rs"
ENTRYPOINT ["/app/kube-proxy"]
CMD ["--node-name", "node-1"]

# ---------------------------------------------------------------------
# Stage 8: dns runtime. Serves cluster.local on UDP+TCP/53, replaces
# the CoreDNS pod from bootstrap-cluster.yaml. Stays a separate stage
# rather than bundling into the api-server / kube-proxy images so the
# blast radius of a DNS-only restart is one container, matching the
# CoreDNS pattern it replaces.
# ---------------------------------------------------------------------
FROM debian:sid-slim AS dns

RUN apt-get update && apt-get install -y \
    ca-certificates \
    libssl3 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY --from=binaries /kubernetes-rs-dns /app/kubernetes-rs-dns

# 53 is privileged on Linux. The compose entry adds NET_BIND_SERVICE
# (or runs as root) so this works without sysctl knobs.
EXPOSE 53/udp
EXPOSE 53/tcp

# Revision label last, so a new commit only invalidates metadata, not the
# apt/COPY layers above it.
ARG KUBERNETES_RS_GIT_SHA=""
LABEL org.opencontainers.image.revision="${KUBERNETES_RS_GIT_SHA}" \
      org.opencontainers.image.source="https://github.com/indyjonesnl/kubernetes-rs"
ENTRYPOINT ["/app/kubernetes-rs-dns"]
# No CMD: the in-cluster Deployment runs arg-free so the binary
# autodetects ClientConfig::in_cluster(); a baked-in --etcd-servers
# default would defeat that detection (clap sees an explicit flag).

# ---------------------------------------------------------------------
# Stage: kubectl runtime. Replaces the standalone kubectl.Dockerfile, which
# compiled kubectl a second time; this packages the binary from `binaries`.
# ---------------------------------------------------------------------
FROM debian:sid-slim AS kubectl

RUN apt-get update && apt-get install -y \
    ca-certificates \
    libssl3 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY --from=binaries /kubectl /app/kubectl

# Revision label last, so a new commit only invalidates metadata, not the
# apt/COPY layers above it.
ARG KUBERNETES_RS_GIT_SHA=""
LABEL org.opencontainers.image.revision="${KUBERNETES_RS_GIT_SHA}" \
      org.opencontainers.image.source="https://github.com/indyjonesnl/kubernetes-rs"
ENTRYPOINT ["/app/kubectl"]
CMD ["--server", "http://api-server:6443"]

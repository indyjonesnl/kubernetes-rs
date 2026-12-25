# Runner image for the ARC runner scale sets (gha-runner-scale-set).
#
# Pre-bakes what every Rust CI job otherwise installs per run:
# - the pinned Rust toolchain (rustup + clippy + rustfmt), the same version as
#   rust-toolchain.toml (the build workflow passes it as RUST_TOOLCHAIN)
# - cargo-nextest, sccache
# - system build deps the workspace needs: protoc + well-known protos,
#   mold + clang (the checked-in .cargo/config.toml links x86_64 with
#   clang -fuse-ld=mold), pkg-config + libssl-dev, jq (used by fmt.yml)
# - the docker compose v2 plugin for the DinD tiers
#
# x86_64 only (the plugin and sccache downloads below are x86_64 builds).
#
# Built and pushed by .github/workflows/build-runner-image.yml. The scale
# sets' helm values pin the pushed `sha-<short>` tag; `:latest` cannot clear an
# Outdated scale set, only a changed pod spec (a new tag) does (#2002).
FROM ghcr.io/actions/actions-runner:latest

LABEL org.opencontainers.image.source="https://github.com/indyjonesnl/kubernetes-rs" \
      org.opencontainers.image.description="ARC runner image for kubernetes-rs CI (Rust toolchain, nextest, sccache, mold, clang, protoc, compose)"

# A failed download in a `curl | tar` pipe must fail the build, not just the
# last command of the pipe.
SHELL ["/bin/bash", "-o", "pipefail", "-c"]

USER root

RUN apt-get update -qq \
 && apt-get install -y --no-install-recommends \
      protobuf-compiler libprotobuf-dev \
      mold clang \
      pkg-config libssl-dev \
      build-essential \
      jq curl ca-certificates git \
 && rm -rf /var/lib/apt/lists/*

USER runner
ARG RUST_TOOLCHAIN=1.100.1
ENV RUSTUP_HOME=/home/runner/.rustup \
    CARGO_HOME=/home/runner/.cargo \
    PATH=/home/runner/.cargo/bin:/usr/local/bin:/usr/bin:/bin

RUN curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs \
    | sh -s -- -y --default-toolchain "${RUST_TOOLCHAIN}" --profile minimal \
        --component clippy --component rustfmt \
 && rustup --version \
 && cargo --version \
 && rustc --version \
 && rustfmt --version \
 && cargo clippy --version

# cargo-nextest binary, prebuilt from the official release feed
RUN curl -LsSf https://get.nexte.st/latest/linux \
      | tar zxf - -C /home/runner/.cargo/bin \
 && cargo nextest --version

# docker-compose v2 plugin. gha-runner-scale-set's stock DinD bundle ships the
# docker CLI but not the compose plugin, so the conformance tier (which brings
# the cluster up with `docker compose up`) needs the binary. Drop it into the
# runner user's plugin directory: no root and no global PATH change.
# Pinned to a release tag; bumps land here, not in workflow files.
ENV DOCKER_COMPOSE_VERSION=v2.30.3
RUN mkdir -p /home/runner/.docker/cli-plugins \
 && curl -fsSL \
      "https://github.com/docker/compose/releases/download/${DOCKER_COMPOSE_VERSION}/docker-compose-linux-x86_64" \
      -o /home/runner/.docker/cli-plugins/docker-compose \
 && chmod +x /home/runner/.docker/cli-plugins/docker-compose \
 && /home/runner/.docker/cli-plugins/docker-compose version

# sccache: shared rustc compilation cache. The runner pods set RUSTC_WRAPPER=sccache
# and SCCACHE_* (an in-cluster S3 cache), so the binary MUST be on PATH or every
# cargo build / clippy / nextest fails with "RUSTC_WRAPPER not found". The musl
# build is statically linked and portable across the runner base image.
ENV SCCACHE_VERSION=v0.23.0
RUN curl -fsSL \
      "https://github.com/mozilla/sccache/releases/download/${SCCACHE_VERSION}/sccache-${SCCACHE_VERSION}-x86_64-unknown-linux-musl.tar.gz" \
      | tar xz -C /tmp \
 && mv "/tmp/sccache-${SCCACHE_VERSION}-x86_64-unknown-linux-musl/sccache" /home/runner/.cargo/bin/sccache \
 && chmod +x /home/runner/.cargo/bin/sccache \
 && rm -rf "/tmp/sccache-${SCCACHE_VERSION}-x86_64-unknown-linux-musl" \
 && sccache --version

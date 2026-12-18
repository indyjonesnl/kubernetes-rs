# ARC runner image

`Dockerfile` builds the image the ARC runner scale sets run
(`ghcr.io/indyjonesnl/kubernetes-rs/arc-runner`): the stock
`actions-runner` image plus the pinned Rust toolchain (clippy, rustfmt),
cargo-nextest, sccache, mold + clang (the checked-in `.cargo/config.toml`
links x86_64 with `clang -fuse-ld=mold`), protoc with the well-known protos,
pkg-config, libssl-dev, jq and the docker compose v2 plugin. It is x86_64 only.

`.github/workflows/build-runner-image.yml` builds it on every change under
this directory (pull requests build only) and pushes `:sha-<short>`, `:latest`
and `:<date>-<short>` from `main`. The Rust version is read from
`rust-toolchain.toml`, so bump the toolchain, then rebuild.

Pin a scale set to a `sha-<short>` or dated tag, never `:latest`: ARC only
rolls out a changed pod spec, and a scale set that went Outdated (the base
runner too old to register) is cleared by pointing it at a new tag (#2002).
There is no scheduled rebuild (scheduled workflows are disabled, #4477); run
the workflow by hand when that happens.

The helm values for the scale sets are not kept in this repository. See
`docs/CI.md` for the scale set names.

Local check (what the workflow builds):

```bash
docker build --build-arg RUST_TOOLCHAIN=$(sed -n 's/^channel *= *"\(.*\)"/\1/p' rust-toolchain.toml) ci/arc-runner
```

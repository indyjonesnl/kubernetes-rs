# kubernetes-rs

> **Disclaimer:** kubernetes-rs is an independent open-source project. It is not affiliated with, endorsed by, or sponsored by the Kubernetes project, the Linux Foundation, or the CNCF. Kubernetes is a trademark of The Linux Foundation; the name kubernetes-rs only describes the goal of implementing Kubernetes in Rust.
>
> kubernetes-rs derives from [calfonso/rusternetes](https://github.com/calfonso/rusternetes) (Apache-2.0).

[![Node Conformance](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Findyjonesnl%2Fkubernetes-rs%2Fbadges%2Fnode-conformance.json)](https://github.com/indyjonesnl/kubernetes-rs/actions/workflows/node-conformance.yml)

[![sig-node](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Findyjonesnl%2Fkubernetes-rs%2Fbadges%2Fsig-node.json)](https://github.com/indyjonesnl/kubernetes-rs/actions/workflows/conformance-sig-node.yml)

[![sig-api-machinery](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Findyjonesnl%2Fkubernetes-rs%2Fbadges%2Fsig-api-machinery.json)](https://github.com/indyjonesnl/kubernetes-rs/actions/workflows/conformance-sig-api-machinery.yml)

[![sig-storage](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Findyjonesnl%2Fkubernetes-rs%2Fbadges%2Fsig-storage.json)](https://github.com/indyjonesnl/kubernetes-rs/actions/workflows/conformance-sig-storage.yml)

[![sig-apps](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Findyjonesnl%2Fkubernetes-rs%2Fbadges%2Fsig-apps.json)](https://github.com/indyjonesnl/kubernetes-rs/actions/workflows/conformance-sig-apps.yml)

[![sig-network](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Findyjonesnl%2Fkubernetes-rs%2Fbadges%2Fsig-network.json)](https://github.com/indyjonesnl/kubernetes-rs/actions/workflows/conformance-sig-network.yml)

[![sig-cli](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Findyjonesnl%2Fkubernetes-rs%2Fbadges%2Fsig-cli.json)](https://github.com/indyjonesnl/kubernetes-rs/actions/workflows/conformance-sig-cli.yml)

[![sig-scheduling](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Findyjonesnl%2Fkubernetes-rs%2Fbadges%2Fsig-scheduling.json)](https://github.com/indyjonesnl/kubernetes-rs/actions/workflows/conformance-sig-scheduling.yml)

[![sig-auth](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Findyjonesnl%2Fkubernetes-rs%2Fbadges%2Fsig-auth.json)](https://github.com/indyjonesnl/kubernetes-rs/actions/workflows/conformance-sig-auth.yml)

[![sig-instrumentation](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Findyjonesnl%2Fkubernetes-rs%2Fbadges%2Fsig-instrumentation.json)](https://github.com/indyjonesnl/kubernetes-rs/actions/workflows/conformance-sig-instrumentation.yml)

[![sig-architecture](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Findyjonesnl%2Fkubernetes-rs%2Fbadges%2Fsig-architecture.json)](https://github.com/indyjonesnl/kubernetes-rs/actions/workflows/conformance-sig-architecture.yml)

<!-- Vanilla module swap: one kubernetes-rs component at a time inside an otherwise
     unmodified upstream Kubernetes cluster. Each badge is that module's own
     nightly run (docs/testing/vanilla-module-swap.md). -->
[![vanilla kubelet](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Findyjonesnl%2Fkubernetes-rs%2Fbadges%2Fvanilla-swap-kubelet.json)](https://github.com/indyjonesnl/kubernetes-rs/actions/workflows/vanilla-swap-kubelet.yml)

[![vanilla api-server](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Findyjonesnl%2Fkubernetes-rs%2Fbadges%2Fvanilla-swap-api-server.json)](https://github.com/indyjonesnl/kubernetes-rs/actions/workflows/vanilla-swap-api-server.yml)

[![vanilla scheduler](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Findyjonesnl%2Fkubernetes-rs%2Fbadges%2Fvanilla-swap-scheduler.json)](https://github.com/indyjonesnl/kubernetes-rs/actions/workflows/vanilla-swap-scheduler.yml)

[![vanilla controller-manager](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Findyjonesnl%2Fkubernetes-rs%2Fbadges%2Fvanilla-swap-controller-manager.json)](https://github.com/indyjonesnl/kubernetes-rs/actions/workflows/vanilla-swap-controller-manager.yml)

[![vanilla kube-proxy](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Findyjonesnl%2Fkubernetes-rs%2Fbadges%2Fvanilla-swap-kube-proxy.json)](https://github.com/indyjonesnl/kubernetes-rs/actions/workflows/vanilla-swap-kube-proxy.yml)

<!-- Third-party operator smoke: cert-manager installs and reconciles end-to-end
     on the full kubernetes-rs stack (scripts/run-cert-manager-smoke.sh). -->
[![cert-manager smoke](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Findyjonesnl%2Fkubernetes-rs%2Fbadges%2Fcert-manager-smoke.json)](https://github.com/indyjonesnl/kubernetes-rs/actions/workflows/cert-manager-smoke.yml)

## Project status

kubernetes-rs targets Kubernetes 1.35 parity: every API-server, scheduler, controller-manager, kubelet, kube-proxy and kubectl behaviour that upstream Go Kubernetes has, except cloud providers (only `--cloud-provider=external` is supported). Each behaviour is ported from the upstream source, not re-derived, and checked against the Go implementation with differential oracles and the conformance suites shown above. Today the whole control plane and the node components run together, either as separate services or as one all-in-one binary on embedded SQLite, with containerd as the CRI runtime and CNI, CSI and CRI as hard contracts. Most of the surface is ported: a from-scratch comparison with upstream (2026-12-18) found the scheduler, the resource catalogs and kube-proxy largely complete, and the remaining gaps are tracked as issues. The larger ones are in the less-travelled paths. In the control plane they are namespace deletion driven by discovery, dual-stack EndpointSlices, the garbage collector's dependency graph, and the NodeRestriction and ValidatingAdmissionPolicy details. In the request path they are watch timeouts, streaming responses for large lists and Table options. In the kubelet they are eviction ordering, config-file fields that are only accepted as flags, and some events. In kubectl they are exec and attach transport security, `patch`, `describe` and `get` output. Across all binaries the logging and metrics flags and client rate limits still differ from upstream. Next we are finishing the installable single-server release for small hardware such as a Raspberry Pi (installer, release binaries, flannel, then CoreDNS and local-path-provisioner), hardening it (certificate rotation, secrets-encryption follow-ups), and measuring idle memory and build time. After that we work through the parity issues by value until the oracle divergence lists are empty and the conformance legs stay green.

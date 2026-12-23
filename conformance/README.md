# Upstream-oracle conformance fixtures

Rust-only tests prove the code does what we expect; these prove it does what
Kubernetes does. Each suite has hand-written fixtures plus `*.expected.json`
produced by the real Go code in `../kubernetes` (`release-1.35`).

- `kubelet-config/*.yaml` : `KubeletConfiguration` fixtures. Expected output is
  the defaulted fields, accept/reject, and the exact ordered validation errors
  from `SetDefaults_KubeletConfiguration` + `ValidateKubeletConfiguration`.
- `kubelet-config/cpuset-cases.json` : edge cases + seeded random inputs for
  `k8s.io/utils/cpuset.Parse`; expected (elements and exact error text, e.g.
  `strconv.Atoi: parsing "abc": invalid syntax`) in `cpuset.expected.json`.
- `kubelet-config/oracle/main.go` : the oracle. Dev tool only; it is copied
  temporarily into the upstream checkout (removed on exit) and run with the
  vendored deps. It is never a Rust runtime dependency.

Regenerate after adding a fixture or moving the upstream pin:

    bash conformance/regen-kubelet-config.sh      # K8S_DIR=... to override

Consumed by `crates/kubelet/tests/it/root_unit/kubelet_config_oracle.rs`, which
needs no Go. To add a subsystem (topology manager, ...), add a fixture dir and
extend the oracle the same way.

## Known gaps

`kubelet_config_oracle.rs` keeps one list, `KNOWN_DECODE_GAPS`. An entry must still
fail; when a fix lands the test tells you to delete it. Do not add entries.
There is no list for differing output: fix the Rust.


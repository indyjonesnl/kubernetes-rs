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

## Known gaps (asserted, not hidden)

`kubelet_config_oracle.rs` keeps two lists. An entry must still fail; when a
fix lands the test tells you to delete it.

- `KNOWN_DECODE_GAPS`: `image-maximum-gc-age-negative`. Config durations are
  unsigned `std::time::Duration`; upstream `metav1.Duration` is signed.
- `KNOWN_DIVERGENCES`: empty. Do not add a permanent exception.

Per-config `featureGates` follow upstream: validation and gate-dependent
defaulting run on `DeepCopy()` + `SetFromMap` of the process gates
(`LocalGates`). Upstream panics while defaulting on a bad `featureGates` map;
the oracle records that as `decodeError` and Rust must return the same error
text from validation.

The oracle compares every decoded field added so far plus Go's own encoding
(`encoded`, v1beta1 encoder): fields without a default must serialize exactly
as Go does (`omitempty` drops empty strings, lists and maps).

Upstream rules in `ValidateKubeletConfiguration` that Rust does not implement
yet (no fixtures until they are ported): nodeLeaseDurationSeconds, eventBurst,
eventRecordQPS, healthzPort, cpuCFSQuotaPeriod, iptables bits, kubeAPI
QPS/burst, nodeStatusMaxImages, maxOpenFiles, maxPods, oomScoreAdj,
podsPerCore, port, readOnlyPort, registry QPS/burst, maxParallelImagePulls,
serverTLSBootstrap, runOnce, taints, shutdown grace periods, memorySwap,
hairpinMode, image pull credentials policy, tracing, memoryThrottlingFactor,
podLogsDir, showHiddenMetricsForVersion.

`kubelet-config/UPSTREAM` pins the branch and exact commit. The script refuses
to run against any other commit; move the pin on purpose with
`UPDATE_PIN=1 bash conformance/regen-kubelet-config.sh`. It works in a unique
temp dir under `cmd/` that it alone removes.

Go map iteration is random: keep at most one error per `limits` map in a
fixture, or the expected order is not reproducible.

Standing rule: every substantial subsystem port ships with oracle fixtures.

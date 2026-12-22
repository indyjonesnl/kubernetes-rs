//! Differential test against upstream (release-1.35) for kubelet config
//! defaulting + validation. Fixtures and expected results live in
//! `conformance/kubelet-config/`; the `*.expected.json` files are produced by
//! the real Go code via `conformance/regen-kubelet-config.sh`.

use kubernetes_rs_kubelet_runtime::config::KubeletConfiguration;
use serde_json::{json, Value};
use std::path::PathBuf;

/// Fixtures whose YAML the Rust config cannot represent yet. Each must still
/// fail to deserialize: when one starts working, remove it from this list so
/// the oracle comparison covers it.
const KNOWN_DECODE_GAPS: &[(&str, &str)] = &[(
    "image-maximum-gc-age-negative",
    "durations are std::time::Duration (unsigned); upstream metav1.Duration is signed",
)];

/// Fixtures that decode but still differ from upstream, with the *exact*
/// Rust-side validation errors we produce today. Empty: no known divergences.
/// An entry must keep differing from upstream, so a fix forces its removal.
const KNOWN_DIVERGENCES: &[(&str, &str, &[&str])] = &[];

/// Fields with no upstream default: the Go-encoded value is exactly the input,
/// so Rust's serialization must match it, including omitempty on empty values.
const ENCODED_FIELDS: &[&str] = &[
    "cpuManagerPolicyOptions",
    "topologyManagerPolicyOptions",
    "reservedSystemCPUs",
    "reservedMemory",
    "qosReserved",
    "systemReservedCgroup",
    "kubeReservedCgroup",
    "kubeletCgroups",
    "systemCgroups",
    "cgroupRoot",
    "featureGates",
];

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/kubelet-config")
}

fn actual_defaults(c: &KubeletConfiguration) -> Value {
    let log = c.effective_container_log_config();
    json!({
        "cgroupDriver": c.effective_cgroup_driver(),
        "cgroupRoot": c.cgroup_root.clone().unwrap_or_default(),
        "cgroupsPerQOS": c.effective_cgroups_per_qos(),
        "cpuManagerPolicy": c.effective_cpu_manager_policy(),
        "enforceNodeAllocatable": c.effective_enforce_node_allocatable(),
        "memoryManagerPolicy": c.effective_memory_manager_policy(),
        "systemCgroups": c.system_cgroups.clone().unwrap_or_default(),
        "topologyManagerPolicy": c.effective_topology_manager_policy(),
        "topologyManagerScope": c.effective_topology_manager_scope(),
        "imageGCHighThresholdPercent": c.effective_image_gc_high_threshold_percent(),
        "imageGCLowThresholdPercent": c.effective_image_gc_low_threshold_percent(),
        "imageMinimumGCAgeNs": c.effective_image_minimum_gc_age().as_nanos() as i64,
        "imageMaximumGCAgeNs": c.effective_image_maximum_gc_age().as_nanos() as i64,
        "containerLogMaxWorkers": log.max_workers,
        "containerLogMonitorIntervalNs": log.monitor_interval.as_nanos() as i64,
        "containerLogMaxFiles": log.max_files,
        "maxContainerRestartPeriodNs": c.effective_max_container_restart_period().as_nanos() as i64,
        "enableSystemLogHandler": c.system_log_handler_enabled(),
        "enableSystemLogQuery": c.system_log_query_enabled(),
        "cpuManagerPolicyOptions": c.cpu_manager_policy_options.clone().unwrap_or_default(),
        "topologyManagerPolicyOptions": c.topology_manager_policy_options.clone().unwrap_or_default(),
        "reservedSystemCPUs": c.reserved_system_cpus.clone().unwrap_or_default(),
        "qosReserved": c.qos_reserved.clone().unwrap_or_default(),
        "systemReservedCgroup": c.system_reserved_cgroup.clone().unwrap_or_default(),
        "kubeReservedCgroup": c.kube_reserved_cgroup.clone().unwrap_or_default(),
        "kubeletCgroups": c.kubelet_cgroups.clone().unwrap_or_default(),
        "featureGates": c.feature_gates.clone().unwrap_or_default(),
    })
}

#[test]
fn kubelet_config_matches_upstream_oracle() {
    let mut names = Vec::new();
    for e in std::fs::read_dir(dir()).unwrap() {
        let p = e.unwrap().path();
        if p.extension().is_some_and(|x| x == "yaml") {
            names.push(p.file_stem().unwrap().to_string_lossy().into_owned());
        }
    }
    names.sort();
    assert!(names.len() >= 10, "fixtures missing: {names:?}");
    let mut failures = Vec::new();
    for name in &names {
        let yaml = std::fs::read_to_string(dir().join(format!("{name}.yaml"))).unwrap();
        let expected: Value = serde_json::from_str(
            &std::fs::read_to_string(dir().join(format!("{name}.expected.json")))
                .unwrap_or_else(|_| panic!("{name}: run conformance/regen-kubelet-config.sh")),
        )
        .unwrap();
        if let Some(derr) = expected.get("decodeError").and_then(|v| v.as_str()) {
            // Upstream panics while defaulting (bad featureGates). Rust has no
            // defaulting pass; validation must surface the same error text.
            let config: KubeletConfiguration = serde_yaml::from_str(&yaml).unwrap();
            let want = derr.rsplit(", error: ").next().unwrap();
            let errs = config.validation_errors();
            if errs != [want.to_string()] {
                failures.push(format!(
                    "{name}: upstream decode error {want:?}, got {errs:?}"
                ));
            }
            continue;
        }
        let config: KubeletConfiguration = match serde_yaml::from_str(&yaml) {
            Ok(c) => {
                assert!(
                    KNOWN_DECODE_GAPS.iter().all(|(n, _)| n != name),
                    "{name} now decodes: remove it from KNOWN_DECODE_GAPS"
                );
                c
            }
            Err(e) => {
                assert!(
                    KNOWN_DECODE_GAPS.iter().any(|(n, _)| n == name),
                    "{name}: unexpected decode error {e}"
                );
                continue;
            }
        };
        let errs = config.validation_errors();
        // Serialization follows Go's omitempty: compare the fields that have no
        // defaulting (so the encoded Go value is exactly the input) key by key.
        let rust_json = serde_json::to_value(&config).unwrap();
        for key in ENCODED_FIELDS {
            let (got, want) = (rust_json.get(*key), expected["encoded"].get(*key));
            if got != want {
                failures.push(format!(
                    "{name}: encoded {key}\n  got  {got:?}\n  want {want:?}"
                ));
            }
        }
        let want_errs: Vec<String> = expected["errors"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect();
        if actual_defaults(&config) != expected["defaults"] {
            failures.push(format!(
                "{name}: defaults\n  got  {}\n  want {}",
                actual_defaults(&config),
                expected["defaults"]
            ));
        }
        if let Some((_, reason, pinned)) = KNOWN_DIVERGENCES.iter().find(|(n, _, _)| n == name) {
            let pinned: Vec<String> = pinned.iter().map(|e| e.to_string()).collect();
            if errs != pinned {
                failures.push(format!(
                    "{name}: known divergence ({reason}) changed\n  got    {errs:?}\n  pinned {pinned:?}"
                ));
            }
            if errs == want_errs {
                failures.push(format!(
                    "{name} now matches upstream: remove it from KNOWN_DIVERGENCES"
                ));
            }
            continue;
        }
        if errs.is_empty() != expected["accepted"].as_bool().unwrap() {
            failures.push(format!("{name}: accepted mismatch, got errors {errs:?}"));
        }
        if errs != want_errs {
            failures.push(format!(
                "{name}: errors\n  got  {errs:?}\n  want {want_errs:?}"
            ));
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}

#[test]
fn cpuset_parse_matches_upstream_oracle() {
    let expected: serde_json::Map<String, Value> =
        serde_json::from_str(&std::fs::read_to_string(dir().join("cpuset.expected.json")).unwrap())
            .unwrap();
    assert!(expected.len() > 100);
    let mut failures = Vec::new();
    for (input, want) in &expected {
        let got = kubernetes_rs_kubelet_runtime::cpuset::parse(input);
        let want_ok = want["ok"].as_bool().unwrap();
        match got {
            Ok(set) => {
                let want_elems: Vec<i64> = want["elements"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|v| v.as_i64().unwrap())
                    .collect();
                let got_elems: Vec<i64> = set.elements().iter().map(|&c| c as i64).collect();
                if !want_ok || got_elems != want_elems {
                    failures.push(format!(
                        "{input:?}: got {got_elems:?}, want ok={want_ok} {want_elems:?}"
                    ));
                }
            }
            Err(e) => {
                if want_ok {
                    failures.push(format!("{input:?}: got error {e}, want ok"));
                } else if e.to_string() != want["error"].as_str().unwrap() {
                    failures.push(format!(
                        "{input:?}: error text\n  got  {e}\n  want {}",
                        want["error"]
                    ));
                }
            }
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}

#[test]
fn kubelet_config_fixtures_roundtrip_semantically() {
    // YAML -> Rust -> YAML -> Rust must be a fixed point, including unset vs
    // explicit-empty vs false distinctions.
    for e in std::fs::read_dir(dir()).unwrap() {
        let p = e.unwrap().path();
        if p.extension().is_none_or(|x| x != "yaml") {
            continue;
        }
        let yaml = std::fs::read_to_string(&p).unwrap();
        let Ok(first) = serde_yaml::from_str::<KubeletConfiguration>(&yaml) else {
            continue; // KNOWN_DECODE_GAPS, asserted in the oracle test
        };
        let again: KubeletConfiguration =
            serde_yaml::from_str(&serde_yaml::to_string(&first).unwrap()).unwrap();
        assert_eq!(
            serde_json::to_value(&first).unwrap(),
            serde_json::to_value(&again).unwrap(),
            "{p:?}"
        );
        // Go's omitempty drops explicit-empty values on encode, so a re-decoded
        // `enforceNodeAllocatable: []` is defaulted to ["pods"]; only compare
        // validation where no empty value was in play.
        let stem = p.file_stem().unwrap().to_string_lossy().into_owned();
        if !stem.contains("empty") {
            assert_eq!(
                first.validation_errors(),
                again.validation_errors(),
                "{p:?}"
            );
        }
    }
    let load = |n: &str| -> KubeletConfiguration {
        serde_yaml::from_str(&std::fs::read_to_string(dir().join(n)).unwrap()).unwrap()
    };
    let rt = |c: &KubeletConfiguration| -> KubeletConfiguration {
        serde_yaml::from_str(&serde_yaml::to_string(c).unwrap()).unwrap()
    };
    // Decoding keeps presence (explicit empty list is Some([]), unset None,
    // cgroupsPerQOS: false is Some(false), "" is Some("")); encoding follows
    // Go's omitempty and drops the empty ones (oracle `encoded`), but keeps
    // an explicit false.
    assert_eq!(
        load("explicit-empty-lists.yaml").enforce_node_allocatable,
        Some(vec![])
    );
    assert_eq!(
        load("explicit-empty-strings.yaml").cpu_manager_policy,
        Some(String::new())
    );
    assert_eq!(
        rt(&load("explicit-empty-lists.yaml")).enforce_node_allocatable,
        None
    );
    assert_eq!(rt(&load("defaults.yaml")).enforce_node_allocatable, None);
    assert_eq!(
        rt(&load("cgroups-per-qos-false.yaml")).cgroups_per_qos,
        Some(false)
    );
    assert_eq!(
        rt(&load("explicit-empty-strings.yaml")).cpu_manager_policy,
        None
    );
    assert_eq!(
        rt(&load("reserved-cpus.yaml"))
            .reserved_system_cpus
            .as_deref(),
        Some("0,4-6")
    );
}

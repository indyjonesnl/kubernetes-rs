//! Differential test against upstream (release-1.35) for kubelet config
//! defaulting + validation. Fixtures and expected results live in
//! `conformance/kubelet-config/`; the `*.expected.json` files are produced by
//! the real Go code via `conformance/regen-kubelet-config.sh`.

use kubernetes_rs_kubelet::config::KubeletConfiguration;
use serde_json::{json, Value};
use std::path::PathBuf;

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/kubelet-config")
}

fn actual_defaults(c: &KubeletConfiguration) -> Value {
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
        let config: KubeletConfiguration = serde_yaml::from_str(&yaml).unwrap();
        let errs = config.validation_errors();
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
        let got = kubernetes_rs_kubelet::cpuset::parse(input);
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
        let first: KubeletConfiguration = serde_yaml::from_str(&yaml).unwrap();
        let again: KubeletConfiguration =
            serde_yaml::from_str(&serde_yaml::to_string(&first).unwrap()).unwrap();
        assert_eq!(
            serde_json::to_value(&first).unwrap(),
            serde_json::to_value(&again).unwrap(),
            "{p:?}"
        );
        assert_eq!(
            first.validation_errors(),
            again.validation_errors(),
            "{p:?}"
        );
    }
    // Presence is preserved: explicit empty list stays Some([]), unset stays
    // None, cgroupsPerQOS: false stays Some(false), "" stays Some("").
    let load = |n: &str| -> KubeletConfiguration {
        serde_yaml::from_str(&std::fs::read_to_string(dir().join(n)).unwrap()).unwrap()
    };
    let rt = |c: &KubeletConfiguration| -> KubeletConfiguration {
        serde_yaml::from_str(&serde_yaml::to_string(c).unwrap()).unwrap()
    };
    let lists = rt(&load("explicit-empty-lists.yaml"));
    assert_eq!(lists.enforce_node_allocatable, Some(vec![]));
    assert_eq!(rt(&load("defaults.yaml")).enforce_node_allocatable, None);
    assert_eq!(
        rt(&load("cgroups-per-qos-false.yaml")).cgroups_per_qos,
        Some(false)
    );
    assert_eq!(
        rt(&load("explicit-empty-strings.yaml")).cpu_manager_policy,
        Some(String::new())
    );
    assert_eq!(
        rt(&load("reserved-cpus.yaml"))
            .reserved_system_cpus
            .as_deref(),
        Some("0,4-6")
    );
}

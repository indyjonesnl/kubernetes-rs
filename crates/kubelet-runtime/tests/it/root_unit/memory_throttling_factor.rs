//! `memoryThrottlingFactor` defaulting (v1beta1/defaults.go:295-297) and
//! validation (validation.go:347-349).

use kubernetes_rs_kubelet_runtime::config::KubeletConfiguration;

fn errors(yaml: &str) -> Vec<String> {
    let config: KubeletConfiguration = serde_yaml::from_str(yaml).unwrap();
    config
        .validation_errors()
        .into_iter()
        .filter(|e| e.contains("memoryThrottlingFactor"))
        .collect()
}

#[test]
fn memory_throttling_factor_defaults_to_nine_tenths() {
    assert_eq!(
        KubeletConfiguration::default().effective_memory_throttling_factor(),
        0.9
    );
    let set: KubeletConfiguration = serde_yaml::from_str("memoryThrottlingFactor: 0.5").unwrap();
    assert_eq!(set.effective_memory_throttling_factor(), 0.5);
}

#[test]
fn memory_throttling_factor_must_be_above_zero_and_at_most_one() {
    assert!(errors("memoryThrottlingFactor: 1.0").is_empty());
    assert_eq!(
        errors("memoryThrottlingFactor: 1.5"),
        ["invalid configuration: memoryThrottlingFactor 1.5 must be greater than 0 and less than or equal to 1.0"]
    );
    assert_eq!(errors("memoryThrottlingFactor: 0").len(), 1);
}

//! Port of `TestValidateOverhead` (validation_test.go:24978), driven through
//! `ValidatePodSpec` (validation.go:4712) rather than the private helper.

use kubernetes_rs_common::resources::pod::{Container, PodSpec};
use kubernetes_rs_common::validation::field::Path;
use kubernetes_rs_common::validation::pod::validate_pod_spec;
use std::collections::HashMap;

fn spec_with_overhead(pairs: &[(&str, &str)]) -> PodSpec {
    PodSpec {
        containers: vec![Container {
            name: "c".into(),
            image: "busybox".into(),
            termination_message_policy: Some("File".into()),
            image_pull_policy: Some("IfNotPresent".into()),
            ..Default::default()
        }],
        restart_policy: Some("Always".into()),
        dns_policy: Some("ClusterFirst".into()),
        overhead: Some(
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect::<HashMap<_, _>>(),
        ),
        ..Default::default()
    }
}

fn fields(spec: &PodSpec) -> Vec<String> {
    validate_pod_spec(spec, &Path::new("spec"), false, false)
        .iter()
        .map(|e| e.field.clone())
        .collect()
}

#[test]
fn valid_overhead_for_cpu_and_memory() {
    let s = spec_with_overhead(&[("cpu", "10"), ("memory", "10G")]);
    assert!(fields(&s).is_empty(), "{:?}", fields(&s));
}

#[test]
fn invalid_overhead_resource_name() {
    let s = spec_with_overhead(&[("my.org", "10m")]);
    let got = fields(&s);
    assert!(!got.is_empty());
    assert!(
        got.iter().all(|f| f == "spec.overhead.limits[my.org]"),
        "{got:?}"
    );
}

#[test]
fn unparseable_overhead_quantity() {
    let s = spec_with_overhead(&[("cpu", "bogus")]);
    assert_eq!(fields(&s), vec!["spec.overhead.limits[cpu]".to_string()]);
}

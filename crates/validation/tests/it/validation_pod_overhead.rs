//! Port of `TestValidateOverhead` (validation_test.go:24978), driven through
//! `ValidatePodSpec` (validation.go:4712) rather than the private helper.

use kubernetes_rs_common::resources::pod::{Container, PodSpec};
use kubernetes_rs_validation::field::Path;
use kubernetes_rs_validation::pod::validate_pod_spec;
use std::collections::HashMap;

fn spec_with_overhead(pairs: &[(&str, &str)]) -> PodSpec {
    PodSpec {
        termination_grace_period_seconds: Some(30),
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

fn errs(spec: &PodSpec) -> Vec<(String, String)> {
    validate_pod_spec(spec, &Path::new("spec"), false, false)
        .iter()
        .map(|e| (e.field.clone(), e.detail.clone()))
        .collect()
}

// validateResourceRequirements hugepage branch (validation.go:7844-7848,
// :7957-7966): hugepage overhead must be a multiple of the page size.
#[test]
fn hugepage_overhead_multiples_are_valid() {
    let s = spec_with_overhead(&[
        ("hugepages-2Mi", "4Mi"),
        ("hugepages-1Gi", "2Gi"),
        ("memory", "10Mi"),
    ]);
    assert!(errs(&s).is_empty(), "{:?}", errs(&s));
}

#[test]
fn hugepage_overhead_indivisible_rejected() {
    let s = spec_with_overhead(&[("hugepages-2Mi", "3Mi"), ("memory", "10Mi")]);
    let got = errs(&s);
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(got[0].0, "spec.overhead.limits[hugepages-2Mi]");
    assert!(
        got[0]
            .1
            .contains("is not positive integer multiple of hugepages-2Mi"),
        "{got:?}"
    );
}

#[test]
fn hugepage_overhead_respects_each_page_size() {
    // 3Mi is a multiple of neither 2Mi nor 1Gi; 1Gi is a multiple of 2Mi.
    let s = spec_with_overhead(&[
        ("hugepages-2Mi", "1Gi"),
        ("hugepages-1Gi", "3Mi"),
        ("cpu", "1"),
    ]);
    let got = errs(&s);
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(got[0].0, "spec.overhead.limits[hugepages-1Gi]");
}

#[test]
fn negative_overhead_rejected() {
    let s = spec_with_overhead(&[("cpu", "-1")]);
    let got = errs(&s);
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(got[0].0, "spec.overhead.limits[cpu]");
    assert!(got[0].1.contains("must be greater than or equal to 0"));
}

#[test]
fn fractional_extended_resource_overhead_rejected() {
    let s = spec_with_overhead(&[("example.com/foo", "1500m"), ("cpu", "1")]);
    let got = errs(&s);
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(got[0].0, "spec.overhead.limits[example.com/foo]");
    assert!(got[0].1.contains("must be an integer"));
}

#[test]
fn hugepages_without_cpu_or_memory_forbidden_at_overhead_root() {
    // Upstream reports at fldPath (spec.overhead), not limPath
    // (validation.go:7888-7890).
    let s = spec_with_overhead(&[("hugepages-2Mi", "4Mi")]);
    let got = errs(&s);
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(got[0].0, "spec.overhead");
    assert_eq!(got[0].1, "HugePages require cpu or memory");
}

//! Ports of `TestValidateLeaseCandidate`, `TestValidateLeaseCandidateSpec`,
//! `TestValidateLeaseCandidateUpdate` and `TestValidateCoordinatedLeaseStrategy`
//! (pkg/apis/coordination/validation/validation_test.go:151-345).

use kubernetes_rs_common::resources::coordination::{LeaseCandidate, LeaseCandidateSpec};
use kubernetes_rs_common::validation::field::Path;
use kubernetes_rs_common::validation::leasecandidate::{
    validate_coordinated_lease_strategy, validate_lease_candidate, validate_lease_candidate_spec,
    validate_lease_candidate_update,
};

fn spec(lease: &str, bin: &str, emu: &str, strategy: &str) -> LeaseCandidateSpec {
    LeaseCandidateSpec {
        lease_name: lease.into(),
        binary_version: bin.into(),
        emulation_version: emu.into(),
        strategy: strategy.into(),
        ..Default::default()
    }
}

#[test]
fn lease_candidate_invalid_name_and_namespace() {
    let mut lc = LeaseCandidate::default();
    lc.metadata.name = "invalidName++".into();
    lc.metadata.namespace = Some("==invalid_Namespace==".into());
    assert!(!validate_lease_candidate(&lc).is_empty());
}

#[test]
fn lease_candidate_spec_cases() {
    let cases: Vec<(&str, bool, LeaseCandidateSpec)> = vec![
        (
            "valid",
            false,
            spec("test", "1.30.0", "1.30.0", "OldestEmulationVersion"),
        ),
        (
            "valid custom strategy should not require emulationVersion",
            false,
            spec("test", "1.30.0", "", "custom.com/foo"),
        ),
        (
            "binaryVersion is required",
            true,
            spec("test", "", "", "custom.com/foo"),
        ),
        ("no lease name", true, spec("", "1.30.0", "1.30.0", "")),
        ("bad binaryVersion", true, spec("test", "1.30.1.6", "", "")),
        (
            "emulation should be greater than or equal to binary version",
            true,
            spec("test", "1.29.0", "1.30.0", ""),
        ),
        (
            "strategy bad",
            true,
            spec("test", "1.30.1", "1.30.1", "foo"),
        ),
        (
            "strategy missing",
            true,
            spec("test", "1.30.1", "1.30.1", ""),
        ),
        (
            "strategy good but emulationVersion missing",
            true,
            spec("test", "1.30.1", "", "OldestEmulationVersion"),
        ),
    ];
    for (name, should_err, s) in cases {
        let errs = validate_lease_candidate_spec(&s, &Path::new("foo"));
        assert_eq!(!errs.is_empty(), should_err, "{name}: {errs:?}");
    }
}

#[test]
fn lease_candidate_update_cases() {
    let mk = |lease: &str| {
        let mut lc = LeaseCandidate {
            spec: spec(lease, "1.30.0", "1.30.0", "OldestEmulationVersion"),
            ..Default::default()
        };
        lc.metadata.resource_version = Some("1".into());
        lc
    };
    assert!(validate_lease_candidate_update(&mk("test"), &mk("test")).is_empty());
    let errs = validate_lease_candidate_update(&mk("test-update"), &mk("test"));
    assert!(errs.iter().any(|e| e.field == "spec.leaseName"), "{errs:?}");
}

#[test]
fn coordinated_lease_strategy_cases() {
    for (s, err) in [
        ("foobar", true),
        ("example.com/foobar/toomanyslashes", true),
        ("OldestEmulationVersion", false),
        ("example.com/foobar", false),
    ] {
        let errs = validate_coordinated_lease_strategy(s, &Path::new("spec"));
        assert_eq!(!errs.is_empty(), err, "{s}: {errs:?}");
    }
}

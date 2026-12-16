//! Tests for ServiceCIDR validation (port of upstream `ValidateServiceCIDR`).

use kubernetes_rs_common::resources::servicecidr::{ServiceCIDR, ServiceCIDRSpec};
use kubernetes_rs_common::validation::field::ErrorType;
use kubernetes_rs_common::validation::servicecidr::{
    validate_service_cidr, validate_service_cidr_update,
};

fn sc(cidrs: Vec<&str>) -> ServiceCIDR {
    let mut x = ServiceCIDR {
        type_meta: Default::default(),
        metadata: Default::default(),
        spec: Some(ServiceCIDRSpec {
            cidrs: cidrs.into_iter().map(|s| s.to_string()).collect(),
        }),
        status: None,
    };
    x.metadata.name = "scope".to_string();
    x
}

fn has(errs: &[kubernetes_rs_common::validation::field::Error], field_substr: &str) -> bool {
    errs.iter().any(|e| e.field.contains(field_substr))
}

#[test]
fn valid_single_ipv4_cidr_passes() {
    assert!(validate_service_cidr(&sc(vec!["10.96.0.0/12"])).is_empty());
}

#[test]
fn valid_dual_stack_passes() {
    let errs = validate_service_cidr(&sc(vec!["10.96.0.0/12", "2001:db8::/64"]));
    assert!(errs.is_empty(), "{:?}", errs);
}

#[test]
fn empty_cidrs_rejected() {
    let errs = validate_service_cidr(&sc(vec![]));
    assert!(errs
        .iter()
        .any(|e| e.field == "spec.cidrs" && e.error_type == ErrorType::Required));
}

#[test]
fn missing_spec_rejected() {
    let mut x = sc(vec!["10.96.0.0/12"]);
    x.spec = None;
    assert!(has(&validate_service_cidr(&x), "spec.cidrs"));
}

#[test]
fn three_cidrs_rejected() {
    let errs = validate_service_cidr(&sc(vec!["10.96.0.0/12", "2001:db8::/64", "10.0.0.0/8"]));
    assert!(errs
        .iter()
        .any(|e| e.field == "spec.cidrs" && e.error_type == ErrorType::Invalid));
}

#[test]
fn invalid_cidr_rejected() {
    assert!(has(
        &validate_service_cidr(&sc(vec!["not-a-cidr"])),
        "spec.cidrs[0]"
    ));
}

#[test]
fn out_of_range_prefix_rejected() {
    assert!(has(
        &validate_service_cidr(&sc(vec!["10.0.0.0/33"])),
        "spec.cidrs[0]"
    ));
}

#[test]
fn same_family_pair_rejected() {
    let errs = validate_service_cidr(&sc(vec!["10.96.0.0/12", "10.0.0.0/8"]));
    assert!(errs
        .iter()
        .any(|e| e.field == "spec.cidrs" && e.detail.contains("one IP for each IP family")));
}

/// ValidateServiceCIDR runs ValidateObjectMeta with NameIsDNSSubdomain
/// (validation.go:821-823).
#[test]
fn name_must_be_dns_subdomain() {
    let mut x = sc(vec!["10.96.0.0/12"]);
    x.metadata.name = "Bad_Name".to_string();
    assert!(has(&validate_service_cidr(&x), "metadata.name"));
}

/// ValidateServiceCIDRStatusUpdate (validation.go:883-886) checks only the
/// metadata update rules.
#[test]
fn status_update_checks_only_metadata() {
    use kubernetes_rs_common::validation::servicecidr::validate_service_cidr_status_update;
    let mut old = sc(vec!["10.96.0.0/12"]);
    old.metadata.resource_version = Some("1".to_string());
    let mut new = old.clone();
    new.spec = None;
    assert!(validate_service_cidr_status_update(&new, &old).is_empty());
    new.metadata.name = "renamed".to_string();
    assert!(has(
        &validate_service_cidr_status_update(&new, &old),
        "metadata.name"
    ));
}

// `field.Invalid` takes the typed value (networking validation.go:835, :847, :877);
// `field.Error` marshals a non-scalar to JSON.

#[test]
fn too_many_cidrs_reports_the_whole_spec() {
    // `ServiceCIDRSpec` has no JSON tags, so Go marshals the field name `CIDRs`.
    let errs = validate_service_cidr(&sc(vec!["10.96.0.0/12", "2001:db8::/64", "10.0.0.0/8"]));
    assert_eq!(
        errs[0].to_string(),
        r#"spec.cidrs: Invalid value: {"CIDRs":["10.96.0.0/12","2001:db8::/64","10.0.0.0/8"]}: may only hold up to 2 values"#
    );
}

#[test]
fn same_family_pair_reports_the_cidr_list() {
    let errs = validate_service_cidr(&sc(vec!["10.96.0.0/12", "10.0.0.0/8"]));
    assert_eq!(
        errs[0].to_string(),
        r#"spec.cidrs: Invalid value: ["10.96.0.0/12","10.0.0.0/8"]: may specify no more than one IP for each IP family, i.e 192.168.0.0/24 and 2001:db8::/64"#
    );
}

#[test]
fn immutable_update_reports_the_cidr_list() {
    let errs = validate_service_cidr_update(
        &sc(vec!["10.96.0.0/12", "2001:db8::/64", "10.0.0.0/8"]),
        &sc(vec!["10.96.0.0/12"]),
    );
    assert!(
        errs.iter().any(|e| e.to_string()
            == r#"spec.cidrs: Invalid value: ["10.96.0.0/12","2001:db8::/64","10.0.0.0/8"]: field is immutable"#),
        "{errs:?}"
    );
}

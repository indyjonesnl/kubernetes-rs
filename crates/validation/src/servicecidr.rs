//! ServiceCIDR validation — port of upstream Kubernetes
//! `pkg/apis/networking/validation/validation.go::ValidateServiceCIDR`
//! (release-1.35).
//!
//! Covers `spec.cidrs`: at least one, at most two, each a valid CIDR, and a
//! dual-stack pair must be one CIDR per IP family. ObjectMeta is validated
//! separately (#1087 / #1277). Networking/CNI compatibility is a non-negotiable
//! project contract.

use crate::field::{BadValue, Error, ErrorList, Path};
use crate::objectmeta::{name_is_dns_subdomain, validate_object_meta, validate_object_meta_update};
use crate::service::{is_valid_cidr, parse_cidr_sloppy};
use kubernetes_rs_resources::servicecidr::ServiceCIDR;
use std::net::IpAddr;

#[derive(PartialEq, Eq, Clone, Copy)]
enum IpFamily {
    V4,
    V6,
}

/// `IPFamilyOfCIDRString` (k8s.io/utils/net/ipfamily.go): the sloppy parse, an
/// IPv4-mapped address counting as IPv4. `None` when it does not parse.
fn parse_cidr_family(cidr: &str) -> Option<IpFamily> {
    Some(match parse_cidr_sloppy(cidr)?.0 {
        IpAddr::V4(_) => IpFamily::V4,
        IpAddr::V6(v6) if v6.to_ipv4_mapped().is_some() => IpFamily::V4,
        IpAddr::V6(_) => IpFamily::V6,
    })
}

/// Upstream `ValidateServiceCIDR` (validation.go:821-825): `ValidateObjectMeta`
/// with `ValidateServiceCIDRName` (`NameIsDNSSubdomain`), then the spec.
pub fn validate_service_cidr(sc: &ServiceCIDR) -> ErrorList {
    let mut errs = validate_object_meta(
        &sc.metadata,
        false,
        name_is_dns_subdomain,
        &Path::new("metadata"),
    );
    errs.extend(validate_service_cidr_spec(sc));
    errs
}

/// Upstream `validateServiceCIDRSpec` (validation.go:827-852).
fn validate_service_cidr_spec(sc: &ServiceCIDR) -> ErrorList {
    let cidrs_path = Path::new("spec").child("cidrs");
    let mut errs: ErrorList = Vec::new();

    let cidrs: &[String] = match &sc.spec {
        Some(spec) => spec.cidrs(),
        None => &[],
    };

    if cidrs.is_empty() {
        errs.push(Error::required(&cidrs_path, "at least one CIDR required"));
        return errs;
    }
    if cidrs.len() > 2 {
        // `field.Invalid(fieldPath, cidrConfigSpec, ...)` (networking validation.go:835):
        // the whole `ServiceCIDRSpec`, which has no JSON tags, so Go's field name.
        #[derive(serde::Serialize)]
        struct GoServiceCidrSpec<'a> {
            #[serde(rename = "CIDRs")]
            cidrs: &'a [String],
        }
        errs.push(Error::invalid(
            &cidrs_path,
            BadValue::marshal(&GoServiceCidrSpec { cidrs }),
            "may only hold up to 2 values",
        ));
        return errs;
    }

    for (i, cidr) in cidrs.iter().enumerate() {
        errs.extend(is_valid_cidr(&cidrs_path.index(i), cidr));
    }

    // A dual-stack pair must be one CIDR per IP family.
    if cidrs.len() == 2 {
        if let (Some(a), Some(b)) = (parse_cidr_family(&cidrs[0]), parse_cidr_family(&cidrs[1])) {
            if a == b {
                // `cidrConfigSpec.CIDRs`, a `[]string` (validation.go:847).
                errs.push(Error::invalid(
                    &cidrs_path,
                    BadValue::from(cidrs.to_vec()),
                    "may specify no more than one IP for each IP family, i.e 192.168.0.0/24 and 2001:db8::/64",
                ));
            }
        }
    }

    errs
}

/// Validate a ServiceCIDR update — upstream `ValidateServiceCIDRUpdate`
/// (pkg/apis/networking/validation): `spec.cidrs` is immutable, except a
/// single-stack CIDR may be expanded to dual-stack by appending one CIDR (the
/// existing entry must not change; the new entry is fully validated).
pub fn validate_service_cidr_update(new_sc: &ServiceCIDR, old_sc: &ServiceCIDR) -> ErrorList {
    let mut errs =
        validate_object_meta_update(&new_sc.metadata, &old_sc.metadata, &Path::new("metadata"));
    let p = Path::new("spec").child("cidrs");
    let old = old_sc.spec.as_ref().map_or(&[][..], |s| s.cidrs());
    let new = new_sc.spec.as_ref().map_or(&[][..], |s| s.cidrs());
    if old.len() == new.len() {
        for (i, ip) in old.iter().enumerate() {
            if *ip != new[i] {
                errs.push(Error::invalid(
                    &p.index(i),
                    new[i].clone(),
                    "field is immutable",
                ));
            }
        }
    } else if old.len() == 1 && new.len() == 2 {
        if new[0] != old[0] {
            errs.push(Error::invalid(
                &p.index(0),
                new[0].clone(),
                "field is immutable",
            ));
        }
        // Validate the (now dual-stack) cidrs set.
        errs.extend(validate_service_cidr_spec(new_sc));
    } else {
        // `update.Spec.CIDRs`, a `[]string` (validation.go:877).
        errs.push(Error::invalid(
            &p,
            // nil without a spec, which marshals as `null`.
            BadValue::marshal(&new_sc.spec.as_ref().and_then(|s| s.cidrs.as_ref())),
            "field is immutable",
        ));
    }
    errs
}

/// Upstream `ValidateServiceCIDRStatusUpdate` (validation.go:883-886): only
/// `ValidateObjectMetaUpdate`.
pub fn validate_service_cidr_status_update(update: &ServiceCIDR, old: &ServiceCIDR) -> ErrorList {
    validate_object_meta_update(&update.metadata, &old.metadata, &Path::new("metadata"))
}

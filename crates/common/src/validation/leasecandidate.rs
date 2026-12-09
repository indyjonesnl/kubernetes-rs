//! LeaseCandidate validation, a port of
//! `pkg/apis/coordination/validation/validation.go` (release-1.35):
//! `ValidateLeaseCandidate`, `ValidLeaseCandidateName`,
//! `ValidateLeaseCandidateUpdate`, `ValidateLeaseCandidateSpec`,
//! `ValidateLeaseCandidateSpecUpdate` and `ValidateCoordinatedLeaseStrategy`.

use crate::resources::coordination::{
    LeaseCandidate, LeaseCandidateSpec, OLDEST_EMULATION_VERSION,
};
use crate::validation::field::{Error, ErrorList, Path};
use crate::validation::metav1::is_qualified_name;
use crate::validation::objectmeta::{
    validate_immutable_field, validate_object_meta, validate_object_meta_update,
};
use crate::validation::pod::is_config_map_key;

/// `validLeaseStrategies`.
const VALID_LEASE_STRATEGIES: [&str; 1] = [OLDEST_EMULATION_VERSION];

/// `ValidLeaseCandidateName`: the prefix case is handled by `IsConfigMapKey`
/// (a trailing `-` is permitted).
pub fn valid_lease_candidate_name(name: &str, _prefix: bool) -> Vec<String> {
    is_config_map_key(name)
}

/// `ValidateLeaseCandidate`.
pub fn validate_lease_candidate(lc: &LeaseCandidate) -> ErrorList {
    let mut errs = validate_object_meta(
        &lc.metadata,
        true,
        valid_lease_candidate_name,
        &Path::new("metadata"),
    );
    errs.extend(validate_lease_candidate_spec(&lc.spec, &Path::new("spec")));
    errs
}

/// `ValidateLeaseCandidateUpdate`.
pub fn validate_lease_candidate_update(lc: &LeaseCandidate, old: &LeaseCandidate) -> ErrorList {
    let mut errs = validate_object_meta_update(&lc.metadata, &old.metadata, &Path::new("metadata"));
    errs.extend(validate_lease_candidate_spec(&lc.spec, &Path::new("spec")));
    errs.extend(validate_immutable_field(
        &lc.spec.lease_name,
        &old.spec.lease_name,
        &Path::new("spec").child("leaseName"),
    ));
    errs
}

/// `ValidateLeaseCandidateSpec`. Versions are parsed with the `semver` crate,
/// which like `blang/semver.Parse` is strict (no leading `v`, three numeric
/// components without leading zeros).
pub fn validate_lease_candidate_spec(spec: &LeaseCandidateSpec, fld_path: &Path) -> ErrorList {
    let mut errs: ErrorList = Vec::new();

    if spec.lease_name.is_empty() {
        errs.push(Error::required(&fld_path.child("leaseName"), ""));
    }

    let mut ev = semver::Version::new(0, 0, 0);
    if !spec.emulation_version.is_empty() {
        match semver::Version::parse(&spec.emulation_version) {
            Ok(v) => ev = v,
            Err(_) => errs.push(Error::invalid(
                &fld_path.child("emulationVersion"),
                spec.emulation_version.clone(),
                "must be a valid semantic version",
            )),
        }
    }
    let mut bv = semver::Version::new(0, 0, 0);
    if spec.binary_version.is_empty() {
        errs.push(Error::required(&fld_path.child("binaryVersion"), ""));
    } else {
        match semver::Version::parse(&spec.binary_version) {
            Ok(v) => bv = v,
            Err(_) => errs.push(Error::invalid(
                &fld_path.child("binaryVersion"),
                spec.binary_version.clone(),
                "must be a valid semantic version",
            )),
        }
    }
    if !spec.binary_version.is_empty() && !spec.emulation_version.is_empty() && bv < ev {
        errs.push(Error::invalid(
            &fld_path.child("binaryVersion"),
            spec.binary_version.clone(),
            "must be greater than or equal to `emulationVersion`",
        ));
    }

    if spec.strategy.is_empty() {
        errs.push(Error::required(&fld_path.child("strategy"), ""));
    } else {
        if spec.strategy == OLDEST_EMULATION_VERSION && ev == semver::Version::new(0, 0, 0) {
            errs.push(Error::required(
                &fld_path.child("emulationVersion"),
                "must be specified when `strategy` is 'OldestEmulationVersion'",
            ));
        }
        errs.extend(validate_coordinated_lease_strategy(
            &spec.strategy,
            &fld_path.child("strategy"),
        ));
    }
    errs
}

/// `ValidateCoordinatedLeaseStrategy`: shared by Lease and LeaseCandidate.
/// Upstream reports on `fldPath.Child("strategy")` of the path it is given, so
/// the emitted path ends in `strategy.strategy`.
pub fn validate_coordinated_lease_strategy(strategy: &str, fld_path: &Path) -> ErrorList {
    let mut errs: ErrorList = Vec::new();
    let p = fld_path.child("strategy");
    if strategy.split('/').count() == 1 {
        // Must be a Kubernetes-defined name.
        if !VALID_LEASE_STRATEGIES.contains(&strategy) {
            errs.push(Error::not_supported(
                &p,
                strategy.to_string(),
                &VALID_LEASE_STRATEGIES,
            ));
        }
    } else {
        for msg in is_qualified_name(strategy) {
            errs.push(Error::invalid(&p, strategy.to_string(), msg));
        }
    }
    errs
}

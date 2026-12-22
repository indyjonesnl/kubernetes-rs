//! ReplicationController (core/v1) validation — port of upstream Kubernetes
//! `pkg/apis/core/validation/validation.go::ValidateReplicationControllerSpec`
//! (release-1.35).
//!
//! Intended to run *after* defaulting (the api-server defaults an absent
//! `selector` from the template labels), matching upstream where validation
//! sees the defaulted object.

use crate::field::{BadValue, Error, ErrorList, Path};
use crate::objectmeta::{
    validate_long_name, validate_nonnegative_field, validate_object_meta_update,
    validate_object_meta_with_opts,
};
use crate::podtemplate::validate_pod_template_spec_with_old;
use kubernetes_rs_resources::workloads::{
    ReplicationController, ReplicationControllerSpec, ReplicationControllerStatus,
};

/// Validate a `ReplicationControllerSpec`. Mirrors upstream
/// `ValidateReplicationControllerSpec`: non-negative `replicas` /
/// `minReadySeconds`, a non-empty `selector`, and template labels that satisfy
/// it.
pub fn validate_replication_controller_spec(
    spec: &ReplicationControllerSpec,
    fld_path: &Path,
) -> ErrorList {
    validate_replication_controller_spec_with_old(spec, None, fld_path)
}

/// [`validate_replication_controller_spec`] with the pod validation options
/// derived from the old RC's template
/// (`GetValidationOptionsFromPodTemplate(newRc.Spec.Template,
/// oldRc.Spec.Template)`, pkg/registry/core/replicationcontroller/strategy.go:160).
pub fn validate_replication_controller_spec_with_old(
    spec: &ReplicationControllerSpec,
    old: Option<&ReplicationControllerSpec>,
    fld_path: &Path,
) -> ErrorList {
    let mut errs: ErrorList = Vec::new();

    // Upstream `ValidateReplicationControllerSpec` (validation.go:7054-7065)
    // runs minReadySeconds, the selector, replicas and then the template.
    if let Some(mrs) = spec.min_ready_seconds {
        if mrs < 0 {
            errs.push(Error::invalid(
                &fld_path.child("minReadySeconds"),
                mrs,
                "must be greater than or equal to 0",
            ));
        }
    }

    // `ValidateNonEmptySelector` (validation.go:7057).
    let selector_empty = spec.selector.as_ref().is_none_or(|s| s.is_empty());
    if selector_empty {
        errs.push(Error::required(&fld_path.child("selector"), ""));
    }

    // `replicas` is required, then must be non-negative (:7058-7062).
    match spec.replicas {
        None => {
            errs.push(Error::required(&fld_path.child("replicas"), ""));
        }
        Some(r) if r < 0 => {
            errs.push(Error::invalid(
                &fld_path.child("replicas"),
                r,
                "must be greater than or equal to 0",
            ));
        }
        Some(_) => {}
    }

    // `ValidatePodTemplateSpecForRC` (validation.go:7028-7051). `Template` is a
    // pointer upstream (`core/types.go:4729`): a missing template is
    // `Required value` and nothing else about it is checked.
    let template_path = fld_path.child("template");
    let Some(template) = spec.template.as_ref() else {
        errs.push(Error::required(&template_path, ""));
        return errs;
    };
    // The selector is matched against the template labels only when it is not
    // empty (:7033-7040).
    if let Some(selector) = spec.selector.as_ref().filter(|s| !s.is_empty()) {
        let template_labels = template.metadata.as_ref().and_then(|m| m.labels.as_ref());
        let empty = std::collections::HashMap::new();
        let matches = selector
            .iter()
            .all(|(k, v)| template_labels.unwrap_or(&empty).get(k) == Some(v));
        if !matches {
            errs.push(Error::invalid(
                &template_path.child("metadata").child("labels"),
                // `field.Invalid(..., template.Labels, ...)` (core validation.go:7038).
                // A nil Go map marshals as `null`, an empty one as `{}`.
                match template_labels {
                    Some(labels) => BadValue::string_map(labels),
                    None => BadValue::Json(serde_json::Value::Null),
                },
                "`selector` does not match template `labels`",
            ));
        }
    }

    // `ValidatePodTemplateSpec` (:7041).
    errs.extend(validate_pod_template_spec_with_old(
        template,
        old.and_then(|o| o.template.as_ref()),
        &template_path,
        false,
    ));

    // The RC pod template must use `restartPolicy: Always`, and
    // `activeDeadlineSeconds` is forbidden (:7043-7048).
    let template_spec_path = template_path.child("spec");
    // An absent restartPolicy defaults to Always upstream; only a present,
    // non-Always value is rejected here (defaulting runs before validation).
    if let Some(rp) = template.spec.restart_policy.as_deref() {
        if rp != "Always" {
            errs.push(Error::not_supported(
                &template_spec_path.child("restartPolicy"),
                rp.to_string(),
                &["Always"],
            ));
        }
    }
    if template.spec.active_deadline_seconds.is_some() {
        errs.push(Error::forbidden(
            &template_spec_path.child("activeDeadlineSeconds"),
            "activeDeadlineSeconds in ReplicationController is not Supported",
        ));
    }

    errs
}

/// Upstream `ValidateReplicationController` (validation.go:6969-6977). The
/// name rule is `LongName`, a DNS subdomain. Run after defaulting.
pub fn validate_replication_controller(rc: &ReplicationController) -> ErrorList {
    // `ValidateObjectMetaWithOpts` with `validate.LongName`
    // (validation.go:6972-6975): `generateName` itself is not validated.
    let mut errs = validate_object_meta_with_opts(
        &rc.metadata,
        true,
        validate_long_name,
        &Path::new("metadata"),
    );
    errs.extend(validate_replication_controller_spec(
        &rc.spec,
        &Path::new("spec"),
    ));
    errs
}

/// Upstream `ValidateReplicationControllerUpdate` (validation.go:6979-6984).
pub fn validate_replication_controller_update(
    rc: &ReplicationController,
    old: &ReplicationController,
) -> ErrorList {
    let mut errs = validate_object_meta_update(&rc.metadata, &old.metadata, &Path::new("metadata"));
    errs.extend(validate_replication_controller_spec_with_old(
        &rc.spec,
        Some(&old.spec),
        &Path::new("spec"),
    ));
    errs
}

/// Upstream `ValidateReplicationControllerStatusUpdate` (validation.go:6986-6990).
pub fn validate_replication_controller_status_update(
    rc: &ReplicationController,
    old: &ReplicationController,
) -> ErrorList {
    let mut errs = validate_object_meta_update(&rc.metadata, &old.metadata, &Path::new("metadata"));
    let default = ReplicationControllerStatus::default();
    errs.extend(validate_replication_controller_status(
        rc.status.as_ref().unwrap_or(&default),
        &Path::new("status"),
    ));
    errs
}

/// Upstream `ValidateReplicationControllerStatus` (validation.go:6992-7014).
fn validate_replication_controller_status(
    status: &ReplicationControllerStatus,
    path: &Path,
) -> ErrorList {
    let replicas = status.replicas;
    let fully_labeled = status.fully_labeled_replicas.unwrap_or(0);
    let ready = status.ready_replicas.unwrap_or(0);
    let available = status.available_replicas.unwrap_or(0);
    let mut errs = validate_nonnegative_field(replicas as i64, &path.child("replicas"));
    errs.extend(validate_nonnegative_field(
        fully_labeled as i64,
        &path.child("fullyLabeledReplicas"),
    ));
    errs.extend(validate_nonnegative_field(
        ready as i64,
        &path.child("readyReplicas"),
    ));
    errs.extend(validate_nonnegative_field(
        available as i64,
        &path.child("availableReplicas"),
    ));
    errs.extend(validate_nonnegative_field(
        status.observed_generation.unwrap_or(0),
        &path.child("observedGeneration"),
    ));
    let msg = "cannot be greater than status.replicas";
    if fully_labeled > replicas {
        errs.push(Error::invalid(
            &path.child("fullyLabeledReplicas"),
            fully_labeled,
            msg,
        ));
    }
    if ready > replicas {
        errs.push(Error::invalid(&path.child("readyReplicas"), ready, msg));
    }
    if available > replicas {
        errs.push(Error::invalid(
            &path.child("availableReplicas"),
            available,
            msg,
        ));
    }
    if available > ready {
        errs.push(Error::invalid(
            &path.child("availableReplicas"),
            available,
            "cannot be greater than readyReplicas",
        ));
    }
    errs
}

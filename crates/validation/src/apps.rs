//! Deployment field validation — port of upstream Kubernetes
//! `pkg/apis/apps/validation/validation.go` (release-1.35).
//!
//! Deployment entry points, as the strategies in
//! `pkg/registry/apps/deployment/strategy.go` call them:
//! * [`validate_deployment`] — `ValidateDeployment`, on create.
//! * [`validate_deployment_update`] — `ValidateDeploymentUpdate`.
//! * [`validate_deployment_status_update`] — `ValidateDeploymentStatusUpdate`,
//!   on `/status`.
//!
//! Mirrors upstream structure: validators return [`ErrorList`] and *accumulate*
//! every problem rather than short-circuiting on the first failure. Field paths
//! and error wording match upstream byte-for-byte so conformance log greps
//! stay valid.
//!
//! Upstream:
//! <https://github.com/kubernetes/kubernetes/blob/release-1.35/pkg/apis/apps/validation/validation.go>

use crate::field::{BadValue, Error, ErrorList, Path};
use crate::gojson::{go_json, go_struct};
use crate::metav1::{
    is_dns1123_label, validate_label_selector, validate_labels, LabelSelectorValidationOptions,
};
use crate::objectmeta::{
    name_is_dns_label, name_is_dns_subdomain, validate_annotations, validate_immutable_field,
    validate_nonnegative_field, validate_object_meta, validate_object_meta_update,
};
use crate::podtemplate::validate_pod_template_spec_with_old;
use crate::pvc::validate_persistent_volume_claim_spec;
use kubernetes_rs_resources::deployment::DEPRECATED_ROLLBACK_TO;
use kubernetes_rs_resources::deployment::{
    Deployment, DeploymentStatus, DeploymentStrategy, RollingUpdateDeployment,
};
use kubernetes_rs_resources::policy::IntOrString;
use kubernetes_rs_resources::workloads::{
    DaemonSet, DaemonSetSpec, DaemonSetStatus, ReplicaSet, ReplicaSetSpec, ReplicaSetStatus,
    RollingUpdateStatefulSetStrategy, StatefulSet, StatefulSetPersistentVolumeClaimRetentionPolicy,
    StatefulSetSpec, StatefulSetStatus,
};
use kubernetes_rs_resources::PodTemplateSpec;
use kubernetes_rs_types::types::{LabelSelector, ObjectMeta};

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Returns `true` if the selector selects nothing (both fields absent or
/// empty). An empty selector is forbidden by upstream.
fn selector_is_empty(sel: &LabelSelector) -> bool {
    sel.match_labels.as_ref().is_none_or(|m| m.is_empty())
        && sel.match_expressions.as_ref().is_none_or(|m| m.is_empty())
}

use crate::metav1::label_selector_matches_labels as selector_matches_labels;

/// Check that the template labels satisfy the selector — the full selector
/// (`matchLabels` + `matchExpressions`), mirroring upstream's
/// `LabelSelectorAsSelector(selector).Matches(template.Labels)` check in
/// `ValidateDeploymentSpec` / `ValidatePodTemplateSpecForRC` / the StatefulSet
/// and DaemonSet equivalents.
pub fn template_labels_match_selector(
    selector: &LabelSelector,
    template_labels: &std::collections::HashMap<String, String>,
    fld_path: &Path,
) -> ErrorList {
    let mut errs: ErrorList = Vec::new();
    if !selector_matches_labels(selector, template_labels) {
        errs.push(Error::invalid(
            fld_path,
            // `field.Invalid(..., template.Labels, ...)`: the map, not a joined string.
            BadValue::string_map(template_labels),
            "`selector` does not match template `labels`",
        ));
    }
    errs
}

/// `selector.Matches(labels.Set(template.Labels))` for what
/// `metav1.LabelSelectorAsSelector` returns. A nil selector is
/// `labels.Nothing()` (apimachinery meta/v1 helpers.go:36-39), which matches
/// nothing, so a missing selector is a mismatch; an empty one is
/// `labels.Everything()`, which matches everything.
fn selector_matches_template(
    selector: Option<&LabelSelector>,
    template_labels: Option<&std::collections::HashMap<String, String>>,
) -> bool {
    match selector {
        None => false,
        Some(sel) => {
            let empty = std::collections::HashMap::new();
            selector_matches_labels(sel, template_labels.unwrap_or(&empty))
        }
    }
}

/// The ```selector` does not match template `labels``` error, or nothing when
/// the selector matches. The bad value is `template.Labels` itself: a nil Go
/// map marshals as `null`, an empty one as `{}`.
fn template_labels_mismatch(
    selector: Option<&LabelSelector>,
    template_labels: Option<&std::collections::HashMap<String, String>>,
    labels_path: &Path,
) -> ErrorList {
    if selector_matches_template(selector, template_labels) {
        return Vec::new();
    }
    vec![Error::invalid(
        labels_path,
        match template_labels {
            Some(labels) => BadValue::string_map(labels),
            None => BadValue::Json(serde_json::Value::Null),
        },
        "`selector` does not match template `labels`",
    )]
}

/// The selector block Deployment, ReplicaSet and StatefulSet share
/// (apps validation.go:642-650, :813-821, :179-187): a nil selector is
/// `Required`; otherwise it is validated, and an empty one is `Invalid`.
fn validate_required_selector(
    selector: Option<&LabelSelector>,
    fld_path: &Path,
    empty_detail: &str,
) -> ErrorList {
    let mut errs: ErrorList = Vec::new();
    match selector {
        None => errs.push(Error::required(fld_path, "")),
        Some(sel) => {
            errs.extend(validate_label_selector(
                sel,
                LabelSelectorValidationOptions::default(),
                fld_path,
            ));
            if selector_is_empty(sel) {
                errs.push(Error::invalid(
                    fld_path,
                    BadValue::marshal(sel),
                    empty_detail,
                ));
            }
        }
    }
    errs
}

/// The labels of a pod template, kept as `None` when the template has none (a
/// nil Go map), so a mismatch can render it as `null`.
fn template_labels_of(
    template: &PodTemplateSpec,
) -> Option<&std::collections::HashMap<String, String>> {
    template.metadata.as_ref().and_then(|m| m.labels.as_ref())
}

/// The `LabelSelectorAsSelector(spec.Selector)` failure each workload spec
/// turns into `field.Invalid(fldPath.Child("selector"), spec.Selector, detail)`
/// (validation.go:189-192 with `""`, :652-657 and :823-828 with
/// `"invalid label selector"`). Upstream only validates the template in the
/// `else` arm of that `if err != nil`, so a selector that does not parse
/// suppresses every template error.
fn selector_parse_error(
    selector: Option<&LabelSelector>,
    fld_path: &Path,
    invalid_detail: &str,
) -> Option<Error> {
    let selector = selector?;
    kubernetes_rs_types::types::label_selector_as_selector(Some(selector))
        .is_err()
        .then(|| {
            Error::invalid(
                &fld_path.child("selector"),
                BadValue::marshal(selector),
                invalid_detail,
            )
        })
}

/// An `intstr.IntOrString` field of an internal struct; an absent one is the
/// Go zero value (`Type: Int`, `IntVal: 0`).
fn go_int_or_string(v: Option<&IntOrString>) -> String {
    go_json(&v.map_or(serde_json::json!(0), IntOrString::to_json))
}

/// `apps.DeploymentStrategy` (`pkg/apis/apps/types.go`): `{Type, RollingUpdate}`.
fn deployment_strategy_bad_value(s: &DeploymentStrategy) -> BadValue {
    let ru = s.rolling_update.as_ref().map_or("null".to_string(), |r| {
        go_struct(&[
            (
                "MaxUnavailable",
                go_int_or_string(r.max_unavailable.as_ref()),
            ),
            ("MaxSurge", go_int_or_string(r.max_surge.as_ref())),
        ])
    });
    BadValue::Marshaled(go_struct(&[
        ("Type", go_json(&serde_json::json!(s.strategy_type))),
        ("RollingUpdate", ru),
    ]))
}

/// `apps.RollingUpdateStatefulSetStrategy`: `{Partition, MaxUnavailable}`
/// (`MaxUnavailable` is a pointer, so `null` when unset).
fn statefulset_rolling_update_json(r: &RollingUpdateStatefulSetStrategy) -> String {
    go_struct(&[
        ("Partition", r.partition.unwrap_or(0).to_string()),
        (
            "MaxUnavailable",
            r.max_unavailable
                .as_ref()
                .map_or("null".to_string(), |v| go_int_or_string(Some(v))),
        ),
    ])
}

/// `apps.StatefulSetUpdateStrategy`: `{Type, RollingUpdate}`.
fn statefulset_update_strategy_bad_value(
    s: &kubernetes_rs_resources::workloads::StatefulSetUpdateStrategy,
) -> BadValue {
    let ru = s
        .rolling_update
        .as_ref()
        .map_or("null".to_string(), statefulset_rolling_update_json);
    BadValue::Marshaled(go_struct(&[
        (
            "Type",
            go_json(&serde_json::json!(s.strategy_type.as_deref().unwrap_or(""))),
        ),
        ("RollingUpdate", ru),
    ]))
}

/// `apps.DaemonSetUpdateStrategy`: `{Type, RollingUpdate}`.
fn daemonset_update_strategy_bad_value(
    s: &kubernetes_rs_resources::workloads::DaemonSetUpdateStrategy,
) -> BadValue {
    let ru = s.rolling_update.as_ref().map_or("null".to_string(), |r| {
        go_struct(&[
            (
                "MaxUnavailable",
                go_int_or_string(r.max_unavailable.as_ref()),
            ),
            ("MaxSurge", go_int_or_string(r.max_surge.as_ref())),
        ])
    });
    BadValue::Marshaled(go_struct(&[
        (
            "Type",
            go_json(&serde_json::json!(s.strategy_type.as_deref().unwrap_or(""))),
        ),
        ("RollingUpdate", ru),
    ]))
}

/// Validate a workload pod template's `restartPolicy` / `activeDeadlineSeconds`
/// constraints shared by StatefulSet, DaemonSet and ReplicaSet. Mirrors upstream
/// (e.g. `ValidatePodTemplateSpecForReplicaSet` lines 847-852,
/// `ValidateStatefulSetSpec` lines 217-222, `ValidateDaemonSetSpec` 456-461):
///
/// * `restartPolicy` must be `Always` → otherwise `NotSupported` on
///   `<path>/restartPolicy`. `None`/empty is treated as `Always` because the
///   api-server defaults it before validation runs (these workloads default to
///   `Always`).
/// * `activeDeadlineSeconds` set → `Forbidden` "activeDeadlineSeconds in <Kind>
///   is not Supported".
///
/// `fld_path` is the `template/spec` path; `kind` is the workload kind used in
/// the Forbidden message (`StatefulSet` / `DaemonSet` / `ReplicaSet`).
fn validate_workload_pod_template_restart_policy(
    pod_spec: &kubernetes_rs_resources::pod::PodSpec,
    fld_path: &Path,
    kind: &str,
) -> ErrorList {
    let mut errs: ErrorList = Vec::new();

    // restartPolicy must be Always (treat unset/empty as the defaulted Always).
    match pod_spec.restart_policy.as_deref() {
        None | Some("") | Some("Always") => {}
        Some(other) => errs.push(Error::not_supported(
            &fld_path.child("restartPolicy"),
            other.to_string(),
            &["Always"],
        )),
    }

    // activeDeadlineSeconds is not supported for these workloads.
    if pod_spec.active_deadline_seconds.is_some() {
        errs.push(Error::forbidden(
            &fld_path.child("activeDeadlineSeconds"),
            format!("activeDeadlineSeconds in {kind} is not Supported"),
        ));
    }

    errs
}

/// Upstream `validation.IsValidPercent`
/// (`apimachinery/pkg/util/validation/validation.go:341-352`): the value must
/// match the anchored regex `^[0-9]+%$`. Note this rejects a bare `"1"` — a
/// String IntOrString is *only* ever a percentage upstream.
fn is_valid_percent(s: &str) -> bool {
    match s.strip_suffix('%') {
        Some(digits) => !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()),
        None => false,
    }
}

/// The message upstream emits for a malformed percentage, via
/// `RegexError(percentErrMsg, percentFmt, "1%", "93%")`.
fn percent_format_error() -> String {
    crate::metav1::regex_error(
        "a valid percent string must be a numeric string followed by an ending '%'",
        "[0-9]+%",
        &["1%", "93%"],
    )
}

/// Upstream `getPercentValue` (`pkg/apis/apps/validation/validation.go:562-571`):
/// only a String that passes `IsValidPercent` yields a percentage.
fn percent_value(v: &IntOrString) -> Option<i64> {
    let IntOrString::String(s) = v else {
        return None;
    };
    if !is_valid_percent(s) {
        return None;
    }
    s[..s.len() - 1].parse::<i64>().ok()
}

/// Upstream `getIntOrPercentValue` (lines 573-579): the percentage if there is
/// one, otherwise `IntValue()`.
///
/// `IntValue()` on a String does `strconv.Atoi(StrVal)` and swallows the error,
/// so a malformed `"2"` still reports 2 here even though
/// `ValidatePositiveIntOrPercent` rejects its format. Both behaviours are
/// upstream's, and the zero/non-zero switch depends on this leniency.
fn int_or_percent_value(v: &IntOrString) -> i64 {
    if let Some(pct) = percent_value(v) {
        return pct;
    }
    match v {
        IntOrString::Int(i) => *i as i64,
        IntOrString::String(s) => s.parse::<i64>().unwrap_or(0),
    }
}

/// Render an int-or-string as the `bad_value` of an error, the way upstream's
/// `field.Error.ErrorBody()` does.
///
/// `ErrorBody`'s `default:` arm marshals the value to JSON **first**
/// (`staging/src/k8s.io/apimachinery/pkg/util/validation/field/errors.go:92-97`)
/// and only reaches `fmt.Stringer` if that marshalling *errors*:
///
/// ```go
/// valstr := ""
/// jb, err := json.Marshal(e.BadValue)
/// if err == nil {
///     valstr = string(jb)
/// } else if stringer, ok := e.BadValue.(fmt.Stringer); ok {
///     valstr = stringer.String()
/// }
/// ```
///
/// `intstr.IntOrString` has a `MarshalJSON`, so it never takes the Stringer
/// path: a `Type: String` value renders **quoted** and a `Type: Int` value as a
/// bare number. Verified against the pinned checkout:
///
/// ```text
/// intstr.FromString("abc") => Invalid value: "abc"
/// intstr.FromInt32(5)      => Invalid value: 5
/// ```
///
/// So this is `BadValue::Json`, not `BadValue::Stringer`. The `fmt.Stringer`
/// switch that #1903 ported — with a `case fmt.Stringer:` sitting right after
/// the simple types, which *would* have made this unquoted — is the **kustomize
/// fork** of `field.Error`
/// (`vendor/sigs.k8s.io/kustomize/kyaml/yaml/internal/k8sgen/pkg/util/validation/field/errors.go:49-73`),
/// not apimachinery's. Same file path, different package, opposite behaviour.
fn int_or_percent_display(v: &IntOrString) -> BadValue {
    BadValue::Json(v.to_json())
}

/// Mirrors upstream `ValidatePositiveIntOrPercent`
/// (`pkg/apis/apps/validation/validation.go:547-560`), which dispatches on the
/// IntOrString **`Type`**, not on the text of a stringified value:
///
/// - `String` → must satisfy `IsValidPercent`;
/// - `Int` → must satisfy `ValidateNonnegativeField`;
/// - anything else → "must be an integer or percentage".
///
/// Percent magnitude is deliberately not bounded here; upstream applies
/// `IsNotMoreThan100Percent` separately, and only to the fields it bounds.
///
/// Returns `(is_zero, errors)`, where `is_zero` comes from
/// `int_or_percent_value` so it matches upstream's `getIntOrPercentValue` even
/// for a value whose format was just rejected.
pub fn validate_positive_int_or_percent(v: &IntOrString, fld_path: &Path) -> (bool, ErrorList) {
    let mut errs: ErrorList = Vec::new();
    match v {
        IntOrString::String(s) => {
            if !is_valid_percent(s) {
                errs.push(Error::invalid(
                    fld_path,
                    int_or_percent_display(v),
                    percent_format_error(),
                ));
            }
        }
        IntOrString::Int(i) => {
            if *i < 0 {
                errs.push(Error::invalid(
                    fld_path,
                    *i,
                    "must be greater than or equal to 0",
                ));
            }
        }
    }
    (int_or_percent_value(v) == 0, errs)
}

/// Mirrors upstream `IsNotMoreThan100Percent`
/// (`pkg/apis/apps/validation/validation.go:583-591`): only a *valid* percent
/// string is bounded, and only above 100. Integers and malformed strings are
/// left to `ValidatePositiveIntOrPercent`.
pub fn is_not_more_than_100_percent(v: &IntOrString, fld_path: &Path) -> ErrorList {
    let mut errs: ErrorList = Vec::new();
    if let Some(val) = percent_value(v) {
        if val > 100 {
            errs.push(Error::invalid(
                fld_path,
                int_or_percent_display(v),
                "must not be greater than 100%",
            ));
        }
    }
    errs
}

// ---------------------------------------------------------------------------
// Strategy validation
// ---------------------------------------------------------------------------

/// Validate `spec.strategy`. Mirrors upstream `ValidateDeploymentStrategy`.
fn validate_deployment_strategy(strategy: &DeploymentStrategy, fld_path: &Path) -> ErrorList {
    let mut errs: ErrorList = Vec::new();

    match strategy.strategy_type.as_str() {
        "Recreate" => {
            // rollingUpdate is forbidden when strategy == Recreate
            if strategy.rolling_update.is_some() {
                // validation.go:612-614: the quotes around Recreate are
                // straight single quotes, not backticks.
                errs.push(Error::forbidden(
                    &fld_path.child("rollingUpdate"),
                    "may not be specified when strategy `type` is 'Recreate'",
                ));
            }
        }
        "RollingUpdate" => match strategy.rolling_update.as_ref() {
            // validation.go:616-619: defaulting sets it, so this never fires.
            None => errs.push(Error::required(
                &fld_path.child("rollingUpdate"),
                "this should be defaulted and never be nil",
            )),
            Some(ru) => errs.extend(validate_rolling_update_deployment(
                ru,
                &fld_path.child("rollingUpdate"),
            )),
        },
        _ => {
            // validation.go:621-623: NotSupported on the strategy itself, with
            // the whole struct as the bad value.
            errs.push(Error::not_supported(
                fld_path,
                deployment_strategy_bad_value(strategy),
                &["Recreate", "RollingUpdate"],
            ));
        }
    }

    errs
}

/// `ValidateRollingUpdateDeployment` (validation.go:594-606). Defaulting fills
/// both fields, so an absent one is the Go zero value (`0`).
fn validate_rolling_update_deployment(ru: &RollingUpdateDeployment, fld_path: &Path) -> ErrorList {
    let mut errs: ErrorList = Vec::new();
    let zero = IntOrString::Int(0);
    let max_unavailable = ru.max_unavailable.as_ref().unwrap_or(&zero);
    let max_surge = ru.max_surge.as_ref().unwrap_or(&zero);

    let (_, sub) =
        validate_positive_int_or_percent(max_unavailable, &fld_path.child("maxUnavailable"));
    errs.extend(sub);
    // `ValidatePositiveIntOrPercent` only; NO 100% bound on maxSurge for a
    // Deployment.
    let (_, sub) = validate_positive_int_or_percent(max_surge, &fld_path.child("maxSurge"));
    errs.extend(sub);

    // Both cannot be zero simultaneously (reported on maxUnavailable, with the
    // maxUnavailable value).
    if int_or_percent_value(max_unavailable) == 0 && int_or_percent_value(max_surge) == 0 {
        errs.push(Error::invalid(
            &fld_path.child("maxUnavailable"),
            int_or_percent_display(max_unavailable),
            "may not be 0 when `maxSurge` is 0",
        ));
    }

    // maxUnavailable is bounded to 100%.
    errs.extend(is_not_more_than_100_percent(
        max_unavailable,
        &fld_path.child("maxUnavailable"),
    ));
    errs
}

// ---------------------------------------------------------------------------
// Spec validation
// ---------------------------------------------------------------------------

/// Validate `spec`. Mirrors upstream `ValidateDeploymentSpec`.
// `old_template`: pod options come from the stored template on update
// (`GetValidationOptionsFromPodTemplate(new, old)`, pkg/registry/apps/
// {deployment,replicaset,daemonset,statefulset}/strategy.go), `None` on create.
fn validate_deployment_spec(
    spec: &kubernetes_rs_resources::deployment::DeploymentSpec,
    old_template: Option<&PodTemplateSpec>,
    rollback_to: Option<i64>,
    fld_path: &Path,
) -> ErrorList {
    let mut errs: ErrorList = Vec::new();

    // replicas must be non-negative
    if let Some(r) = spec.replicas {
        if r < 0 {
            errs.push(Error::invalid(
                &fld_path.child("replicas"),
                r,
                "must be greater than or equal to 0",
            ));
        }
    }

    // `ValidateDeploymentSpec` (validation.go:638-686), in upstream's order: a nil
    // selector is `Required`, an empty one `Invalid`; then the template is
    // validated only if the selector parses (`LabelSelectorAsSelector`, which
    // for nil matches nothing); then strategy, minReadySeconds,
    // revisionHistoryLimit and progressDeadlineSeconds.
    errs.extend(validate_required_selector(
        spec.selector.as_ref(),
        &fld_path.child("selector"),
        "empty selector is invalid for deployment",
    ));
    match selector_parse_error(spec.selector.as_ref(), fld_path, "invalid label selector") {
        Some(e) => errs.push(e),
        None => {
            // `ValidatePodTemplateSpecForReplicaSet` (validation.go:833-855):
            // selector match, the pod template, then the restartPolicy and
            // activeDeadlineSeconds checks.
            errs.extend(template_labels_mismatch(
                spec.selector.as_ref(),
                template_labels_of(&spec.template),
                &fld_path.child("template").child("metadata").child("labels"),
            ));
            // The template is held to the same rules as a standalone pod
            // (#1939): `spec.template.spec.containers: Required value`, not a
            // decoder error, answers a workload with no containers.
            errs.extend(validate_pod_template_spec_with_old(
                &spec.template,
                old_template,
                &fld_path.child("template"),
                false,
            ));
            errs.extend(validate_workload_pod_template_restart_policy(
                &spec.template.spec,
                &fld_path.child("template").child("spec"),
                "ReplicaSet",
            ));
        }
    }

    if let Some(ref strategy) = spec.strategy {
        errs.extend(validate_deployment_strategy(
            strategy,
            &fld_path.child("strategy"),
        ));
    }

    // minReadySeconds must be non-negative
    if let Some(mrs) = spec.min_ready_seconds {
        if mrs < 0 {
            errs.push(Error::invalid(
                &fld_path.child("minReadySeconds"),
                mrs,
                "must be greater than or equal to 0",
            ));
        }
    }

    // zero is a valid revisionHistoryLimit
    if let Some(rhl) = spec.revision_history_limit {
        if rhl < 0 {
            errs.push(Error::invalid(
                &fld_path.child("revisionHistoryLimit"),
                rhl,
                "must be greater than or equal to 0",
            ));
        }
    }

    // `ValidateRollback` (validation.go:629-635, :665-667).
    if let Some(revision) = rollback_to {
        if revision < 0 {
            errs.push(Error::invalid(
                &fld_path.child("rollback").child("version"),
                revision,
                "must be greater than or equal to 0",
            ));
        }
    }

    // validation.go:675-681: ValidateNonnegativeField, then "<= minReadySeconds".
    if let Some(pds) = spec.progress_deadline_seconds {
        if pds < 0 {
            errs.push(Error::invalid(
                &fld_path.child("progressDeadlineSeconds"),
                pds,
                "must be greater than or equal to 0",
            ));
        }
        if pds <= spec.min_ready_seconds.unwrap_or(0) {
            errs.push(Error::invalid(
                &fld_path.child("progressDeadlineSeconds"),
                pds,
                "must be greater than minReadySeconds",
            ));
        }
    }
    errs
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/// The internal `spec.rollbackTo.revision`, which the served version carries
/// as an annotation (pkg/apis/apps/v1/conversion.go:46-53).
fn rollback_to(metadata: &ObjectMeta) -> Option<i64> {
    let annotations = metadata.annotations.as_ref()?;
    annotations.get(DEPRECATED_ROLLBACK_TO)?.parse().ok()
}

/// Validate a new `Deployment`: upstream `ValidateDeployment`
/// (validation.go:733-737), with `ValidateDeploymentName =
/// NameIsDNSSubdomain`.
///
/// Returns an empty `ErrorList` if the object is valid. Each entry in a
/// non-empty list corresponds to one invalid field.
pub fn validate_deployment(d: &Deployment) -> ErrorList {
    let mut errs = validate_object_meta(
        &d.metadata,
        true,
        name_is_dns_subdomain,
        &Path::new("metadata"),
    );
    errs.extend(validate_deployment_spec(
        &d.spec,
        None,
        rollback_to(&d.metadata),
        &Path::new("spec"),
    ));
    errs
}

/// Upstream `ValidateDeploymentStatus` (validation.go:678-706).
pub fn validate_deployment_status(status: &DeploymentStatus, fld_path: &Path) -> ErrorList {
    let replicas = status.replicas.unwrap_or(0);
    let updated = status.updated_replicas.unwrap_or(0);
    let ready = status.ready_replicas.unwrap_or(0);
    let available = status.available_replicas.unwrap_or(0);
    let unavailable = status.unavailable_replicas.unwrap_or(0);

    let mut errs = validate_nonnegative_field(
        status.observed_generation.unwrap_or(0),
        &fld_path.child("observedGeneration"),
    );
    errs.extend(validate_nonnegative_field(
        i64::from(replicas),
        &fld_path.child("replicas"),
    ));
    errs.extend(validate_nonnegative_field(
        i64::from(updated),
        &fld_path.child("updatedReplicas"),
    ));
    errs.extend(validate_nonnegative_field(
        i64::from(ready),
        &fld_path.child("readyReplicas"),
    ));
    errs.extend(validate_nonnegative_field(
        i64::from(available),
        &fld_path.child("availableReplicas"),
    ));
    errs.extend(validate_nonnegative_field(
        i64::from(unavailable),
        &fld_path.child("unavailableReplicas"),
    ));
    if let Some(terminating) = status.terminating_replicas {
        errs.extend(validate_nonnegative_field(
            i64::from(terminating),
            &fld_path.child("terminatingReplicas"),
        ));
    }
    if let Some(collisions) = status.collision_count {
        errs.extend(validate_nonnegative_field(
            i64::from(collisions),
            &fld_path.child("collisionCount"),
        ));
    }
    let msg = "cannot be greater than status.replicas";
    if updated > replicas {
        errs.push(Error::invalid(
            &fld_path.child("updatedReplicas"),
            updated,
            msg,
        ));
    }
    if ready > replicas {
        errs.push(Error::invalid(&fld_path.child("readyReplicas"), ready, msg));
    }
    if available > replicas {
        errs.push(Error::invalid(
            &fld_path.child("availableReplicas"),
            available,
            msg,
        ));
    }
    if available > ready {
        errs.push(Error::invalid(
            &fld_path.child("availableReplicas"),
            available,
            "cannot be greater than readyReplicas",
        ));
    }
    errs
}

/// Upstream `IsDecremented` (core/validation/validation.go:8717-8725).
fn is_decremented(update: Option<i32>, old: Option<i32>) -> bool {
    match (update, old) {
        (None, Some(_)) => true,
        (Some(u), Some(o)) => u < o,
        _ => false,
    }
}

/// Upstream `ValidateDeploymentStatusUpdate` (validation.go:718-730).
pub fn validate_deployment_status_update(new: &Deployment, old: &Deployment) -> ErrorList {
    let mut errs =
        validate_object_meta_update(&new.metadata, &old.metadata, &Path::new("metadata"));
    let fld_path = Path::new("status");
    let empty = DeploymentStatus::default();
    let new_status = new.status.as_ref().unwrap_or(&empty);
    let old_status = old.status.as_ref().unwrap_or(&empty);
    errs.extend(validate_deployment_status(new_status, &fld_path));
    if is_decremented(new_status.collision_count, old_status.collision_count) {
        errs.push(Error::invalid(
            &fld_path.child("collisionCount"),
            new_status.collision_count.unwrap_or(0),
            "cannot be decremented",
        ));
    }
    errs
}

/// Validate a `ReplicaSetSpec`. Mirrors upstream `ValidateReplicaSetSpec`
/// (`pkg/apis/apps/validation/validation.go`): non-negative `replicas` and
/// `minReadySeconds`, a required + structurally-valid `selector`, and template
/// labels that satisfy the selector.
fn validate_replicaset_spec(
    spec: &ReplicaSetSpec,
    old_template: Option<&PodTemplateSpec>,
    fld_path: &Path,
) -> ErrorList {
    let mut errs: ErrorList = Vec::new();

    // replicas must be non-negative
    if spec.replicas < 0 {
        errs.push(Error::invalid(
            &fld_path.child("replicas"),
            spec.replicas,
            "must be greater than or equal to 0",
        ));
    }

    // minReadySeconds must be non-negative
    if let Some(mrs) = spec.min_ready_seconds {
        if mrs < 0 {
            errs.push(Error::invalid(
                &fld_path.child("minReadySeconds"),
                mrs,
                "must be greater than or equal to 0",
            ));
        }
    }

    // `ValidateReplicaSetSpec` (validation.go:813-830): the same selector block
    // as Deployment (ReplicaSet reuses the "deployment" string verbatim), and
    // the template only when the selector parses.
    errs.extend(validate_required_selector(
        spec.selector.as_ref(),
        &fld_path.child("selector"),
        "empty selector is invalid for deployment",
    ));
    match selector_parse_error(spec.selector.as_ref(), fld_path, "invalid label selector") {
        Some(e) => errs.push(e),
        None => {
            // `ValidatePodTemplateSpecForReplicaSet` (:833-855): selector
            // match, then the pod template, then restartPolicy and
            // activeDeadlineSeconds (#1939 for the no-containers case).
            errs.extend(template_labels_mismatch(
                spec.selector.as_ref(),
                template_labels_of(&spec.template),
                &fld_path.child("template").child("metadata").child("labels"),
            ));
            errs.extend(validate_pod_template_spec_with_old(
                &spec.template,
                old_template,
                &fld_path.child("template"),
                false,
            ));
            errs.extend(validate_workload_pod_template_restart_policy(
                &spec.template.spec,
                &fld_path.child("template").child("spec"),
                "ReplicaSet",
            ));
        }
    }
    errs
}

/// Validate a new `ReplicaSet`: upstream `ValidateReplicaSet`
/// (validation.go:756-760), with `ValidateReplicaSetName =
/// NameIsDNSSubdomain`.
pub fn validate_replicaset(rs: &ReplicaSet) -> ErrorList {
    let mut errs = validate_object_meta(
        &rs.metadata,
        true,
        name_is_dns_subdomain,
        &Path::new("metadata"),
    );
    errs.extend(validate_replicaset_spec(&rs.spec, None, &Path::new("spec")));
    errs
}

/// Upstream `ValidateReplicaSetUpdate` (validation.go:763-769): the metadata
/// update, the new spec, and the immutable selector.
pub fn validate_replicaset_update(new: &ReplicaSet, old: &ReplicaSet) -> ErrorList {
    let mut errs =
        validate_object_meta_update(&new.metadata, &old.metadata, &Path::new("metadata"));
    errs.extend(validate_replicaset_spec(
        &new.spec,
        Some(&old.spec.template),
        &Path::new("spec"),
    ));
    errs.extend(validate_immutable_field(
        &new.spec.selector,
        &old.spec.selector,
        &Path::new("spec").child("selector"),
    ));
    errs
}

/// Upstream `ValidateReplicaSetStatusUpdate` (validation.go:772-777).
pub fn validate_replicaset_status_update(new: &ReplicaSet, old: &ReplicaSet) -> ErrorList {
    let mut errs =
        validate_object_meta_update(&new.metadata, &old.metadata, &Path::new("metadata"));
    let empty = ReplicaSetStatus::default();
    errs.extend(validate_replicaset_status(
        new.status.as_ref().unwrap_or(&empty),
        &Path::new("status"),
    ));
    errs
}

/// Upstream `ValidateReplicaSetStatus` (validation.go:780-804).
pub fn validate_replicaset_status(status: &ReplicaSetStatus, fld_path: &Path) -> ErrorList {
    let replicas = status.replicas;
    let fully_labeled = status.fully_labeled_replicas.unwrap_or(0);
    let ready = status.ready_replicas;
    let available = status.available_replicas;

    let mut errs = validate_nonnegative_field(i64::from(replicas), &fld_path.child("replicas"));
    errs.extend(validate_nonnegative_field(
        i64::from(fully_labeled),
        &fld_path.child("fullyLabeledReplicas"),
    ));
    errs.extend(validate_nonnegative_field(
        i64::from(ready),
        &fld_path.child("readyReplicas"),
    ));
    errs.extend(validate_nonnegative_field(
        i64::from(available),
        &fld_path.child("availableReplicas"),
    ));
    errs.extend(validate_nonnegative_field(
        status.observed_generation.unwrap_or(0),
        &fld_path.child("observedGeneration"),
    ));
    if let Some(terminating) = status.terminating_replicas {
        errs.extend(validate_nonnegative_field(
            i64::from(terminating),
            &fld_path.child("terminatingReplicas"),
        ));
    }
    let msg = "cannot be greater than status.replicas";
    if fully_labeled > replicas {
        errs.push(Error::invalid(
            &fld_path.child("fullyLabeledReplicas"),
            fully_labeled,
            msg,
        ));
    }
    if ready > replicas {
        errs.push(Error::invalid(&fld_path.child("readyReplicas"), ready, msg));
    }
    if available > replicas {
        errs.push(Error::invalid(
            &fld_path.child("availableReplicas"),
            available,
            msg,
        ));
    }
    if available > ready {
        errs.push(Error::invalid(
            &fld_path.child("availableReplicas"),
            available,
            "cannot be greater than readyReplicas",
        ));
    }
    errs
}

/// Validate a `StatefulSetSpec`. Mirrors upstream `ValidateStatefulSetSpec`
/// (`pkg/apis/apps/validation/validation.go`). Intended to run *after*
/// defaulting (the api-server defaults `podManagementPolicy` and
/// `updateStrategy`), so the "required when empty" arms match upstream without
/// rejecting objects that merely relied on defaulting.
/// Upstream `StatefulSetValidationOptions` (validation.go:38-45).
#[derive(Debug, Clone, Copy, Default)]
pub struct StatefulSetValidationOptions {
    /// Allow an invalid DNS-1123 `serviceName`.
    pub allow_invalid_service_name: bool,
    /// Skip validating the pod template spec (StatefulSet update).
    pub skip_validate_pod_template_spec: bool,
    /// Skip validating the volume claim templates (StatefulSet update).
    pub skip_validate_volume_claim_templates: bool,
}

fn validate_statefulset_spec(
    spec: &StatefulSetSpec,
    old_template: Option<&PodTemplateSpec>,
    fld_path: &Path,
    set_opts: StatefulSetValidationOptions,
) -> ErrorList {
    let mut errs: ErrorList = Vec::new();

    // podManagementPolicy: OrderedReady | Parallel.
    match spec.pod_management_policy.as_deref() {
        None | Some("") => errs.push(Error::required(&fld_path.child("podManagementPolicy"), "")),
        Some("OrderedReady") | Some("Parallel") => {}
        Some(other) => errs.push(Error::invalid(
            &fld_path.child("podManagementPolicy"),
            other.to_string(),
            "must be 'OrderedReady' or 'Parallel'",
        )),
    }

    // updateStrategy: RollingUpdate | OnDelete.
    let us_path = fld_path.child("updateStrategy");
    match &spec.update_strategy {
        None => errs.push(Error::required(&us_path, "")),
        Some(us) => match us.strategy_type.as_deref() {
            None | Some("") => errs.push(Error::required(&us_path, "")),
            Some("OnDelete") => {
                if let Some(ru) = &us.rolling_update {
                    errs.push(Error::invalid(
                        &us_path.child("rollingUpdate"),
                        BadValue::Marshaled(statefulset_rolling_update_json(ru)),
                        "only allowed for updateStrategy 'RollingUpdate'",
                    ));
                }
            }
            Some("RollingUpdate") => {
                if let Some(ru) = &us.rolling_update {
                    errs.extend(validate_rolling_update_statefulset(
                        ru,
                        &us_path.child("rollingUpdate"),
                    ));
                }
            }
            Some(_) => errs.push(Error::invalid(
                &us_path,
                statefulset_update_strategy_bad_value(us),
                "must be 'RollingUpdate' or 'OnDelete'",
            )),
        },
    }

    // ValidatePersistentVolumeClaimRetentionPolicy (validation.go:93-100,
    // called at :154) and validateVolumeClaimTemplates (:118-125, :155-157).
    errs.extend(validate_pvc_retention_policy(
        spec.persistent_volume_claim_retention_policy.as_ref(),
        &fld_path.child("persistentVolumeClaimRetentionPolicy"),
    ));
    if !set_opts.skip_validate_volume_claim_templates {
        for (i, pvc) in spec.volume_claim_templates.iter().flatten().enumerate() {
            errs.extend(validate_persistent_volume_claim_spec(
                &pvc.spec,
                &fld_path
                    .child("volumeClaimTemplates")
                    .index(i)
                    .child("spec"),
            ));
        }
    }

    // replicas >= 0
    if let Some(r) = spec.replicas {
        if r < 0 {
            errs.push(Error::invalid(
                &fld_path.child("replicas"),
                r,
                "must be greater than or equal to 0",
            ));
        }
    }

    // minReadySeconds >= 0
    if let Some(mrs) = spec.min_ready_seconds {
        if mrs < 0 {
            errs.push(Error::invalid(
                &fld_path.child("minReadySeconds"),
                mrs,
                "must be greater than or equal to 0",
            ));
        }
    }

    // ordinals.start >= 0
    if let Some(ords) = &spec.ordinals {
        if let Some(start) = ords.start {
            if start < 0 {
                errs.push(Error::invalid(
                    &fld_path.child("ordinals.start"),
                    start,
                    "must be greater than or equal to 0",
                ));
            }
        }
    }

    // serviceName, when set, must be a DNS-1123 label (validation.go:175-177).
    if !set_opts.allow_invalid_service_name && !spec.service_name.is_empty() {
        for msg in is_dns1123_label(&spec.service_name) {
            errs.push(Error::invalid(
                &fld_path.child("serviceName"),
                spec.service_name.clone(),
                msg,
            ));
        }
    }

    // `ValidateStatefulSetSpec` (validation.go:179-190): a nil selector is
    // `Required`, an empty one `Invalid`, then the template is matched.
    errs.extend(validate_required_selector(
        spec.selector.as_ref(),
        &fld_path.child("selector"),
        "empty selector is invalid for statefulset",
    ));
    let template_path = fld_path.child("template");
    match selector_parse_error(spec.selector.as_ref(), fld_path, "") {
        Some(e) => errs.push(e),
        None => {
            // `ValidatePodTemplateSpecForStatefulSet` (:58-82): selector match,
            // the pod template (skipped on an update whose stored spec is
            // already invalid, :71-73), then the template's labels and
            // annotations.
            errs.extend(template_labels_mismatch(
                spec.selector.as_ref(),
                template_labels_of(&spec.template),
                &template_path.child("metadata").child("labels"),
            ));
            // Before that, `subdomain` and `hostname` are cleared (the controller
            // overwrites them in initIdentity) and the volumeClaimTemplates'
            // volumes are merged in so a mount of a claim-template volume
            // resolves (validation.go:193-213).
            let template_to_validate = template_for_validation(spec);
            if !set_opts.skip_validate_pod_template_spec {
                // The template is held to the same rules as a standalone pod
                // (#1939).
                errs.extend(validate_pod_template_spec_with_old(
                    &template_to_validate,
                    old_template,
                    &template_path,
                    false,
                ));
            } else if let Some(meta) = &template_to_validate.metadata {
                // :75-76 still run when the template spec itself is skipped.
                if let Some(labels) = &meta.labels {
                    errs.extend(validate_labels(labels, &template_path.child("labels")));
                }
                if let Some(annotations) = &meta.annotations {
                    errs.extend(validate_annotations(
                        annotations,
                        &template_path.child("annotations"),
                    ));
                }
            }
        }
    }

    // template.spec.restartPolicy must be Always; activeDeadlineSeconds
    // forbidden (validation.go:217-222) -- after, and outside, the template
    // validation.
    errs.extend(validate_workload_pod_template_restart_policy(
        &spec.template.spec,
        &fld_path.child("template").child("spec"),
        "StatefulSet",
    ));
    errs
}

/// Upstream `ValidatePersistentVolumeClaimRetentionPolicy`
/// (validation.go:83-100): each policy must be `Retain` or `Delete`. An absent
/// field is not checked (upstream defaulting turns it into `Retain`).
fn validate_pvc_retention_policy(
    policy: Option<&StatefulSetPersistentVolumeClaimRetentionPolicy>,
    fld_path: &Path,
) -> ErrorList {
    let mut errs: ErrorList = Vec::new();
    let Some(policy) = policy else { return errs };
    for (name, value) in [
        ("whenDeleted", &policy.when_deleted),
        ("whenScaled", &policy.when_scaled),
    ] {
        if let Some(v) = value {
            if !matches!(v.as_str(), "Retain" | "Delete") {
                errs.push(Error::not_supported(
                    &fld_path.child(name),
                    v.clone(),
                    &["Retain", "Delete"],
                ));
            }
        }
    }
    errs
}

/// Upstream `validateRollingUpdateStatefulSet` (validation.go:499-516).
fn validate_rolling_update_statefulset(
    ru: &RollingUpdateStatefulSetStrategy,
    fld_path: &Path,
) -> ErrorList {
    let mut errs: ErrorList = Vec::new();
    if let Some(p) = ru.partition {
        if p < 0 {
            errs.push(Error::invalid(
                &fld_path.child("partition"),
                p,
                "must be greater than or equal to 0",
            ));
        }
    }
    if let Some(mu) = &ru.max_unavailable {
        let mu_path = fld_path.child("maxUnavailable");
        let (is_zero, sub) = validate_positive_int_or_percent(mu, &mu_path);
        errs.extend(sub);
        if is_zero {
            errs.push(Error::invalid(
                &mu_path,
                int_or_percent_display(mu),
                "cannot be 0",
            ));
        }
        errs.extend(is_not_more_than_100_percent(mu, &mu_path));
    }
    errs
}

/// The template upstream validates (validation.go:193-213): `subdomain` and
/// `hostname` cleared, and one `persistentVolumeClaim` volume per
/// volumeClaimTemplate (`volumesToAddForTemplates`, :102-116) merged in ahead
/// of the template's own volumes of a different name.
fn template_for_validation(spec: &StatefulSetSpec) -> kubernetes_rs_resources::PodTemplateSpec {
    let mut t = spec.template.clone();
    let vcts = spec.volume_claim_templates.as_deref().unwrap_or(&[]);
    if t.spec.subdomain.as_deref().is_none_or(str::is_empty)
        && t.spec.hostname.as_deref().is_none_or(str::is_empty)
        && vcts.is_empty()
    {
        return t;
    }
    t.spec.subdomain = None;
    t.spec.hostname = None;
    if !vcts.is_empty() {
        let mut volumes: Vec<kubernetes_rs_resources::pod::Volume> = Vec::new();
        for v in vcts {
            let name = v.metadata.name.clone();
            if volumes.iter().any(|x| x.name == name) {
                continue; // upstream keys a map by name
            }
            volumes.push(
                serde_json::from_value(serde_json::json!({
                    "name": name,
                    "persistentVolumeClaim": {"claimName": name},
                }))
                .expect("static volume shape"),
            );
        }
        for v in t.spec.volumes.take().unwrap_or_default() {
            if !vcts.iter().any(|c| c.metadata.name == v.name) {
                volumes.push(v);
            }
        }
        t.spec.volumes = Some(volumes);
    }
    t
}

/// Validate a new `StatefulSet`: upstream `ValidateStatefulSet`
/// (validation.go:228-235), whose `ValidateStatefulSetName` is
/// `NameIsDNSLabel` (:50-55). Run after defaulting (see
/// [`validate_statefulset_spec`]).
pub fn validate_statefulset(ss: &StatefulSet) -> ErrorList {
    let mut errs = validate_object_meta(
        &ss.metadata,
        true,
        name_is_dns_label,
        &Path::new("metadata"),
    );
    errs.extend(validate_statefulset_spec(
        &ss.spec,
        None,
        &Path::new("spec"),
        StatefulSetValidationOptions::default(),
    ));
    errs
}

/// Upstream `ValidateStatefulSetStatus` (validation.go:275-307).
pub fn validate_statefulset_status(status: &StatefulSetStatus, fld_path: &Path) -> ErrorList {
    let replicas = status.replicas;
    let ready = status.ready_replicas.unwrap_or(0);
    let current = status.current_replicas.unwrap_or(0);
    let updated = status.updated_replicas.unwrap_or(0);
    let available = status.available_replicas.unwrap_or(0);

    let mut errs = validate_nonnegative_field(i64::from(replicas), &fld_path.child("replicas"));
    for (value, name) in [
        (ready, "readyReplicas"),
        (current, "currentReplicas"),
        (updated, "updatedReplicas"),
        (available, "availableReplicas"),
    ] {
        errs.extend(validate_nonnegative_field(
            i64::from(value),
            &fld_path.child(name),
        ));
    }
    if let Some(generation) = status.observed_generation {
        errs.extend(validate_nonnegative_field(
            generation,
            &fld_path.child("observedGeneration"),
        ));
    }
    if let Some(collisions) = status.collision_count {
        errs.extend(validate_nonnegative_field(
            i64::from(collisions),
            &fld_path.child("collisionCount"),
        ));
    }
    let msg = "cannot be greater than status.replicas";
    for (value, name) in [
        (ready, "readyReplicas"),
        (current, "currentReplicas"),
        (updated, "updatedReplicas"),
        (available, "availableReplicas"),
    ] {
        if value > replicas {
            errs.push(Error::invalid(&fld_path.child(name), value, msg));
        }
    }
    if available > ready {
        errs.push(Error::invalid(
            &fld_path.child("availableReplicas"),
            available,
            "cannot be greater than status.readyReplicas",
        ));
    }
    errs
}

/// Upstream `ValidateStatefulSetStatusUpdate` (validation.go:310-322).
pub fn validate_statefulset_status_update(new: &StatefulSet, old: &StatefulSet) -> ErrorList {
    let empty = StatefulSetStatus::default();
    let new_status = new.status.as_ref().unwrap_or(&empty);
    let old_status = old.status.as_ref().unwrap_or(&empty);
    let mut errs = validate_statefulset_status(new_status, &Path::new("status"));
    errs.extend(validate_object_meta_update(
        &new.metadata,
        &old.metadata,
        &Path::new("metadata"),
    ));
    if is_decremented(new_status.collision_count, old_status.collision_count) {
        errs.push(Error::invalid(
            &Path::new("status").child("collisionCount"),
            new_status.collision_count.unwrap_or(0),
            "cannot be decremented",
        ));
    }
    errs
}

/// Validate a `DaemonSetSpec`. Mirrors upstream `ValidateDaemonSetSpec`
/// (`pkg/apis/apps/validation/validation.go`): a required + valid `selector`
/// whose template labels match, non-negative `minReadySeconds` /
/// `revisionHistoryLimit`, and an `updateStrategy` of `RollingUpdate`
/// (`rollingUpdate` required, with in-range `maxUnavailable`/`maxSurge`) or
/// `OnDelete`. Run after defaulting (the api-server defaults `updateStrategy`).
fn validate_daemonset_spec(
    spec: &DaemonSetSpec,
    old_template: Option<&PodTemplateSpec>,
    fld_path: &Path,
) -> ErrorList {
    let mut errs: ErrorList = Vec::new();

    // `ValidateDaemonSetSpec` (validation.go:444-475), in upstream's order. A nil
    // selector is not `Required` here (`ValidateLabelSelector(nil)` yields
    // nothing), but it still fails the template match, since
    // `LabelSelectorAsSelector(nil)` matches nothing. The match is only
    // reported when the selector parses (`err == nil`), and "empty selector"
    // comes after it.
    if let Some(sel) = spec.selector.as_ref() {
        errs.extend(validate_label_selector(
            sel,
            LabelSelectorValidationOptions::default(),
            &fld_path.child("selector"),
        ));
    }
    let selector_parses = spec
        .selector
        .as_ref()
        .is_none_or(|s| kubernetes_rs_types::types::label_selector_as_selector(Some(s)).is_ok());
    if selector_parses {
        errs.extend(template_labels_mismatch(
            spec.selector.as_ref(),
            template_labels_of(&spec.template),
            &fld_path.child("template").child("metadata").child("labels"),
        ));
    }
    if let Some(sel) = spec.selector.as_ref().filter(|s| selector_is_empty(s)) {
        errs.push(Error::invalid(
            &fld_path.child("selector"),
            BadValue::marshal(sel),
            "empty selector is invalid for daemonset",
        ));
    }

    // The template is held to the same rules as a standalone pod: upstream's
    // `ValidateDaemonSetSpec` calls `ValidatePodTemplateSpec` on it (:454),
    // which is what makes `spec.template.spec.containers: Required value` --
    // not a decoder error -- the answer to a workload with no containers
    // (#1939). The restartPolicy / activeDeadlineSeconds checks follow it
    // (:456-461).
    errs.extend(validate_pod_template_spec_with_old(
        &spec.template,
        old_template,
        &fld_path.child("template"),
        false,
    ));
    errs.extend(validate_workload_pod_template_restart_policy(
        &spec.template.spec,
        &fld_path.child("template").child("spec"),
        "DaemonSet",
    ));

    // minReadySeconds >= 0
    if let Some(mrs) = spec.min_ready_seconds {
        if mrs < 0 {
            errs.push(Error::invalid(
                &fld_path.child("minReadySeconds"),
                mrs,
                "must be greater than or equal to 0",
            ));
        }
    }

    // `ValidateDaemonSetUpdateStrategy` (:509-526).
    let us_path = fld_path.child("updateStrategy");
    match spec
        .update_strategy
        .as_ref()
        .and_then(|u| u.strategy_type.as_deref())
    {
        Some("OnDelete") => {}
        Some("RollingUpdate") => {
            match spec
                .update_strategy
                .as_ref()
                .and_then(|u| u.rolling_update.as_ref())
            {
                None => errs.push(Error::required(&us_path.child("rollingUpdate"), "")),
                Some(ru) => {
                    errs.extend(validate_rolling_update_daemonset(
                        ru,
                        &us_path.child("rollingUpdate"),
                    ));
                }
            }
        }
        // Unset/empty/unknown: upstream's default arm is NotSupported, with the
        // whole strategy struct as the bad value.
        _ => errs.push(Error::not_supported(
            &us_path,
            spec.update_strategy
                .as_ref()
                .map(daemonset_update_strategy_bad_value)
                .unwrap_or_else(|| {
                    BadValue::Marshaled(go_struct(&[
                        ("Type", "\"\"".to_string()),
                        ("RollingUpdate", "null".to_string()),
                    ]))
                }),
            &["RollingUpdate", "OnDelete"],
        )),
    }

    // zero is a valid revisionHistoryLimit
    if let Some(rhl) = spec.revision_history_limit {
        if rhl < 0 {
            errs.push(Error::invalid(
                &fld_path.child("revisionHistoryLimit"),
                rhl,
                "must be greater than or equal to 0",
            ));
        }
    }
    errs
}

/// `ValidateRollingUpdateDaemonSet` (validation.go:474-496): both fields are
/// positive-int-or-percent, both are bounded to 100%, and exactly one of
/// maxUnavailable/maxSurge must be non-zero. Absent fields are the Go zero
/// value.
fn validate_rolling_update_daemonset(
    ru: &kubernetes_rs_resources::workloads::RollingUpdateDaemonSet,
    ru_path: &Path,
) -> ErrorList {
    let mut errs: ErrorList = Vec::new();
    let zero = IntOrString::Int(0);
    let max_unavailable = ru.max_unavailable.as_ref().unwrap_or(&zero);
    let max_surge = ru.max_surge.as_ref().unwrap_or(&zero);
    let mu_path = ru_path.child("maxUnavailable");
    let ms_path = ru_path.child("maxSurge");

    errs.extend(validate_positive_int_or_percent(max_unavailable, &mu_path).1);
    errs.extend(validate_positive_int_or_percent(max_surge, &ms_path).1);
    errs.extend(is_not_more_than_100_percent(max_unavailable, &mu_path));
    errs.extend(is_not_more_than_100_percent(max_surge, &ms_path));

    let has_unavailable = int_or_percent_value(max_unavailable) != 0;
    let has_surge = int_or_percent_value(max_surge) != 0;
    if has_unavailable && has_surge {
        errs.push(Error::invalid(
            &ms_path,
            int_or_percent_display(max_surge),
            "may not be set when maxUnavailable is non-zero",
        ));
    } else if !has_unavailable && !has_surge {
        errs.push(Error::required(&mu_path, "cannot be 0 when maxSurge is 0"));
    }
    errs
}

/// Validate a new `DaemonSet`: upstream `ValidateDaemonSet`
/// (validation.go:371-375), whose `ValidateDaemonSetName` is
/// `NameIsDNSSubdomain` (:540). Run after defaulting (see
/// [`validate_daemonset_spec`]).
pub fn validate_daemonset(ds: &DaemonSet) -> ErrorList {
    let mut errs = validate_object_meta(
        &ds.metadata,
        true,
        name_is_dns_subdomain,
        &Path::new("metadata"),
    );
    errs.extend(validate_daemonset_spec_with_generation(ds, None));
    errs
}

/// `ValidateDaemonSetSpec` including its `templateGeneration` check
/// (validation.go:463). The internal field is the v1 annotation, see
/// [`DaemonSet::template_generation`].
fn validate_daemonset_spec_with_generation(
    ds: &DaemonSet,
    old_template: Option<&PodTemplateSpec>,
) -> ErrorList {
    let spec_path = Path::new("spec");
    let mut errs = validate_daemonset_spec(&ds.spec, old_template, &spec_path);
    errs.extend(validate_nonnegative_field(
        ds.template_generation(),
        &spec_path.child("templateGeneration"),
    ));
    errs
}

/// Upstream `ValidateDaemonSetUpdate` (validation.go:378-383): the metadata
/// update, the spec update rules, and the new spec.
pub fn validate_daemonset_update(new: &DaemonSet, old: &DaemonSet) -> ErrorList {
    let mut errs =
        validate_object_meta_update(&new.metadata, &old.metadata, &Path::new("metadata"));
    errs.extend(validate_daemonset_spec_update(new, old, &Path::new("spec")));
    errs.extend(validate_daemonset_spec_with_generation(
        new,
        Some(&old.spec.template),
    ));
    errs
}

/// Upstream `ValidateDaemonSetSpecUpdate` (validation.go:386-406).
fn validate_daemonset_spec_update(new: &DaemonSet, old: &DaemonSet, fld_path: &Path) -> ErrorList {
    let mut errs = ErrorList::new();
    let (new_gen, old_gen) = (new.template_generation(), old.template_generation());
    let path = fld_path.child("templateGeneration");

    // TemplateGeneration shouldn't be decremented
    if new_gen < old_gen {
        errs.push(Error::invalid(&path, new_gen, "must not be decremented"));
    }

    // TemplateGeneration should be increased when and only when template is changed
    let template_updated =
        !kubernetes_rs_common::equality::semantic_equal(&new.spec.template, &old.spec.template);
    if new_gen == old_gen && template_updated {
        errs.push(Error::invalid(
            &path,
            new_gen,
            "must be incremented upon template update",
        ));
    } else if new_gen > old_gen && !template_updated {
        errs.push(Error::invalid(
            &path,
            new_gen,
            "must not be incremented without template update",
        ));
    }

    // Spec.Selector is immutable
    errs.extend(validate_immutable_field(
        &new.spec.selector,
        &old.spec.selector,
        &Path::new("spec").child("selector"),
    ));
    errs
}

/// Upstream `validateDaemonSetStatus` (validation.go:409-424).
fn validate_daemonset_status(status: &DaemonSetStatus, fld_path: &Path) -> ErrorList {
    let mut errs = ErrorList::new();
    for (value, name) in [
        (
            i64::from(status.current_number_scheduled),
            "currentNumberScheduled",
        ),
        (i64::from(status.number_misscheduled), "numberMisscheduled"),
        (
            i64::from(status.desired_number_scheduled),
            "desiredNumberScheduled",
        ),
        (i64::from(status.number_ready), "numberReady"),
        (
            status.observed_generation.unwrap_or(0),
            "observedGeneration",
        ),
        (
            i64::from(status.updated_number_scheduled.unwrap_or(0)),
            "updatedNumberScheduled",
        ),
        (
            i64::from(status.number_available.unwrap_or(0)),
            "numberAvailable",
        ),
        (
            i64::from(status.number_unavailable.unwrap_or(0)),
            "numberUnavailable",
        ),
    ] {
        errs.extend(validate_nonnegative_field(value, &fld_path.child(name)));
    }
    if let Some(collisions) = status.collision_count {
        errs.extend(validate_nonnegative_field(
            i64::from(collisions),
            &fld_path.child("collisionCount"),
        ));
    }
    errs
}

/// Upstream `ValidateDaemonSetStatusUpdate` (validation.go:426-438).
pub fn validate_daemonset_status_update(new: &DaemonSet, old: &DaemonSet) -> ErrorList {
    let empty = DaemonSetStatus::default();
    let new_status = new.status.as_ref().unwrap_or(&empty);
    let old_status = old.status.as_ref().unwrap_or(&empty);
    let mut errs =
        validate_object_meta_update(&new.metadata, &old.metadata, &Path::new("metadata"));
    errs.extend(validate_daemonset_status(new_status, &Path::new("status")));
    if is_decremented(new_status.collision_count, old_status.collision_count) {
        errs.push(Error::invalid(
            &Path::new("status").child("collisionCount"),
            new_status.collision_count.unwrap_or(0),
            "cannot be decremented",
        ));
    }
    errs
}

/// Validate a `Deployment` update (`new` replaces `old`): upstream
/// `ValidateDeploymentUpdate` (validation.go:709-714) — the metadata update,
/// the new spec, and the immutable selector.
pub fn validate_deployment_update(new: &Deployment, old: &Deployment) -> ErrorList {
    let mut errs =
        validate_object_meta_update(&new.metadata, &old.metadata, &Path::new("metadata"));
    errs.extend(validate_deployment_spec(
        &new.spec,
        Some(&old.spec.template),
        rollback_to(&new.metadata),
        &Path::new("spec"),
    ));
    errs.extend(validate_immutable_field(
        &new.spec.selector,
        &old.spec.selector,
        &Path::new("spec").child("selector"),
    ));
    errs
}

/// Upstream `ValidateStatefulSetUpdate` (validation.go:238-272): the
/// metadata update, the new spec (tolerating an invalid `serviceName` and, if
/// the stored spec is itself invalid, the pod template), and a `Forbidden`
/// for any change outside the mutable fields — decided by clearing those
/// fields and comparing with `Semantic.DeepEqual`.
pub fn validate_statefulset_update(new: &StatefulSet, old: &StatefulSet) -> ErrorList {
    let mut errs =
        validate_object_meta_update(&new.metadata, &old.metadata, &Path::new("metadata"));
    let mut set_opts = StatefulSetValidationOptions {
        allow_invalid_service_name: true,
        skip_validate_volume_claim_templates: true,
        ..StatefulSetValidationOptions::default()
    };
    if !validate_statefulset_spec(&old.spec, None, &Path::new("spec"), set_opts).is_empty() {
        set_opts.skip_validate_pod_template_spec = true;
    }
    errs.extend(validate_statefulset_spec(
        &new.spec,
        Some(&old.spec.template),
        &Path::new("spec"),
        set_opts,
    ));

    let mut clone = new.spec.clone();
    clone.replicas = old.spec.replicas;
    clone.template = old.spec.template.clone();
    clone.update_strategy = old.spec.update_strategy.clone();
    clone.min_ready_seconds = old.spec.min_ready_seconds;
    clone.ordinals = old.spec.ordinals.clone();
    clone.revision_history_limit = old.spec.revision_history_limit;
    clone.persistent_volume_claim_retention_policy =
        old.spec.persistent_volume_claim_retention_policy.clone();
    if !kubernetes_rs_common::equality::semantic_equal(&clone, &old.spec) {
        errs.push(Error::forbidden(
            &Path::new("spec"),
            "updates to statefulset spec for fields other than 'replicas', 'ordinals', 'template', 'updateStrategy', 'revisionHistoryLimit', 'persistentVolumeClaimRetentionPolicy' and 'minReadySeconds' are forbidden",
        ));
    }
    errs
}

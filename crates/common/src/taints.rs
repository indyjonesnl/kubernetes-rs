//! Taint and toleration matching, shared by every component as upstream
//! shares it: staging/src/k8s.io/api/core/v1/toleration.go,
//! staging/src/k8s.io/component-helpers/scheduling/corev1/helpers.go and
//! staging/src/k8s.io/dynamic-resource-allocation/resourceclaim/devicetoleration.go.

use crate::feature_gates::{self, Feature};
use crate::resources::dra::{DeviceTaint, DeviceTaintEffect, DeviceToleration, TolerationOperator};
use crate::resources::{Taint, Toleration};

/// The `enableComparisonOperators` argument upstream's callers pass: the
/// `TaintTolerationComparisonOperators` feature gate.
pub fn comparison_operators_enabled() -> bool {
    feature_gates::enabled(Feature::TaintTolerationComparisonOperators)
}

/// `Toleration.ToleratesTaint` (toleration.go): an empty effect and an empty
/// key match any, an empty operator is `Equal`, and `Lt`/`Gt` match nothing
/// unless `enable_comparison_operators`.
pub fn toleration_tolerates_taint(
    toleration: &Toleration,
    taint: &Taint,
    enable_comparison_operators: bool,
) -> bool {
    let effect = toleration.effect.as_deref().unwrap_or("");
    if !effect.is_empty() && effect != taint.effect {
        return false;
    }
    let key = toleration.key.as_deref().unwrap_or("");
    if !key.is_empty() && key != taint.key {
        return false;
    }
    let value = toleration.value.as_deref().unwrap_or("");
    let taint_value = taint.value.as_deref().unwrap_or("");
    match toleration.operator.as_deref().unwrap_or("") {
        "" | "Equal" => value == taint_value,
        "Exists" => true,
        op @ ("Lt" | "Gt") if enable_comparison_operators => {
            compare_numeric_values(value, taint_value, op)
        }
        _ => false,
    }
}

/// `compareNumericValues` (toleration.go): both sides must be decimal
/// integers in canonical form (`content.IsDecimalInteger`).
fn compare_numeric_values(toleration: &str, taint: &str, op: &str) -> bool {
    let canonical = |s: &str| s.parse::<i64>().ok().filter(|n| n.to_string() == s);
    match (canonical(toleration), canonical(taint)) {
        (Some(toleration), Some(taint)) if op == "Lt" => taint < toleration,
        (Some(toleration), Some(taint)) => taint > toleration,
        _ => false,
    }
}

/// `TolerationsTolerateTaint` (helpers.go).
pub fn tolerations_tolerate_taint(
    tolerations: &[Toleration],
    taint: &Taint,
    enable_comparison_operators: bool,
) -> bool {
    tolerations
        .iter()
        .any(|t| toleration_tolerates_taint(t, taint, enable_comparison_operators))
}

/// `FindMatchingUntoleratedTaint` (helpers.go): the first taint passing
/// `inclusion_filter` that no toleration tolerates.
pub fn find_matching_untolerated_taint<'a>(
    taints: &'a [Taint],
    tolerations: &[Toleration],
    inclusion_filter: impl Fn(&Taint) -> bool,
    enable_comparison_operators: bool,
) -> Option<&'a Taint> {
    taints
        .iter()
        .filter(|t| inclusion_filter(t))
        .find(|t| !tolerations_tolerate_taint(tolerations, t, enable_comparison_operators))
}

/// `DoNotScheduleTaintsFilterFunc`
/// (staging/src/k8s.io/component-helpers/scheduling/corev1/helpers.go and its
/// callers): only `NoSchedule` and `NoExecute` taints keep a pod off a node.
pub fn is_do_not_schedule_taint(taint: &Taint) -> bool {
    taint.effect == "NoSchedule" || taint.effect == "NoExecute"
}

/// `resourceclaim.ToleratesTaint`: empty effect matches every taint effect, an
/// empty key matches every key, `Exists` matches every value and an empty
/// operator means `Equal`.
pub fn device_toleration_tolerates_taint(
    toleration: &DeviceToleration,
    taint: &DeviceTaint,
) -> bool {
    // `toleration.Effect != "" && toleration.Effect != taint.Effect`: the Go
    // field is a plain string, so an explicit "" (decoded as `Unknown("")`)
    // is the same wildcard as an absent effect.
    let want = effect_str(&toleration.effect);
    if !want.is_empty() && want != effect_str(&taint.effect) {
        return false;
    }
    if !toleration.key.is_empty() && toleration.key != taint.key {
        return false;
    }
    match &toleration.operator {
        // `case "", DeviceTolerationOpEqual`: an explicit "" is Equal too.
        None | Some(TolerationOperator::Equal) => equal_values(toleration, taint),
        Some(TolerationOperator::Unknown(o)) if o.is_empty() => equal_values(toleration, taint),
        Some(TolerationOperator::Exists) => true,
        Some(TolerationOperator::Unknown(_)) => false,
    }
}

/// The Go effect string: "" when absent.
fn effect_str(e: &Option<DeviceTaintEffect>) -> &str {
    match e {
        None => "",
        Some(DeviceTaintEffect::None) => "None",
        Some(DeviceTaintEffect::NoSchedule) => "NoSchedule",
        Some(DeviceTaintEffect::NoExecute) => "NoExecute",
        Some(DeviceTaintEffect::Unknown(s)) => s,
    }
}

fn equal_values(toleration: &DeviceToleration, taint: &DeviceTaint) -> bool {
    toleration.value.as_deref().unwrap_or("") == taint.value.as_deref().unwrap_or("")
}

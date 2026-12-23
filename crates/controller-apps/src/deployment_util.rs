//! Deployment helpers.
//!
//! Port of `pkg/controller/deployment/util/deployment_util.go`:
//! `ResolveFenceposts` (:861-891), the condition helpers
//! `NewDeploymentCondition`/`GetDeploymentCondition`/`SetDeploymentCondition`/
//! `RemoveDeploymentCondition` (:104-146), and the proportional-scaling
//! estimators `GetReplicaSetProportion` / `getReplicaSetFraction` (:481-531),
//! with `intstr.GetScaledValueFromIntOrPercent`
//! (`apimachinery/pkg/util/intstr/intstr.go`).
//!
//! Note `DeploymentController::compute_rolling_update_counts` rounds both
//! fenceposts up; upstream rounds `maxSurge` up and `maxUnavailable` down
//! ([`resolve_fenceposts`]).

use chrono::Utc;
use kubernetes_rs_common::resources::deployment::{DeploymentCondition, DeploymentStatus};
use kubernetes_rs_common::resources::policy::IntOrString;
use kubernetes_rs_common::resources::{Deployment, ReplicaSetCondition};

/// `getIntOrPercentValueSafely` (intstr.go:239-258): a string must end in `%`
/// (else "invalid type: string is not a percentage"); exactly one trailing
/// `%` is trimmed and the rest goes through `strconv.Atoi` (optional sign,
/// decimal digits only, no whitespace, 64-bit range; `i64::from_str` has the
/// same grammar).
fn int_or_percent_value(v: &IntOrString) -> Result<(i64, bool), String> {
    match v {
        IntOrString::Int(i) => Ok((i64::from(*i), false)),
        IntOrString::String(s) => {
            let digits = s
                .strip_suffix('%')
                .ok_or_else(|| "invalid type: string is not a percentage".to_string())?;
            digits
                .parse::<i64>()
                .map(|n| (n, true))
                .map_err(|e| format!("invalid value {s:?}: {e}"))
        }
    }
}

/// Go's `int64(f)` on amd64 (`CVTTSD2SQ`): NaN and out-of-range give
/// `math.MinInt64` (the spec leaves the value implementation-defined), where
/// Rust's `as` saturates.
fn go_f64_to_i64(f: f64) -> i64 {
    if f.is_nan() || f >= 9_223_372_036_854_775_808.0 || f < -9_223_372_036_854_775_808.0 {
        i64::MIN
    } else {
        f as i64
    }
}

/// Go's `int32(f)` on amd64: the 32-bit `CVTTSD2SL` gives `math.MinInt32`
/// for NaN and out-of-range values.
fn go_f64_to_i32(f: f64) -> i32 {
    if f.is_nan() || f >= 2_147_483_648.0 || f <= -2_147_483_649.0 {
        i32::MIN
    } else {
        f as i32
    }
}

/// `GetScaledValueFromIntOrPercent`.
pub fn get_scaled_value_from_int_or_percent(
    v: Option<&IntOrString>,
    total: i32,
    round_up: bool,
) -> Result<i32, String> {
    let v = v.ok_or("nil value for IntOrString")?;
    let (value, is_percent) =
        int_or_percent_value(v).map_err(|e| format!("invalid value for IntOrString: {e}"))?;
    if is_percent {
        let scaled = value as f64 * f64::from(total) / 100.0;
        let scaled = if round_up {
            scaled.ceil()
        } else {
            scaled.floor()
        };
        // Go: `int(math.Ceil(..))` (64-bit), later `int32(..)` wraps.
        return Ok(go_f64_to_i64(scaled) as i32);
    }
    Ok(value as i32)
}

/// `ResolveFenceposts`: `(maxSurge, maxUnavailable)` for `desired` replicas.
/// `maxSurge` rounds up, `maxUnavailable` rounds down; when both resolve to
/// zero `maxUnavailable` becomes 1.
pub fn resolve_fenceposts(
    max_surge: Option<&IntOrString>,
    max_unavailable: Option<&IntOrString>,
    desired: i32,
) -> Result<(i32, i32), String> {
    let zero = IntOrString::Int(0);
    let surge =
        get_scaled_value_from_int_or_percent(Some(max_surge.unwrap_or(&zero)), desired, true)?;
    let mut unavailable = get_scaled_value_from_int_or_percent(
        Some(max_unavailable.unwrap_or(&zero)),
        desired,
        false,
    )?;
    if surge == 0 && unavailable == 0 {
        unavailable = 1;
    }
    Ok((surge, unavailable))
}

/// `NewDeploymentCondition`.
pub fn new_deployment_condition(
    cond_type: &str,
    status: &str,
    reason: &str,
    message: &str,
) -> DeploymentCondition {
    let now = Utc::now();
    DeploymentCondition {
        condition_type: cond_type.to_string(),
        status: status.to_string(),
        reason: Some(reason.to_string()),
        message: Some(message.to_string()),
        last_update_time: Some(now),
        last_transition_time: Some(now),
    }
}

/// `GetDeploymentCondition`.
pub fn get_deployment_condition<'a>(
    status: &'a DeploymentStatus,
    cond_type: &str,
) -> Option<&'a DeploymentCondition> {
    status
        .conditions
        .as_ref()?
        .iter()
        .find(|c| c.condition_type == cond_type)
}

/// `SetDeploymentCondition`: a condition with the same status and reason is
/// not replaced; `lastTransitionTime` only moves when the status changes; the
/// new condition goes last.
pub fn set_deployment_condition(status: &mut DeploymentStatus, mut condition: DeploymentCondition) {
    if let Some(cur) = get_deployment_condition(status, &condition.condition_type) {
        if cur.status == condition.status && cur.reason == condition.reason {
            return;
        }
        if cur.status == condition.status {
            condition.last_transition_time = cur.last_transition_time;
        }
    }
    let mut conditions = filter_out_condition(status.conditions.take(), &condition.condition_type);
    conditions.push(condition);
    status.conditions = Some(conditions);
}

/// `RemoveDeploymentCondition`.
pub fn remove_deployment_condition(status: &mut DeploymentStatus, cond_type: &str) {
    let rest = filter_out_condition(status.conditions.take(), cond_type);
    // Go's `var newConditions []DeploymentCondition` stays nil when empty.
    status.conditions = (!rest.is_empty()).then_some(rest);
}

fn filter_out_condition(
    conditions: Option<Vec<DeploymentCondition>>,
    cond_type: &str,
) -> Vec<DeploymentCondition> {
    conditions
        .unwrap_or_default()
        .into_iter()
        .filter(|c| c.condition_type != cond_type)
        .collect()
}

/// `getReplicaSetFraction`. `rs_max_replicas_annotation` is the parsed
/// `deployment.kubernetes.io/max-replicas` annotation (`None` when absent or
/// invalid); `d_max_surge` is `MaxSurge(d)`.
pub fn get_replica_set_fraction(
    rs_replicas: i32,
    rs_max_replicas_annotation: Option<i32>,
    d_replicas: i32,
    d_max_surge: i32,
    d_status_replicas: i32,
) -> i32 {
    // Scaling down to zero: the fraction is the whole (negative) size.
    if d_replicas == 0 {
        return rs_replicas.wrapping_neg();
    }
    // Go int32 arithmetic wraps.
    let deployment_max_replicas = d_replicas.wrapping_add(d_max_surge);
    let before_scale = match rs_max_replicas_annotation.filter(|v| *v != 0) {
        Some(v) => v,
        // Missing/zero annotation: fall back to the current deployment size.
        None => {
            if d_status_replicas == 0 {
                return 0;
            }
            d_status_replicas
        }
    };
    let new_size =
        f64::from(rs_replicas.wrapping_mul(deployment_max_replicas)) / f64::from(before_scale);
    // `integer.RoundToInt32`: `int32(math.Round(a))`.
    go_f64_to_i32(new_size.round()).wrapping_sub(rs_replicas)
}

/// `GetReplicaSetProportion`: how many of `to_add` (still `to_add - added`)
/// replicas this ReplicaSet takes. Never scales a zero-sized set.
pub fn get_replica_set_proportion(
    rs_replicas: i32,
    fraction: impl FnOnce() -> i32,
    deployment_replicas_to_add: i32,
    deployment_replicas_added: i32,
) -> i32 {
    if rs_replicas == 0
        || deployment_replicas_to_add == 0
        || deployment_replicas_to_add == deployment_replicas_added
    {
        return 0;
    }
    let rs_fraction = fraction();
    let allowed = deployment_replicas_to_add.wrapping_sub(deployment_replicas_added);
    if deployment_replicas_to_add > 0 {
        // Scaling up: never more than the allowed replicas.
        rs_fraction.min(allowed)
    } else {
        // Scaling down: never remove more than allowed.
        rs_fraction.max(allowed)
    }
}

// Reasons of the `Progressing` condition (deployment_util.go).
pub const REPLICA_SET_UPDATED_REASON: &str = "ReplicaSetUpdated";
pub const FAILED_RS_CREATE_REASON: &str = "ReplicaSetCreateError";
pub const NEW_REPLICA_SET_REASON: &str = "NewReplicaSetCreated";
pub const FOUND_NEW_RS_REASON: &str = "FoundNewReplicaSet";
pub const NEW_RS_AVAILABLE_REASON: &str = "NewReplicaSetAvailable";
pub const TIMED_OUT_REASON: &str = "ProgressDeadlineExceeded";
pub const PAUSED_DEPLOY_REASON: &str = "DeploymentPaused";
pub const RESUMED_DEPLOY_REASON: &str = "DeploymentResumed";

/// `HasProgressDeadline`.
pub fn has_progress_deadline(deployment: &Deployment) -> bool {
    deployment
        .spec
        .progress_deadline_seconds
        .is_some_and(|s| s != i32::MAX)
}

/// `DeploymentComplete`.
pub fn deployment_complete(deployment: &Deployment, new_status: &DeploymentStatus) -> bool {
    let desired = Some(deployment.spec.replicas.unwrap_or(1));
    new_status.updated_replicas == desired
        && new_status.replicas == desired
        && new_status.available_replicas == desired
        && new_status.observed_generation >= deployment.metadata.generation
}

/// `DeploymentProgressing`: new pods, more ready or available pods, or fewer
/// old ones.
pub fn deployment_progressing(old: &DeploymentStatus, new: &DeploymentStatus) -> bool {
    let old_replicas =
        |s: &DeploymentStatus| s.replicas.unwrap_or(0) - s.updated_replicas.unwrap_or(0);
    new.updated_replicas.unwrap_or(0) > old.updated_replicas.unwrap_or(0)
        || old_replicas(new) < old_replicas(old)
        || new.ready_replicas.unwrap_or(0) > old.ready_replicas.unwrap_or(0)
        || new.available_replicas.unwrap_or(0) > old.available_replicas.unwrap_or(0)
}

/// `DeploymentTimedOut`: no progress for `progressDeadlineSeconds`.
pub fn deployment_timed_out(deployment: &Deployment, new_status: &DeploymentStatus) -> bool {
    if !has_progress_deadline(deployment) {
        return false;
    }
    let Some(condition) = get_deployment_condition(new_status, "Progressing") else {
        return false;
    };
    match condition.reason.as_deref() {
        Some(NEW_RS_AVAILABLE_REASON) => false,
        Some(TIMED_OUT_REASON) => true,
        _ => {
            let deadline = deployment
                .spec
                .progress_deadline_seconds
                .unwrap_or_default();
            // A missing time is Go's zero time: long ago.
            condition
                .last_update_time
                .is_none_or(|from| from + chrono::Duration::seconds(deadline.into()) < Utc::now())
        }
    }
}

/// `ReplicaSetToDeploymentCondition`.
pub fn replica_set_condition(condition: &ReplicaSetCondition) -> DeploymentCondition {
    DeploymentCondition {
        condition_type: condition.condition_type.clone(),
        status: condition.status.clone(),
        last_transition_time: condition.last_transition_time,
        last_update_time: condition.last_transition_time,
        reason: condition.reason.clone(),
        message: condition.message.clone(),
    }
}

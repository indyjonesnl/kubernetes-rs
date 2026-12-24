//! Deployment helpers.
//!
//! Port of `pkg/controller/deployment/util/deployment_util.go`:
//! `ResolveFenceposts` (:861-891), the condition helpers
//! `NewDeploymentCondition`/`GetDeploymentCondition`/`SetDeploymentCondition`/
//! `RemoveDeploymentCondition` (:104-146), and the proportional-scaling
//! estimators `GetReplicaSetProportion` / `getReplicaSetFraction` (:481-531),
//! with `intstr.GetScaledValueFromIntOrPercent`
//! (`apimachinery/pkg/util/intstr/intstr.go`).

use chrono::Utc;
use kubernetes_rs_common::resources::deployment::{DeploymentCondition, DeploymentStatus};
use kubernetes_rs_common::resources::policy::IntOrString;
use kubernetes_rs_common::resources::{Deployment, ReplicaSet, ReplicaSetCondition};
use std::collections::HashMap;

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

pub(crate) const REVISION_ANNOTATION: &str = "deployment.kubernetes.io/revision";
const REVISION_HISTORY_ANNOTATION: &str = "deployment.kubernetes.io/revision-history";
pub(crate) const DESIRED_REPLICAS_ANNOTATION: &str = "deployment.kubernetes.io/desired-replicas";
pub(crate) const MAX_REPLICAS_ANNOTATION: &str = "deployment.kubernetes.io/max-replicas";
/// `maxRevHistoryLengthInChars` (sync.go).
const MAX_REV_HISTORY_LENGTH_IN_CHARS: usize = 2000;

/// `annotationsToSkip`: not copied from a Deployment to its ReplicaSet.
const ANNOTATIONS_TO_SKIP: [&str; 6] = [
    "kubectl.kubernetes.io/last-applied-configuration",
    REVISION_ANNOTATION,
    REVISION_HISTORY_ANNOTATION,
    DESIRED_REPLICAS_ANNOTATION,
    MAX_REPLICAS_ANNOTATION,
    "deprecated.deployment.rollback.to",
];

/// `skipCopyAnnotation`.
pub(crate) fn skipped_annotation(key: &str) -> bool {
    ANNOTATIONS_TO_SKIP.contains(&key)
}

/// `SetNewReplicaSetAnnotations`: copy the Deployment's annotations and raise
/// the revision to `new_revision`, recording the one it replaces. The replica
/// counts are set only on a ReplicaSet about to be created (`!exists`).
/// Returns whether anything changed.
pub fn set_new_replica_set_annotations(
    deployment: &Deployment,
    rs: &mut ReplicaSet,
    new_revision: i64,
    exists: bool,
) -> bool {
    let annotations = rs.metadata.annotations.get_or_insert_with(Default::default);
    let mut changed = false;
    for (key, value) in deployment.metadata.annotations.iter().flatten() {
        if !skipped_annotation(key) && annotations.get(key) != Some(value) {
            annotations.insert(key.clone(), value.clone());
            changed = true;
        }
    }

    let old = annotations.get(REVISION_ANNOTATION).cloned();
    let old_revision = match old.as_deref() {
        None | Some("") => 0,
        Some(v) => match v.parse::<i64>() {
            Ok(n) => n,
            // Upstream reports no change at all for an unreadable revision.
            Err(_) => return false,
        },
    };
    if old_revision < new_revision {
        annotations.insert(REVISION_ANNOTATION.to_string(), new_revision.to_string());
        changed = true;
        // A raised revision on a ReplicaSet that had one is a rollback to it.
        if let Some(old) = old {
            append_revision_history(annotations, old);
        }
    }

    if !exists {
        let desired = deployment.spec.replicas.unwrap_or(1);
        let max = desired.saturating_add(max_surge(deployment));
        changed |= set_replicas_annotations(rs, desired, max);
    }
    changed
}

/// `SetReplicasAnnotations`: returns whether anything changed.
pub(crate) fn set_replicas_annotations(rs: &mut ReplicaSet, desired: i32, max: i32) -> bool {
    let annotations = rs.metadata.annotations.get_or_insert_with(Default::default);
    let mut changed = false;
    for (key, value) in [
        (DESIRED_REPLICAS_ANNOTATION, desired.to_string()),
        (MAX_REPLICAS_ANNOTATION, max.to_string()),
    ] {
        if annotations.get(key) != Some(&value) {
            annotations.insert(key.to_string(), value);
            changed = true;
        }
    }
    changed
}

fn append_revision_history(annotations: &mut HashMap<String, String>, old: String) {
    let history = annotations
        .get(REVISION_HISTORY_ANNOTATION)
        .cloned()
        .unwrap_or_default();
    let mut revisions: Vec<&str> = history.split(',').collect();
    if revisions[0].is_empty() {
        annotations.insert(REVISION_HISTORY_ANNOTATION.to_string(), old);
        return;
    }
    let mut total = history.len() + old.len() + 1;
    let mut start = 0;
    while total > MAX_REV_HISTORY_LENGTH_IN_CHARS && start < revisions.len() {
        total -= revisions[start].len() + 1;
        start += 1;
    }
    if total <= MAX_REV_HISTORY_LENGTH_IN_CHARS {
        revisions.drain(..start);
        revisions.push(&old);
        annotations.insert(REVISION_HISTORY_ANNOTATION.to_string(), revisions.join(","));
    }
}

/// `MaxSurge`: zero unless rolling.
pub(crate) fn max_surge(deployment: &Deployment) -> i32 {
    rolling_fenceposts(deployment).0
}

/// `MaxUnavailable`: zero unless rolling, and never more than the replicas.
pub(crate) fn max_unavailable(deployment: &Deployment) -> i32 {
    let desired = deployment.spec.replicas.unwrap_or(1);
    if desired == 0 {
        return 0;
    }
    rolling_fenceposts(deployment).1.min(desired)
}

/// `ResolveFenceposts` of a rolling Deployment, `(0, 0)` otherwise.
fn rolling_fenceposts(deployment: &Deployment) -> (i32, i32) {
    let strategy = deployment.spec.strategy.as_ref();
    if strategy.is_some_and(|s| s.strategy_type != "RollingUpdate") {
        return (0, 0);
    }
    let rolling = strategy.and_then(|s| s.rolling_update.as_ref());
    let quarter = IntOrString::String("25%".to_string());
    resolve_fenceposts(
        Some(
            rolling
                .and_then(|r| r.max_surge.as_ref())
                .unwrap_or(&quarter),
        ),
        Some(
            rolling
                .and_then(|r| r.max_unavailable.as_ref())
                .unwrap_or(&quarter),
        ),
        deployment.spec.replicas.unwrap_or(1),
    )
    // Validation rejects what cannot be resolved.
    .unwrap_or((0, 0))
}

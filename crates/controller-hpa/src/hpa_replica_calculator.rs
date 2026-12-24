//! Pure HPA replica math, ported from k8s
//! `pkg/controller/podautoscaler/replica_calculator.go`.
//!
//! All functions are side-effect-free (but for reading the clock) and
//! unit-testable.
//! `desired = ceil(current * usageRatio)` with the k8s tolerance band: if
//! `|ratio - 1| <= TOLERANCE`, keep current replicas (avoid thrashing).

use std::collections::HashMap;

use kubernetes_rs_common::quota::{is_supported_pod_level_resource, pod_requests};
use kubernetes_rs_common::resources::pod::Pod;
use kubernetes_rs_common::types::Phase;

use crate::hpa_metrics_client::{metric_milli_value, PodMetric, PodMetricsInfo};
use crate::hpa_pod_grouping::{group_pods, PodGroups};

/// k8s default scale tolerance (10%): `--horizontal-pod-autoscaler-tolerance`
/// default (`defaultTestingTolerance` in replica_calculator.go).
pub const TOLERANCE: f64 = 0.1;

/// Metric usage ratio scale-up and scale-down tolerances. Port of
/// `Tolerances` (replica_calculator.go:46-60).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Tolerances {
    pub scale_down: f64,
    pub scale_up: f64,
}

impl Default for Tolerances {
    fn default() -> Self {
        Self {
            scale_down: TOLERANCE,
            scale_up: TOLERANCE,
        }
    }
}

impl Tolerances {
    /// `isWithin`: `(1-down) <= ratio <= (1+up)`.
    pub fn is_within(&self, usage_ratio: f64) -> bool {
        (1.0 - self.scale_down) <= usage_ratio && usage_ratio <= (1.0 + self.scale_up)
    }
}

/// Whether `spec.behavior.{scaleUp,scaleDown}.tolerance` is honoured:
/// `HPAConfigurableTolerance` is Beta, on by default in 1.35.
const HPA_CONFIGURABLE_TOLERANCE: bool = true;

/// `Quantity.AsApproximateFloat64` for the decimal forms a tolerance takes
/// (`"0.05"`, `"50m"`, `"1"`). `None` when unparseable.
fn quantity_as_f64(q: &str) -> Option<f64> {
    let q = q.trim();
    let (num, mult) = match q.chars().last()? {
        'n' => (&q[..q.len() - 1], 1e-9),
        'u' => (&q[..q.len() - 1], 1e-6),
        'm' => (&q[..q.len() - 1], 1e-3),
        _ => (q, 1.0),
    };
    num.parse::<f64>().ok().map(|v| v * mult)
}

/// Port of `tolerancesForHpa` (horizontal.go:1456-1473): the controller-wide
/// tolerance, overridden per direction by `spec.behavior`.
pub fn tolerances_for_hpa(
    behavior: Option<&kubernetes_rs_common::resources::HorizontalPodAutoscalerBehavior>,
    default_tolerance: f64,
) -> Tolerances {
    let mut t = Tolerances {
        scale_down: default_tolerance,
        scale_up: default_tolerance,
    };
    let Some(behavior) = behavior else {
        return t;
    };
    if !HPA_CONFIGURABLE_TOLERANCE {
        return t;
    }
    if let Some(v) = behavior
        .scale_down
        .as_ref()
        .and_then(|r| r.tolerance.as_deref())
        .and_then(quantity_as_f64)
    {
        t.scale_down = v;
    }
    if let Some(v) = behavior
        .scale_up
        .as_ref()
        .and_then(|r| r.tolerance.as_deref())
        .and_then(quantity_as_f64)
    {
        t.scale_up = v;
    }
    t
}

/// The pod-reading state of `ReplicaCalculator` (:66-72).
#[derive(Debug, Clone, Copy)]
pub struct ReadinessWindows {
    /// `--horizontal-pod-autoscaler-cpu-initialization-period`.
    pub cpu_initialization_period: chrono::Duration,
    /// `--horizontal-pod-autoscaler-initial-readiness-delay`.
    pub delay_of_initial_readiness_status: chrono::Duration,
}

impl Default for ReadinessWindows {
    fn default() -> Self {
        Self {
            cpu_initialization_period: crate::hpa_pod_grouping::cpu_initialization_period(),
            delay_of_initial_readiness_status: crate::hpa_pod_grouping::initial_readiness_delay(),
        }
    }
}

const NO_PODS: &str = "no pods returned by selector while calculating replica count";
const NO_METRICS: &str = "did not receive metrics for targeted pods (pods might be unready)";

/// `groupPods` plus the two `removeMetricsForPods` calls every caller makes.
fn group_and_prune(
    metrics: &mut PodMetricsInfo,
    pods: &[Pod],
    resource: &str,
    windows: ReadinessWindows,
) -> PodGroups {
    let groups = group_pods(
        pods,
        metrics,
        resource,
        chrono::Utc::now(),
        windows.cpu_initialization_period,
        windows.delay_of_initial_readiness_status,
    );
    metrics.retain(|name, _| !groups.ignored.contains(name) && !groups.unready.contains(name));
    groups
}

/// A stand-in sample for a missing or unready pod.
fn assumed(value: i64) -> PodMetric {
    PodMetric {
        value,
        timestamp: chrono::DateTime::<chrono::Utc>::default(),
        window: std::time::Duration::ZERO,
    }
}

/// The tail shared by `GetResourceReplicas` and `calcPlainMetricReplicas`
/// (:145-163, :245-264): keep the current count when the rebalanced ratio is
/// within tolerance or changes the scale direction.
fn rebalanced_replicas(
    current_replicas: i32,
    usage_ratio: f64,
    new_usage_ratio: f64,
    considered: usize,
    tolerances: Tolerances,
) -> i32 {
    if tolerances.is_within(new_usage_ratio)
        || (usage_ratio < 1.0 && new_usage_ratio > 1.0)
        || (usage_ratio > 1.0 && new_usage_ratio < 1.0)
    {
        return current_replicas;
    }
    let new_replicas = (new_usage_ratio * considered as f64).ceil() as i32;
    if (new_usage_ratio < 1.0 && new_replicas > current_replicas)
        || (new_usage_ratio > 1.0 && new_replicas < current_replicas)
    {
        return current_replicas;
    }
    new_replicas
}

/// `GetMetricUsageRatio` (metrics/utilization.go:57-66).
fn metric_usage_ratio(metrics: &PodMetricsInfo, target_usage: i64) -> (f64, i64) {
    let total: i64 = metrics.values().map(|m| m.value).sum();
    let current = total / metrics.len() as i64;
    (current as f64 / target_usage as f64, current)
}

/// `GetResourceUtilizationRatio` (metrics/utilization.go:26-55): the usage
/// ratio, the utilization percentage and the raw average usage.
fn resource_utilization_ratio(
    metrics: &PodMetricsInfo,
    requests: &HashMap<String, i64>,
    target_utilization: i32,
) -> anyhow::Result<(f64, i32, i64)> {
    let (mut usage, mut requested, mut entries) = (0i64, 0i64, 0i64);
    for (name, metric) in metrics {
        let Some(request) = requests.get(name) else {
            continue;
        };
        usage += metric.value;
        requested += request;
        entries += 1;
    }
    if requested == 0 {
        anyhow::bail!("no metrics returned matched known pods");
    }
    let utilization = (usage.saturating_mul(100) / requested) as i32;
    Ok((
        f64::from(utilization) / f64::from(target_utilization),
        utilization,
        usage / entries,
    ))
}

/// `calculateRequests` (:491-575): each pod's request of `resource` in
/// milli-units, pod-level when set and no `container` is named. A container
/// without the request is an error.
pub fn calculate_requests(
    pods: &[Pod],
    container: Option<&str>,
    resource: &str,
) -> anyhow::Result<HashMap<String, i64>> {
    let mut requests = HashMap::with_capacity(pods.len());
    for pod in pods {
        let name = &pod.metadata.name;
        let spec = pod.spec.as_ref();
        let pod_level = kubernetes_rs_common::feature_gates::enabled(
            kubernetes_rs_common::feature_gates::Feature::PodLevelResources,
        ) && spec
            .and_then(|s| s.resources.as_ref())
            .and_then(|r| r.requests.as_ref())
            .is_some_and(|r| r.keys().any(|k| is_supported_pod_level_resource(k)));
        if pod_level && container.is_none() {
            let request = pod_requests(pod)
                .get(resource)
                .map(|q| i64::try_from(q.milli_value()).unwrap_or(i64::MAX));
            let Some(request) = request else {
                anyhow::bail!("missing pod-level request for {resource} in Pod {name}");
            };
            requests.insert(name.clone(), request);
            continue;
        }
        let sidecars = spec
            .and_then(|s| s.init_containers.as_ref())
            .into_iter()
            .flatten()
            .filter(|c| c.restart_policy.as_deref() == Some("Always"));
        let containers = spec.into_iter().flat_map(|s| &s.containers).chain(sidecars);
        let (mut total, mut found) = (0, false);
        for c in containers {
            if container.is_some_and(|want| want != c.name) {
                continue;
            }
            let Some(request) = c
                .resources
                .as_ref()
                .and_then(|r| r.requests.as_ref())
                .and_then(|r| r.get(resource))
            else {
                anyhow::bail!(
                    "missing request for {resource} in container {} of Pod {name}",
                    c.name
                );
            };
            total += metric_milli_value(request);
            found = true;
            if container.is_some() {
                break;
            }
        }
        if let (Some(want), false) = (container, found) {
            anyhow::bail!("container {want} not found in Pod {name}");
        }
        requests.insert(name.clone(), total);
    }
    Ok(requests)
}

/// `GetResourceReplicas` (:80-167): the replica count, the utilization
/// percentage and the raw average usage of a utilization target.
#[allow(clippy::too_many_arguments)]
pub fn get_resource_replicas(
    mut metrics: PodMetricsInfo,
    pods: &[Pod],
    current_replicas: i32,
    target_utilization: i32,
    resource: &str,
    container: Option<&str>,
    tolerances: Tolerances,
    windows: ReadinessWindows,
) -> anyhow::Result<(i32, i32, i64)> {
    if pods.is_empty() {
        anyhow::bail!(NO_PODS);
    }
    let groups = group_and_prune(&mut metrics, pods, resource, windows);
    if metrics.is_empty() {
        anyhow::bail!(NO_METRICS);
    }
    let requests = calculate_requests(pods, container, resource)?;
    let (usage_ratio, utilization, raw) =
        resource_utilization_ratio(&metrics, &requests, target_utilization)?;

    let scale_up_with_unready = !groups.unready.is_empty() && usage_ratio > 1.0;
    if !scale_up_with_unready && groups.missing.is_empty() {
        let replicas = if tolerances.is_within(usage_ratio) {
            current_replicas
        } else {
            (usage_ratio * groups.ready_pod_count as f64).ceil() as i32
        };
        return Ok((replicas, utilization, raw));
    }

    let request = |name: &str| requests.get(name).copied().unwrap_or(0);
    if usage_ratio < 1.0 {
        // A missing pod uses all of its request on a scale-down (or the
        // target, when that is above 100%).
        let fallback = i64::from(target_utilization.max(100));
        for name in &groups.missing {
            metrics.insert(name.clone(), assumed(request(name) * fallback / 100));
        }
    } else if usage_ratio > 1.0 {
        for name in &groups.missing {
            metrics.insert(name.clone(), assumed(0));
        }
    }
    if scale_up_with_unready {
        for name in &groups.unready {
            metrics.insert(name.clone(), assumed(0));
        }
    }

    let (new_usage_ratio, _, _) =
        resource_utilization_ratio(&metrics, &requests, target_utilization)?;
    let replicas = rebalanced_replicas(
        current_replicas,
        usage_ratio,
        new_usage_ratio,
        metrics.len(),
        tolerances,
    );
    Ok((replicas, utilization, raw))
}

/// `calcPlainMetricReplicas` (:194-265): the replica count and the average
/// usage of an average-value target. `resource` is `""` for a custom metric.
pub fn calc_plain_metric_replicas(
    mut metrics: PodMetricsInfo,
    pods: &[Pod],
    current_replicas: i32,
    target_usage: i64,
    resource: &str,
    tolerances: Tolerances,
    windows: ReadinessWindows,
) -> anyhow::Result<(i32, i64)> {
    if target_usage <= 0 {
        anyhow::bail!("target average value must be positive");
    }
    if pods.is_empty() {
        anyhow::bail!(NO_PODS);
    }
    let groups = group_and_prune(&mut metrics, pods, resource, windows);
    if metrics.is_empty() {
        anyhow::bail!(NO_METRICS);
    }
    let (usage_ratio, usage) = metric_usage_ratio(&metrics, target_usage);

    let scale_up_with_unready = !groups.unready.is_empty() && usage_ratio > 1.0;
    if !scale_up_with_unready && groups.missing.is_empty() {
        let replicas = if tolerances.is_within(usage_ratio) {
            current_replicas
        } else {
            (usage_ratio * groups.ready_pod_count as f64).ceil() as i32
        };
        return Ok((replicas, usage));
    }

    if usage_ratio < 1.0 {
        for name in &groups.missing {
            metrics.insert(name.clone(), assumed(target_usage));
        }
    } else if usage_ratio > 1.0 {
        for name in &groups.missing {
            metrics.insert(name.clone(), assumed(0));
        }
    }
    if scale_up_with_unready {
        for name in &groups.unready {
            metrics.insert(name.clone(), assumed(0));
        }
    }

    let (new_usage_ratio, _) = metric_usage_ratio(&metrics, target_usage);
    let replicas = rebalanced_replicas(
        current_replicas,
        usage_ratio,
        new_usage_ratio,
        metrics.len(),
        tolerances,
    );
    Ok((replicas, usage))
}

/// `getUsageRatioReplicaCount` (:301-328): the ratio applied to the ready
/// pods, or on its own when the target has no replicas.
fn usage_ratio_replica_count(
    current_replicas: i32,
    usage_ratio: f64,
    tolerances: Tolerances,
    pods: &[Pod],
) -> anyhow::Result<i32> {
    if current_replicas == 0 {
        return Ok(usage_ratio.ceil() as i32);
    }
    if tolerances.is_within(usage_ratio) {
        return Ok(current_replicas);
    }
    // `getReadyPodsCount` (:340-359).
    if pods.is_empty() {
        anyhow::bail!("unable to calculate ready pods: {NO_PODS}");
    }
    let ready = pods.iter().filter(|p| is_running_and_ready(p)).count();
    Ok((usage_ratio * ready as f64).ceil() as i32)
}

fn is_running_and_ready(pod: &Pod) -> bool {
    pod.status.as_ref().is_some_and(|s| {
        matches!(s.phase, Some(Phase::Running))
            && s.conditions
                .iter()
                .flatten()
                .find(|c| c.condition_type == "Ready")
                .is_some_and(|c| c.status == "True")
    })
}

/// The tail of the two per-pod calculators (:295-299, :405-421): the replica
/// count and the usage per pod of an `averageValue` target.
fn per_pod_replicas(
    usage: i64,
    status_replicas: i32,
    target_average_usage: i64,
    tolerances: Tolerances,
) -> (i32, i64) {
    let ratio = usage as f64 / (target_average_usage as f64 * f64::from(status_replicas));
    let replicas = if tolerances.is_within(ratio) {
        status_replicas
    } else {
        (usage as f64 / target_average_usage as f64).ceil() as i32
    };
    let per_pod = (usage as f64 / f64::from(status_replicas)).ceil() as i64;
    (replicas, per_pod)
}

/// `GetObjectMetricReplicas` (:269-278): a `value` target of an `Object`
/// metric.
pub fn get_object_metric_replicas(
    usage: i64,
    current_replicas: i32,
    target_value: i64,
    tolerances: Tolerances,
    pods: &[Pod],
) -> anyhow::Result<(i32, i64)> {
    let ratio = usage as f64 / target_value as f64;
    let replicas = usage_ratio_replica_count(current_replicas, ratio, tolerances, pods)?;
    Ok((replicas, usage))
}

/// `GetObjectPerPodMetricReplicas` (:283-299): an `averageValue` target of an
/// `Object` metric.
pub fn get_object_per_pod_metric_replicas(
    usage: i64,
    status_replicas: i32,
    target_average_value: i64,
    tolerances: Tolerances,
) -> (i32, i64) {
    per_pod_replicas(usage, status_replicas, target_average_value, tolerances)
}

/// `GetExternalMetricReplicas` (:364-385): a `value` target of an `External`
/// metric, against the sum of its values.
pub fn get_external_metric_replicas(
    values: &[i64],
    current_replicas: i32,
    target_value: i64,
    tolerances: Tolerances,
    pods: &[Pod],
) -> anyhow::Result<(i32, i64)> {
    let mut usage = 0i64;
    for value in values {
        // Only positive overflow is capped (:371-376).
        if *value > 0 && usage > i64::MAX - value {
            usage = i64::MAX;
            break;
        }
        usage = usage.wrapping_add(*value);
    }
    let ratio = usage as f64 / target_value as f64;
    let replicas = usage_ratio_replica_count(current_replicas, ratio, tolerances, pods)?;
    Ok((replicas, usage))
}

/// `GetExternalPerPodMetricReplicas` (:391-421): an `averageValue` target of
/// an `External` metric.
pub fn get_external_per_pod_metric_replicas(
    values: &[i64],
    status_replicas: i32,
    target_average_value: i64,
    tolerances: Tolerances,
) -> (i32, i64) {
    let mut usage = 0i64;
    for value in values {
        usage = usage.wrapping_add(*value);
        if usage < 0 {
            // Only an int64 overflow gets here.
            usage = i64::MAX;
            break;
        }
    }
    per_pod_replicas(usage, status_replicas, target_average_value, tolerances)
}

//! `groupPods` of `pkg/controller/podautoscaler/replica_calculator.go`
//! (release-1.35, :431-482): which of a target's pods the replica calculator
//! may take a measurement from.

use std::collections::HashSet;

use chrono::{DateTime, Duration, Utc};
use kubernetes_rs_common::resources::pod::Pod;
use kubernetes_rs_common::types::Phase;

use crate::hpa_metrics_client::PodMetricsInfo;

/// Upstream `--horizontal-pod-autoscaler-cpu-initialization-period` default.
pub fn cpu_initialization_period() -> Duration {
    Duration::minutes(5)
}

/// Upstream `--horizontal-pod-autoscaler-initial-readiness-delay` default.
pub fn initial_readiness_delay() -> Duration {
    Duration::seconds(30)
}

/// What `groupPods` returns.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct PodGroups {
    pub ready_pod_count: usize,
    pub unready: HashSet<String>,
    pub missing: HashSet<String>,
    pub ignored: HashSet<String>,
}

/// `groupPods` (:431-482): deleting and `Failed` pods are ignored, `Pending`
/// ones are unready, pods without a sample are missing, and for `cpu` alone a
/// pod that is still initialising (or has never been ready) is unready.
/// `resource` is `""` for a custom metric.
pub fn group_pods(
    pods: &[Pod],
    metrics: &PodMetricsInfo,
    resource: &str,
    now: DateTime<Utc>,
    cpu_initialization_period: Duration,
    delay_of_initial_readiness_status: Duration,
) -> PodGroups {
    let mut groups = PodGroups::default();
    for pod in pods {
        let name = pod.metadata.name.clone();
        let status = pod.status.as_ref();
        let phase = status.and_then(|s| s.phase.as_ref());
        if pod.metadata.deletion_timestamp.is_some() || matches!(phase, Some(Phase::Failed)) {
            groups.ignored.insert(name);
            continue;
        }
        if matches!(phase, Some(Phase::Pending)) {
            groups.unready.insert(name);
            continue;
        }
        let Some(metric) = metrics.get(&name) else {
            groups.missing.insert(name);
            continue;
        };
        if resource == "cpu" {
            let condition = status
                .and_then(|s| s.conditions.as_ref())
                .and_then(|cs| cs.iter().find(|c| c.condition_type == "Ready"));
            let start = status.and_then(|s| s.start_time);
            let unready = match (condition, start) {
                (Some(condition), Some(start)) => {
                    let is_false = condition.status == "False";
                    // An unset `lastTransitionTime` is Go's zero time.
                    let transition = condition
                        .last_transition_time
                        .unwrap_or(DateTime::<Utc>::MIN_UTC);
                    if start + cpu_initialization_period > now {
                        // Still possibly initialising: ignore the sample of an
                        // unready pod, or one taken less than a metric window
                        // after the last readiness transition.
                        let window =
                            Duration::from_std(metric.window).unwrap_or_else(|_| Duration::zero());
                        is_false
                            || transition
                                .checked_add_signed(window)
                                .is_some_and(|end| metric.timestamp < end)
                    } else {
                        // Unready and never been ready.
                        is_false && start + delay_of_initial_readiness_status > transition
                    }
                }
                _ => true,
            };
            if unready {
                groups.unready.insert(name);
                continue;
            }
        }
        groups.ready_pod_count += 1;
    }
    groups
}

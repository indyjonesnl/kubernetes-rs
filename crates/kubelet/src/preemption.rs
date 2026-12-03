//! Critical-pod admission preemption.
//!
//! Port of `pkg/kubelet/preemption/preemption.go`: `CriticalPodAdmissionHandler`
//! (`HandleAdmissionFailure`, `evictPodsToFreeRequests`), `getPodsToPreempt`,
//! `getPodsToPreemptByDistance`, `admissionRequirementList`
//! (`distance`/`subtract`), `sortPodsByQOS` and `smallerResourceRequest`. It is
//! the `admissionFailureHandler` of `predicateAdmitHandler`
//! (`pkg/kubelet/lifecycle/predicate.go:97`, called at :178-190).
//!
//! The selection is pure; the caller kills the selected pods (see
//! `Kubelet::can_admit_pod`), recording the `Preempted` event and failing them
//! with `status.reason = Preempting` as `evictPodsToFreeRequests` does.

use crate::allocation::manager::get_resource_request;
use crate::eviction::is_critical_pod;
use crate::lifecycle_predicate::{InsufficientResourceError, PredicateFailure};
use kubernetes_rs_common::qos::{get_pod_qos, QoSClass};
use kubernetes_rs_common::resources::{Pod, PodCondition, PodStatus};
use kubernetes_rs_common::types::Phase;

/// `events.PreemptContainer` (`pkg/kubelet/events/event.go`).
pub const PREEMPT_CONTAINER: &str = "Preempting";
/// `message` (preemption.go:40).
pub const MESSAGE: &str = "Preempted in order to admit critical pod";

/// `lifecycle.InsufficientResourceError.GetInsufficientAmount` (predicate.go:397).
pub fn get_insufficient_amount(e: &InsufficientResourceError) -> i64 {
    e.requested - (e.capacity - e.used)
}

/// `kubetypes.Preemptable` (pkg/kubelet/types/pod_update.go:175): a critical
/// preemptor may preempt any non-critical pod, otherwise the preemptor needs a
/// strictly higher priority.
pub fn preemptable(preemptor: &Pod, preemptee: &Pod) -> bool {
    if is_critical_pod(preemptor) && !is_critical_pod(preemptee) {
        return true;
    }
    let prio = |p: &Pod| p.spec.as_ref().and_then(|s| s.priority);
    match (prio(preemptor), prio(preemptee)) {
        (Some(a), Some(b)) => a > b,
        _ => false,
    }
}

/// `admissionRequirement`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdmissionRequirement {
    pub resource_name: String,
    pub quantity: i64,
}

/// `admissionRequirementList`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AdmissionRequirementList(pub Vec<AdmissionRequirement>);

impl AdmissionRequirementList {
    /// `distance` (preemption.go:~211): the fraction of each requirement a pod
    /// does not satisfy, squared and summed.
    pub fn distance(&self, pod: &Pod) -> f64 {
        let mut dist = 0f64;
        for req in &self.0 {
            let remaining =
                (req.quantity as i128 - get_resource_request(pod, &req.resource_name)) as f64;
            if remaining > 0.0 {
                dist += (remaining / req.quantity as f64).powi(2);
            }
        }
        dist
    }

    /// `subtract`: what remains of the requirements if `pods` were preempted.
    pub fn subtract(&self, pods: &[&Pod]) -> Self {
        let mut out = Vec::new();
        for req in &self.0 {
            let mut q = req.quantity as i128;
            for pod in pods {
                q -= get_resource_request(pod, &req.resource_name);
                if q <= 0 {
                    break;
                }
            }
            if q > 0 {
                out.push(AdmissionRequirement {
                    resource_name: req.resource_name.clone(),
                    quantity: q as i64,
                });
            }
        }
        Self(out)
    }

    /// `toString`.
    pub fn to_display(&self) -> String {
        let mut s = String::from("[");
        for r in &self.0 {
            s.push_str(&format!("(res: {}, q: {}), ", r.resource_name, r.quantity));
        }
        s.push(']');
        s
    }
}

/// `smallerResourceRequest` (preemption.go): memory, then cpu.
pub fn smaller_resource_request(pod1: &Pod, pod2: &Pod) -> bool {
    for res in ["memory", "cpu"] {
        let (a, b) = (
            get_resource_request(pod1, res),
            get_resource_request(pod2, res),
        );
        if a < b {
            return true;
        } else if a > b {
            return false;
        }
    }
    true
}

/// `sortPodsByQOS`: preemptable pods split by QoS class.
fn sort_pods_by_qos<'a>(
    preemptor: &Pod,
    pods: &'a [Pod],
) -> (Vec<&'a Pod>, Vec<&'a Pod>, Vec<&'a Pod>) {
    let (mut best_effort, mut burstable, mut guaranteed) = (vec![], vec![], vec![]);
    for pod in pods {
        if preemptable(preemptor, pod) {
            match get_pod_qos(pod) {
                QoSClass::BestEffort => best_effort.push(pod),
                QoSClass::Burstable => burstable.push(pod),
                QoSClass::Guaranteed => guaranteed.push(pod),
            }
        }
    }
    (best_effort, burstable, guaranteed)
}

/// `getPodsToPreemptByDistance`.
fn get_pods_to_preempt_by_distance(
    mut pods: Vec<&Pod>,
    mut requirements: AdmissionRequirementList,
) -> Result<Vec<&Pod>, String> {
    let mut to_evict = Vec::new();
    while !requirements.0.is_empty() {
        if pods.is_empty() {
            return Err(format!(
                "no set of running pods found to reclaim resources: {}",
                requirements.to_display()
            ));
        }
        let mut best_distance = (requirements.0.len() + 1) as f64;
        let mut best = 0usize;
        for (i, pod) in pods.iter().enumerate() {
            let dist = requirements.distance(pod);
            if dist < best_distance
                || (best_distance == dist && smaller_resource_request(pod, pods[best]))
            {
                best_distance = dist;
                best = i;
            }
        }
        requirements = requirements.subtract(&[pods[best]]);
        to_evict.push(pods[best]);
        let last = pods.len() - 1;
        pods.swap(best, last);
        pods.pop();
    }
    Ok(to_evict)
}

/// `getPodsToPreempt`: pods that could be preempted to free requests >= requirements.
pub fn get_pods_to_preempt<'a>(
    pod: &Pod,
    pods: &'a [Pod],
    requirements: &AdmissionRequirementList,
) -> Result<Vec<&'a Pod>, String> {
    let (best_effort, burstable, guaranteed) = sort_pods_by_qos(pod, pods);
    let cat = |lists: &[&[&'a Pod]]| -> Vec<&'a Pod> {
        lists.iter().flat_map(|l| l.iter().copied()).collect()
    };

    let unable = requirements.subtract(&cat(&[&best_effort, &burstable, &guaranteed]));
    if !unable.0.is_empty() {
        return Err(format!(
            "no set of running pods found to reclaim resources: {}",
            unable.to_display()
        ));
    }
    // Guaranteed pods needed if ALL burstable and besteffort pods were evicted.
    let guaranteed_to_evict = get_pods_to_preempt_by_distance(
        guaranteed.clone(),
        requirements.subtract(&cat(&[&best_effort, &burstable])),
    )?;
    // Burstable pods needed if all besteffort and the required guaranteed pods were evicted.
    let burstable_to_evict = get_pods_to_preempt_by_distance(
        burstable.clone(),
        requirements.subtract(&cat(&[&best_effort, &guaranteed_to_evict])),
    )?;
    // Besteffort pods needed after the required guaranteed and burstable pods.
    let best_effort_to_evict = get_pods_to_preempt_by_distance(
        best_effort.clone(),
        requirements.subtract(&cat(&[&burstable_to_evict, &guaranteed_to_evict])),
    )?;
    Ok(cat(&[
        &best_effort_to_evict,
        &burstable_to_evict,
        &guaranteed_to_evict,
    ]))
}

/// The `func(status *v1.PodStatus)` `evictPodsToFreeRequests` passes to
/// `killPodFunc` (preemption.go:108-120): fail the pod with reason `Preempting`
/// and a `DisruptionTarget` condition.
pub fn preempted_status_mutator(pod: &Pod) -> impl FnMut(&mut PodStatus) {
    let generation = pod.metadata.generation.unwrap_or(0);
    move |status: &mut PodStatus| {
        status.phase = Some(Phase::Failed);
        status.reason = Some(PREEMPT_CONTAINER.to_string());
        status.message = Some(MESSAGE.to_string());
        let observed = crate::nodeshutdown::calculate_pod_condition_observed_generation(
            status,
            generation,
            "DisruptionTarget",
        );
        crate::nodeshutdown::update_pod_condition(
            status,
            PodCondition {
                condition_type: "DisruptionTarget".to_string(),
                observed_generation: (observed != 0).then_some(observed),
                status: "True".to_string(),
                reason: Some("TerminationByKubelet".to_string()),
                message: Some(
                    "Pod was preempted by Kubelet to accommodate a critical pod.".to_string(),
                ),
                last_probe_time: None,
                last_transition_time: None,
            },
        );
    }
}

/// Result of `HandleAdmissionFailure`.
#[derive(Debug)]
pub struct AdmissionFailureOutcome<'a> {
    /// Failure reasons that remain; empty when the pod can be admitted once
    /// `to_preempt` has been evicted.
    pub reasons: Vec<PredicateFailure>,
    /// `Err` is the `preemption: error finding a set of pods to preempt` error.
    pub error: Option<String>,
    pub to_preempt: Vec<&'a Pod>,
    /// Label of `metrics.Preemptions` (preemption.go:122-126): the name of the
    /// first insufficient resource, or `""` when there is none.
    pub preemption_signal: String,
}

/// `CriticalPodAdmissionHandler.HandleAdmissionFailure` (preemption.go:61-84)
/// up to the selection step of `evictPodsToFreeRequests`.
pub fn handle_admission_failure<'a>(
    admit_pod: &Pod,
    active_pods: &'a [Pod],
    failure_reasons: Vec<PredicateFailure>,
) -> AdmissionFailureOutcome<'a> {
    if !is_critical_pod(admit_pod) {
        return AdmissionFailureOutcome {
            reasons: failure_reasons,
            error: None,
            to_preempt: vec![],
            preemption_signal: String::new(),
        };
    }
    // An InsufficientResourceError is not a reason to reject a critical pod;
    // free resources instead, if no other reason for rejection exists.
    let mut non_resource = Vec::new();
    let mut resource = Vec::new();
    for reason in failure_reasons {
        match reason {
            PredicateFailure::InsufficientResource(r) => resource.push(AdmissionRequirement {
                resource_name: r.resource_name.clone(),
                quantity: get_insufficient_amount(&r),
            }),
            other => non_resource.push(other),
        }
    }
    if !non_resource.is_empty() {
        return AdmissionFailureOutcome {
            reasons: non_resource,
            error: None,
            to_preempt: vec![],
            preemption_signal: String::new(),
        };
    }
    let preemption_signal = resource
        .first()
        .map(|r| r.resource_name.clone())
        .unwrap_or_default();
    match get_pods_to_preempt(admit_pod, active_pods, &AdmissionRequirementList(resource)) {
        Ok(to_preempt) => AdmissionFailureOutcome {
            reasons: vec![],
            error: None,
            to_preempt,
            preemption_signal,
        },
        Err(e) => AdmissionFailureOutcome {
            reasons: vec![],
            error: Some(format!(
                "preemption: error finding a set of pods to preempt: {e}"
            )),
            to_preempt: vec![],
            preemption_signal,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const MI: i64 = 1024 * 1024;

    fn pod(name: &str, cpu_m: i64, mem_mi: i64, guaranteed: bool, priority: Option<i32>) -> Pod {
        let mut res = json!({});
        if cpu_m > 0 || mem_mi > 0 {
            let l = json!({"cpu": format!("{cpu_m}m"), "memory": format!("{mem_mi}Mi")});
            res = if guaranteed {
                json!({"requests": l, "limits": l})
            } else {
                json!({"requests": l})
            };
        }
        let mut v = json!({
            "metadata": {"name": name, "namespace": "default", "uid": name},
            "spec": {"containers": [{"name": "c", "image": "i", "resources": res}]}
        });
        if let Some(p) = priority {
            v["spec"]["priority"] = json!(p);
        }
        serde_json::from_value(v).unwrap()
    }

    fn reqs(cpu: i64, mem_mi: i64, pods: i64) -> AdmissionRequirementList {
        let mut v = vec![];
        for (n, q) in [("cpu", cpu), ("memory", mem_mi * MI), ("pods", pods)] {
            if q > 0 {
                v.push(AdmissionRequirement {
                    resource_name: n.into(),
                    quantity: q,
                });
            }
        }
        AdmissionRequirementList(v)
    }

    fn names(pods: &[&Pod]) -> Vec<String> {
        let mut n: Vec<_> = pods.iter().map(|p| p.metadata.name.clone()).collect();
        n.sort();
        n
    }

    /// `TestGetPodsToPreempt` (preemption_test.go:228).
    #[test]
    fn get_pods_to_preempt_cases() {
        let sys = Some(2_000_000_000);
        let cluster_critical = pod("cluster-critical", 100, 100, false, sys);
        let node_critical = pod("node-critical", 100, 100, false, Some(2_000_001_000));
        let best_effort = pod("bestEffort", 0, 0, false, None);
        let burstable = pod("burstable", 100, 100, false, None);
        let high_burstable = pod("high-request-burstable", 300, 300, false, None);
        let guaranteed = pod("guaranteed", 100, 100, true, None);
        let high_guaranteed = pod("high-request-guaranteed", 300, 300, true, None);

        let run = |pre: &Pod, input: &[&Pod], r: AdmissionRequirementList| {
            let owned: Vec<Pod> = input.iter().map(|p| (*p).clone()).collect();
            get_pods_to_preempt(pre, &owned, &r).map(|v| names(&v))
        };
        let s = |v: &[&str]| v.iter().map(|x| x.to_string()).collect::<Vec<_>>();

        assert_eq!(run(&cluster_critical, &[], reqs(0, 0, 0)), Ok(vec![]));
        assert!(run(&cluster_critical, &[], reqs(0, 0, 1)).is_err());
        assert_eq!(
            run(&cluster_critical, &[&burstable], reqs(100, 100, 1)),
            Ok(s(&["burstable"]))
        );
        assert!(run(&cluster_critical, &[&burstable], reqs(200, 200, 2)).is_err());
        assert_eq!(
            run(
                &cluster_critical,
                &[&burstable, &best_effort],
                reqs(0, 0, 1)
            ),
            Ok(s(&["bestEffort"]))
        );
        assert_eq!(
            run(&cluster_critical, &[&burstable, &guaranteed], reqs(0, 0, 1)),
            Ok(s(&["burstable"]))
        );
        assert_eq!(
            run(
                &cluster_critical,
                &[&best_effort, &high_burstable, &burstable],
                reqs(100, 100, 0)
            ),
            Ok(s(&["burstable"]))
        );
        assert_eq!(
            run(
                &cluster_critical,
                &[&best_effort, &burstable, &high_burstable],
                reqs(150, 150, 0)
            ),
            Ok(s(&["high-request-burstable"]))
        );
        let all = [
            &best_effort,
            &burstable,
            &high_burstable,
            &guaranteed,
            &high_guaranteed,
        ];
        assert_eq!(
            run(&cluster_critical, &all, reqs(350, 350, 0)),
            Ok(s(&["burstable", "high-request-burstable"]))
        );
        assert_eq!(
            run(&cluster_critical, &all, reqs(0, 550, 0)),
            Ok(s(&["high-request-burstable", "high-request-guaranteed"]))
        );
        assert_eq!(
            run(&node_critical, &[&cluster_critical], reqs(100, 0, 0)),
            Ok(s(&["cluster-critical"]))
        );
        assert!(run(&cluster_critical, &[&node_critical], reqs(100, 0, 0)).is_err());
    }

    /// `TestAdmissionRequirementsSubtract` (preemption_test.go:395).
    #[test]
    fn requirements_subtract() {
        let burstable = pod("burstable", 100, 100, false, None);
        let best_effort = pod("bestEffort", 0, 0, false, None);
        assert_eq!(reqs(0, 0, 0).subtract(&[&burstable]), reqs(0, 0, 0));
        assert_eq!(
            reqs(100, 100, 1).subtract(&[&best_effort]),
            reqs(100, 100, 0)
        );
        assert_eq!(reqs(100, 100, 1).subtract(&[&burstable]), reqs(0, 0, 0));
        assert_eq!(reqs(50, 50, 0).subtract(&[&burstable]), reqs(0, 0, 0));
        assert_eq!(reqs(200, 200, 1).subtract(&[&burstable]), reqs(100, 100, 0));
    }

    /// `TestHandleAdmissionFailure` (preemption_test.go:95): non-critical pods
    /// are untouched; resource failures of a critical pod trigger preemption;
    /// a non-resource reason is returned as is.
    #[test]
    fn handle_admission_failure_cases() {
        let cluster_critical = pod("cc", 100, 100, false, Some(2_000_000_000));
        let burstable = pod("burstable", 100, 100, false, None);
        let ins = |n: &str| {
            PredicateFailure::InsufficientResource(InsufficientResourceError {
                resource_name: n.into(),
                requested: 1,
                used: 1,
                capacity: 1,
            })
        };
        // non-critical admit pod: failure reasons returned untouched.
        let o = handle_admission_failure(&burstable, &[], vec![ins("pods")]);
        assert_eq!(o.reasons, vec![ins("pods")]);
        assert!(o.error.is_none() && o.to_preempt.is_empty());
        // critical, only resource failures, a pod to preempt.
        let pods = [burstable.clone()];
        let o = handle_admission_failure(&cluster_critical, &pods, vec![ins("pods")]);
        assert!(o.reasons.is_empty() && o.error.is_none());
        assert_eq!(names(&o.to_preempt), vec!["burstable".to_string()]);
        // critical, nothing to preempt: error.
        let o = handle_admission_failure(&cluster_critical, &[], vec![ins("pods")]);
        assert!(o.error.is_some());
        // critical with a non-resource reason: only that reason, no eviction.
        let other =
            PredicateFailure::Predicate(crate::lifecycle_predicate::PredicateFailureError {
                predicate_name: "NodeAffinity".into(),
                predicate_desc: "x".into(),
            });
        let o =
            handle_admission_failure(&cluster_critical, &pods, vec![ins("pods"), other.clone()]);
        assert_eq!(o.reasons, vec![other]);
        assert!(o.to_preempt.is_empty());
    }

    /// `metrics.Preemptions` label (preemption.go:122-126): the first
    /// insufficient resource.
    #[test]
    fn preemption_signal_is_first_insufficient_resource() {
        let cc = pod("cc", 100, 100, false, Some(2_000_000_000));
        let pods = [pod("victim", 100, 100, false, None)];
        let ins = |n: &str| {
            PredicateFailure::InsufficientResource(InsufficientResourceError {
                resource_name: n.into(),
                requested: 1,
                used: 1,
                capacity: 1,
            })
        };
        let o = handle_admission_failure(&cc, &pods, vec![ins("memory"), ins("cpu")]);
        assert_eq!(o.preemption_signal, "memory");
        let o = handle_admission_failure(&cc, &pods, vec![]);
        assert_eq!(o.preemption_signal, "");
    }

    /// The `killPodFunc` status mutator (preemption.go:108-120).
    #[test]
    fn preempted_status_mutator_fails_pod() {
        let p = pod("victim", 100, 100, false, None);
        let mut status = PodStatus::default();
        preempted_status_mutator(&p)(&mut status);
        assert_eq!(status.phase, Some(Phase::Failed));
        assert_eq!(status.reason.as_deref(), Some("Preempting"));
        assert_eq!(
            status.message.as_deref(),
            Some("Preempted in order to admit critical pod")
        );
        let c = status
            .conditions
            .iter()
            .flatten()
            .find(|c| c.condition_type == "DisruptionTarget")
            .expect("DisruptionTarget condition");
        assert_eq!(c.status, "True");
        assert_eq!(c.reason.as_deref(), Some("TerminationByKubelet"));
    }

    /// `metrics.Preemptions` is `kubelet_preemptions{preemption_signal}`.
    #[test]
    fn preemptions_metric_exposed() {
        crate::server_metrics::register();
        crate::server_metrics::PREEMPTIONS
            .with_label_values(&["memory"])
            .inc();
        let families = prometheus::default_registry().gather();
        let f = families
            .iter()
            .find(|f| f.name() == "kubelet_preemptions")
            .expect("kubelet_preemptions registered");
        assert_eq!(f.get_metric()[0].get_label()[0].name(), "preemption_signal");
    }
}

//! The `maxSurge > 0` half of the DaemonSet controller: a new pod starts on a
//! node while the old one still runs.

use crate::daemonset::creation_and_phase_key;
use kubernetes_rs_common::resources::policy::IntOrString;
use kubernetes_rs_common::resources::{DaemonSet, Pod};
use kubernetes_rs_controller_support::controller_utils::{is_pod_available, is_pod_ready};
use std::collections::{HashMap, HashSet};

/// `util.SurgeCount` (daemon/util/daemonset_util.go:134-148): zero unless a
/// rolling update requests a surge; a percentage rounds up.
pub(crate) fn surge_count(ds: &DaemonSet, number_to_schedule: i32) -> i32 {
    let Some(strategy) = ds.spec.update_strategy.as_ref() else {
        return 0;
    };
    if strategy
        .strategy_type
        .as_deref()
        .is_some_and(|t| t != "RollingUpdate")
    {
        return 0;
    }
    match strategy
        .rolling_update
        .as_ref()
        .and_then(|r| r.max_surge.as_ref())
    {
        Some(IntOrString::Int(n)) => (*n).max(0),
        Some(IntOrString::String(s)) => s
            .strip_suffix('%')
            .and_then(|p| p.parse::<u32>().ok())
            .map_or(0, |p| {
                let scaled = (i64::from(p) * i64::from(number_to_schedule.max(0)) + 99) / 100;
                i32::try_from(scaled).unwrap_or(i32::MAX)
            }),
        None => 0,
    }
}

/// The running pods a surging DaemonSet removes from a node it stays on
/// (`podsShouldBeOnNode`, daemon_controller.go:860-893): the oldest new and the
/// oldest old pod may coexist until the new one takes over.
pub(crate) fn excess_surge_pods(
    running: &[&Pod],
    hash: &str,
    min_ready_seconds: i32,
    now: chrono::DateTime<chrono::Utc>,
) -> Vec<String> {
    let mut pods = running.to_vec();
    pods.sort_by_key(|p| creation_and_phase_key(p));
    let (mut oldest_new, mut oldest_old) = (None, None);
    let mut delete = Vec::new();
    for pod in pods {
        let updated = pod
            .metadata
            .labels
            .as_ref()
            .and_then(|l| l.get("controller-revision-hash"))
            .is_some_and(|h| h == hash);
        let slot = if updated {
            &mut oldest_new
        } else {
            &mut oldest_old
        };
        match slot {
            None => *slot = Some(pod),
            Some(_) => delete.push(pod.metadata.name.clone()),
        }
    }
    if let (Some(new), Some(old)) = (oldest_new, oldest_old) {
        if !is_pod_ready(old) || is_pod_available(new, min_ready_seconds, now) {
            delete.push(old.metadata.name.clone());
        }
    }
    delete
}

/// What one surging `rollingUpdate` pass does.
#[derive(Default)]
pub(crate) struct SurgePlan {
    pub delete_pods: Vec<String>,
    pub create_on_nodes: Vec<String>,
}

/// The `maxSurge > 0` path of `rollingUpdate` (daemon/update.go:116-262).
/// `pods_by_node` holds the pods that are not being deleted, split into new and
/// old by `is_updated`.
pub(crate) fn surge_rolling_update(
    pods_by_node: &HashMap<String, Vec<Pod>>,
    eligible: &HashSet<&str>,
    max_surge: i32,
    is_updated: impl Fn(&Pod) -> bool,
    is_available: impl Fn(&Pod) -> bool,
) -> SurgePlan {
    let mut delete_pods = Vec::new();
    let mut should_not_run = Vec::new();
    let mut replacements = Vec::new();
    let mut candidates = Vec::new();
    let mut num_surge: i32 = 0;
    let mut num_available: usize = 0;

    let mut node_names: Vec<&String> = pods_by_node.keys().collect();
    node_names.sort();
    for node_name in node_names {
        let (new, old): (Vec<&Pod>, Vec<&Pod>) =
            pods_by_node[node_name].iter().partition(|p| is_updated(p));
        if new.len() > 1 || old.len() > 1 {
            // Left to the manage loop.
            num_surge += 1;
            continue;
        }
        let (new, old) = (new.first().copied(), old.first().copied());
        if old.or(new).is_some_and(&is_available) {
            num_available += 1;
        }
        let Some(old) = old else {
            continue;
        };
        let should_run = eligible.contains(node_name.as_str());
        match new {
            None if !is_available(old) => {
                if should_run {
                    replacements.push(node_name.clone());
                } else {
                    delete_pods.push(old.metadata.name.clone());
                }
            }
            None => {
                if !should_run {
                    should_not_run.push(old.metadata.name.clone());
                } else if num_surge < max_surge {
                    candidates.push(node_name.clone());
                }
            }
            Some(new) if !is_available(new) => num_surge += 1,
            Some(_) => delete_pods.push(old.metadata.name.clone()),
        }
    }

    // A pod on a node that no longer qualifies goes only once enough others
    // are available.
    let deletable = num_available.saturating_sub(eligible.len());
    delete_pods.extend(should_not_run.into_iter().take(deletable));

    let remaining = usize::try_from(max_surge - num_surge).unwrap_or(0);
    let mut create_on_nodes = replacements;
    create_on_nodes.extend(candidates.into_iter().take(remaining));
    SurgePlan {
        delete_pods,
        create_on_nodes,
    }
}

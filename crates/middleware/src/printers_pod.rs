//! Pod table printer, ported from `printPod` in
//! `pkg/printers/internalversion/printers.go:899-1086` (release-1.35) and its
//! `podColumnDefinitions` (:101-111).

use crate::table::{
    humanize_age, ColumnDefinition, OBJECT_META_CREATION_TIMESTAMP_DOC, OBJECT_META_NAME_DOC,
};
use serde_json::Value;

/// `node.NodeUnreachablePodReason` (pkg/util/node/node.go).
const NODE_UNREACHABLE_POD_REASON: &str = "NodeLost";

pub fn columns() -> Vec<ColumnDefinition> {
    let c = |name: &str, format: &str, priority: i32, desc: &str| ColumnDefinition {
        name: name.into(),
        column_type: "string".into(),
        format: format.into(),
        description: desc.into(),
        priority,
    };
    vec![
        c("Name", "name", 0, OBJECT_META_NAME_DOC),
        c(
            "Ready",
            "",
            0,
            "The aggregate readiness state of this pod for accepting traffic.",
        ),
        c(
            "Status",
            "",
            0,
            "The aggregate status of the containers in this pod.",
        ),
        c(
            "Restarts",
            "",
            0,
            "The number of times the containers in this pod have been restarted and when the last container in this pod has restarted.",
        ),
        c("Age", "", 0, OBJECT_META_CREATION_TIMESTAMP_DOC),
        c(
            "IP",
            "",
            1,
            "podIP address allocated to the pod. Routable at least within the cluster. Empty if not yet allocated.",
        ),
        c(
            "Node",
            "",
            1,
            "NodeName indicates in which node this pod is scheduled. If empty, this pod is a candidate for scheduling by the scheduler defined in schedulerName. Once this field is set, the kubelet for this node becomes responsible for the lifecycle of this pod. This field should not be used to express a desire for the pod to be scheduled on a specific node. https://kubernetes.io/docs/concepts/scheduling-eviction/assign-pod-node/#nodename",
        ),
        c(
            "Nominated Node",
            "",
            1,
            "nominatedNodeName is set only when this pod preempts other pods on the node, but it cannot be scheduled right away as preemption victims receive their graceful termination periods. This field does not guarantee that the pod will be scheduled on this node. Scheduler may decide to place the pod elsewhere if other nodes become available sooner. Scheduler may also decide to give the resources on this node to a higher priority pod that is created after preemption. As a result, this field may be different than PodSpec.nodeName when the pod is scheduled.",
        ),
        c(
            "Readiness Gates",
            "",
            1,
            "If specified, all readiness gates will be evaluated for pod readiness. A pod is ready when all its containers are ready AND all conditions specified in the readiness gates have status equal to \"True\" More info: https://git.k8s.io/enhancements/keps/sig-network/580-pod-readiness-gates",
        ),
    ]
}

fn text<'a>(v: &'a Value, ptr: &str) -> &'a str {
    v.pointer(ptr).and_then(Value::as_str).unwrap_or("")
}

fn int(v: &Value, ptr: &str) -> i64 {
    v.pointer(ptr).and_then(Value::as_i64).unwrap_or(0)
}

fn arr<'a>(v: &'a Value, ptr: &str) -> &'a [Value] {
    v.pointer(ptr)
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[])
}

fn ts(v: &Value, ptr: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    v.pointer(ptr)
        .and_then(Value::as_str)
        .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
        .map(|d| d.with_timezone(&chrono::Utc))
}

fn condition_true(conds: &[Value], ty: &str) -> bool {
    conds
        .iter()
        .any(|c| text(c, "/type") == ty && text(c, "/status") == "True")
}

/// `isPodInitializedConditionTrue`: only the first Initialized condition counts.
fn initialized_true(conds: &[Value]) -> bool {
    conds
        .iter()
        .find(|c| text(c, "/type") == "Initialized")
        .is_some_and(|c| text(c, "/status") == "True")
}

/// Row cells for a Pod, in [`columns`] order (wide cells always present).
pub fn cells(pod: &Value, name: &str, age: &str) -> Vec<Value> {
    let s = |v: String| Value::String(v);
    let conds = arr(pod, "/status/conditions");
    let phase = text(pod, "/status/phase");
    let mut reason = phase.to_string();
    if !text(pod, "/status/reason").is_empty() {
        reason = text(pod, "/status/reason").to_string();
    }
    // {type:PodScheduled, reason:SchedulingGated} wins.
    for c in conds {
        if text(c, "/type") == "PodScheduled" && text(c, "/reason") == "SchedulingGated" {
            reason = "SchedulingGated".into();
        }
    }

    let init_specs = arr(pod, "/spec/initContainers");
    let restartable = |cname: &str| {
        init_specs
            .iter()
            .find(|c| text(c, "/name") == cname)
            .is_some_and(|c| text(c, "/restartPolicy") == "Always")
    };
    let mut total = arr(pod, "/spec/containers").len();
    total += init_specs
        .iter()
        .filter(|c| text(c, "/restartPolicy") == "Always")
        .count();

    let mut restarts = 0i64;
    let mut restartable_restarts = 0i64;
    let mut ready = 0usize;
    let mut last_restart: Option<chrono::DateTime<chrono::Utc>> = None;
    let mut last_restartable: Option<chrono::DateTime<chrono::Utc>> = None;
    let later = |cur: Option<chrono::DateTime<chrono::Utc>>,
                 t: Option<chrono::DateTime<chrono::Utc>>| match (cur, t) {
        (Some(a), Some(b)) if b > a => Some(b),
        (None, Some(b)) => Some(b),
        (cur, _) => cur,
    };

    let init_statuses = arr(pod, "/status/initContainerStatuses");
    let mut initializing = false;
    for (i, st) in init_statuses.iter().enumerate() {
        restarts += int(st, "/restartCount");
        let finished = ts(st, "/lastState/terminated/finishedAt");
        last_restart = later(last_restart, finished);
        let cname = text(st, "/name");
        let is_restartable = restartable(cname);
        if is_restartable {
            restartable_restarts += int(st, "/restartCount");
            last_restartable = later(last_restartable, finished);
        }
        let terminated = st.pointer("/state/terminated").filter(|v| !v.is_null());
        let waiting = st.pointer("/state/waiting").filter(|v| !v.is_null());
        if terminated.is_some_and(|t| int(t, "/exitCode") == 0) {
            continue;
        }
        if is_restartable && st.pointer("/started").and_then(Value::as_bool) == Some(true) {
            if st.pointer("/ready").and_then(Value::as_bool) == Some(true) {
                ready += 1;
            }
            continue;
        }
        if let Some(t) = terminated {
            // initialization failed
            reason = if text(t, "/reason").is_empty() {
                if int(t, "/signal") != 0 {
                    format!("Init:Signal:{}", int(t, "/signal"))
                } else {
                    format!("Init:ExitCode:{}", int(t, "/exitCode"))
                }
            } else {
                format!("Init:{}", text(t, "/reason"))
            };
            initializing = true;
        } else if waiting.is_some_and(|w| {
            !text(w, "/reason").is_empty() && text(w, "/reason") != "PodInitializing"
        }) {
            reason = format!("Init:{}", text(waiting.unwrap(), "/reason"));
            initializing = true;
        } else {
            reason = format!("Init:{}/{}", i, init_specs.len());
            initializing = true;
        }
        break;
    }

    if !initializing || initialized_true(conds) {
        restarts = restartable_restarts;
        last_restart = last_restartable;
        let mut has_running = false;
        let mut error_reason = String::new();
        for st in arr(pod, "/status/containerStatuses").iter().rev() {
            restarts += int(st, "/restartCount");
            last_restart = later(last_restart, ts(st, "/lastState/terminated/finishedAt"));
            let waiting = st.pointer("/state/waiting").filter(|v| !v.is_null());
            let terminated = st.pointer("/state/terminated").filter(|v| !v.is_null());
            let running = st.pointer("/state/running").is_some_and(|v| !v.is_null());
            let is_ready = st.pointer("/ready").and_then(Value::as_bool) == Some(true);
            if let Some(w) = waiting.filter(|w| !text(w, "/reason").is_empty()) {
                reason = text(w, "/reason").to_string();
            } else if let Some(t) = terminated {
                reason = if !text(t, "/reason").is_empty() {
                    text(t, "/reason").to_string()
                } else if int(t, "/signal") != 0 {
                    format!("Signal:{}", int(t, "/signal"))
                } else {
                    format!("ExitCode:{}", int(t, "/exitCode"))
                };
                if int(t, "/exitCode") != 0 {
                    error_reason = reason.clone();
                }
            } else if is_ready && running {
                has_running = true;
                ready += 1;
            }
        }
        // Back to "Running" while at least one container still reports Running.
        if reason == "Completed" {
            if has_running && condition_true(conds, "Ready") {
                reason = "Running".into();
            } else if !error_reason.is_empty() {
                reason = error_reason;
            } else if has_running {
                reason = "NotReady".into();
            }
        }
    }

    let deleting = pod
        .pointer("/metadata/deletionTimestamp")
        .is_some_and(|v| !v.is_null());
    if deleting && text(pod, "/status/reason") == NODE_UNREACHABLE_POD_REASON {
        reason = "Unknown".into();
    } else if deleting && !matches!(phase, "Succeeded" | "Failed") {
        reason = "Terminating".into();
    }

    let restarts_str = match last_restart {
        Some(t) if restarts != 0 => format!("{} ({} ago)", restarts, humanize_age(Some(t))),
        _ => restarts.to_string(),
    };

    let or_none = |v: &str| {
        if v.is_empty() {
            "<none>".to_string()
        } else {
            v.to_string()
        }
    };
    // printPod reads only `PodIPs[0]`; it does not fall back to `PodIP`.
    let pod_ip = text(pod, "/status/podIPs/0/ip");

    let gates = arr(pod, "/spec/readinessGates");
    let readiness_gates = if gates.is_empty() {
        "<none>".to_string()
    } else {
        let true_conds = gates
            .iter()
            .filter(|g| {
                // The first condition of the gate's type decides.
                conds
                    .iter()
                    .find(|c| text(c, "/type") == text(g, "/conditionType"))
                    .is_some_and(|c| text(c, "/status") == "True")
            })
            .count();
        format!("{}/{}", true_conds, gates.len())
    };

    vec![
        s(name.to_string()),
        s(format!("{ready}/{total}")),
        s(reason),
        s(restarts_str),
        s(age.to_string()),
        s(or_none(pod_ip)),
        s(or_none(text(pod, "/spec/nodeName"))),
        s(or_none(text(pod, "/status/nominatedNodeName"))),
        s(readiness_gates),
    ]
}

/// `row.Conditions` set by `printPod` for a terminal phase (printers.go:881-884,
/// :919-923): a `Completed` row condition whose reason is the phase.
pub fn row_conditions(pod: &Value) -> Option<Vec<Value>> {
    let (reason, message) = match text(pod, "/status/phase") {
        "Succeeded" => ("Succeeded", "The pod has completed successfully."),
        "Failed" => ("Failed", "The pod failed."),
        _ => return None,
    };
    Some(vec![serde_json::json!({
        "type": "Completed",
        "status": "True",
        "reason": reason,
        "message": message,
    })])
}

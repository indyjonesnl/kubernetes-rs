//! `printPod` cases (printers.go:899-1086). Expected values follow the
//! upstream state machine, including the cases in `printers_test.go`.
use kubernetes_rs_middleware::table::printer_row_cells;
use serde_json::{json, Value};

fn cells(pod: Value) -> Vec<String> {
    printer_row_cells("Pod", &pod)
        .unwrap()
        .into_iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect()
}

fn pod(extra_spec: Value, status: Value) -> Value {
    let mut spec = json!({"containers": [{"name": "c"}]});
    for (k, v) in extra_spec.as_object().unwrap() {
        spec[k] = v.clone();
    }
    json!({"metadata": {"name": "p"}, "spec": spec, "status": status})
}

#[test]
fn restarts_show_time_since_last_restart() {
    let c = cells(pod(
        json!({}),
        json!({"phase": "Running", "containerStatuses": [{
            "name": "c", "ready": true, "restartCount": 3, "state": {"running": {}},
            "lastState": {"terminated": {"finishedAt": "2020-01-01T00:00:00Z"}}}]}),
    ));
    assert_eq!(c[1], "1/1");
    assert!(
        c[3].starts_with("3 (") && c[3].ends_with(" ago)"),
        "{}",
        c[3]
    );
}

#[test]
fn waiting_and_terminated_reasons() {
    let c = cells(pod(
        json!({}),
        json!({"phase": "Pending", "containerStatuses": [{"name": "c", "state": {"waiting": {"reason": "ImagePullBackOff"}}}]}),
    ));
    assert_eq!(c[2], "ImagePullBackOff");

    let c = cells(pod(
        json!({}),
        json!({"phase": "Failed", "containerStatuses": [{"name": "c", "state": {"terminated": {"exitCode": 137}}}]}),
    ));
    assert_eq!(c[2], "ExitCode:137");

    let c = cells(pod(
        json!({}),
        json!({"phase": "Failed", "containerStatuses": [{"name": "c", "state": {"terminated": {"signal": 9, "exitCode": 137}}}]}),
    ));
    assert_eq!(c[2], "Signal:9");
}

#[test]
fn init_container_states() {
    let init = json!({"initContainers": [{"name": "i1"}, {"name": "i2"}]});
    // First init container still running: Init:0/2.
    let c = cells(pod(
        init.clone(),
        json!({"phase": "Pending", "initContainerStatuses": [{"name": "i1", "state": {"running": {}}}]}),
    ));
    assert_eq!(c[2], "Init:0/2");
    // Failed init container.
    let c = cells(pod(
        init.clone(),
        json!({"phase": "Pending", "initContainerStatuses": [{"name": "i1", "state": {"terminated": {"exitCode": 1}}}]}),
    ));
    assert_eq!(c[2], "Init:ExitCode:1");
    let c = cells(pod(
        init.clone(),
        json!({"phase": "Pending", "initContainerStatuses": [{"name": "i1", "state": {"terminated": {"exitCode": 1, "reason": "Error"}}}]}),
    ));
    assert_eq!(c[2], "Init:Error");
    // Waiting with a real reason.
    let c = cells(pod(
        init,
        json!({"phase": "Pending", "initContainerStatuses": [{"name": "i1", "state": {"waiting": {"reason": "CrashLoopBackOff"}}}]}),
    ));
    assert_eq!(c[2], "Init:CrashLoopBackOff");
}

#[test]
fn restartable_init_container_counts_towards_ready_total() {
    let c = cells(pod(
        json!({"initContainers": [{"name": "side", "restartPolicy": "Always"}]}),
        json!({"phase": "Running",
            "initContainerStatuses": [{"name": "side", "ready": true, "started": true, "restartCount": 1, "state": {"running": {}}}],
            "containerStatuses": [{"name": "c", "ready": true, "state": {"running": {}}}]}),
    ));
    assert_eq!(c[1], "2/2");
    assert_eq!(c[3], "1");
}

#[test]
fn completed_is_overridden_while_a_container_still_runs() {
    let statuses = json!([
        {"name": "a", "state": {"terminated": {"reason": "Completed"}}},
        {"name": "b", "ready": true, "state": {"running": {}}}
    ]);
    let spec = json!({"containers": [{"name": "a"}, {"name": "b"}]});
    // The last container wins the reason; walk is reversed, so "a" (Completed)
    // is applied last, then the override checks run.
    let ready = cells(pod(
        spec.clone(),
        json!({"phase": "Running", "conditions": [{"type": "Ready", "status": "True"}], "containerStatuses": statuses}),
    ));
    assert_eq!(ready[2], "Running");
    let not_ready = cells(pod(
        spec,
        json!({"phase": "Running", "containerStatuses": statuses}),
    ));
    assert_eq!(not_ready[2], "NotReady");
}

#[test]
fn terminating_unknown_and_scheduling_gated() {
    let mut p = pod(json!({}), json!({"phase": "Running"}));
    p["metadata"]["deletionTimestamp"] = json!("2026-01-01T00:00:00Z");
    assert_eq!(cells(p.clone())[2], "Terminating");
    p["status"]["reason"] = json!("NodeLost");
    assert_eq!(cells(p)[2], "Unknown");

    let c = cells(pod(
        json!({}),
        json!({"phase": "Pending", "conditions": [{"type": "PodScheduled", "status": "False", "reason": "SchedulingGated"}]}),
    ));
    assert_eq!(c[2], "SchedulingGated");

    // A terminal pod being deleted keeps its phase.
    let mut done = pod(json!({}), json!({"phase": "Succeeded"}));
    done["metadata"]["deletionTimestamp"] = json!("2026-01-01T00:00:00Z");
    assert_eq!(cells(done)[2], "Succeeded");
}

#[test]
fn readiness_gates_and_ips() {
    let c = cells(pod(
        json!({"readinessGates": [{"conditionType": "a"}, {"conditionType": "b"}], "nodeName": "n"}),
        json!({"phase": "Running", "podIPs": [{"ip": "10.1.1.1"}], "podIP": "10.9.9.9",
            "conditions": [{"type": "a", "status": "True"}, {"type": "b", "status": "False"}]}),
    ));
    assert_eq!(
        (c[5].as_str(), c[6].as_str(), c[8].as_str()),
        ("10.1.1.1", "n", "1/2")
    );
}

#[test]
fn ip_comes_from_pod_ips_only() {
    // No podIPs entry: `<none>`, even when the legacy podIP is set.
    let c = cells(pod(
        json!({}),
        json!({"phase": "Running", "podIP": "10.9.9.9"}),
    ));
    assert_eq!(c[5], "<none>");
}

#[test]
fn terminal_pods_carry_a_completed_row_condition() {
    use kubernetes_rs_middleware::table::kinded_table;
    let mk = |phase: &str| json!({"metadata": {"name": "p"}, "spec": {"containers": [{"name": "c"}]}, "status": {"phase": phase}});
    let t = kinded_table(
        "Pod",
        vec![mk("Succeeded"), mk("Failed"), mk("Running")],
        None,
    );
    let c = |i: usize| t.rows[i].conditions.clone();
    assert_eq!(
        c(0).unwrap()[0],
        json!({"type": "Completed", "status": "True", "reason": "Succeeded", "message": "The pod has completed successfully."})
    );
    assert_eq!(c(1).unwrap()[0]["reason"], "Failed");
    assert_eq!(c(1).unwrap()[0]["message"], "The pod failed.");
    assert!(c(2).is_none());
    // `conditions` is omitted from the wire form when unset.
    assert!(serde_json::to_value(&t.rows[2])
        .unwrap()
        .get("conditions")
        .is_none());
}

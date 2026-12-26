//! Extenders in the scheduling cycle: `findNodesThatPassExtenders` and the
//! extender part of `prioritizeNodes` (pkg/scheduler/schedule_one.go), driven
//! like pkg/scheduler/extender_test.go `TestSchedulerWithExtenders` with a
//! fake extender served over HTTP.

use std::collections::HashMap;
use std::sync::Arc;

use kubernetes_rs_common::resources::{Node, Pod};
use kubernetes_rs_scheduler::diagnosis::Diagnosis;
use kubernetes_rs_scheduler::extender::{ExtenderConfig, HttpExtender};
use kubernetes_rs_scheduler::fwk::Code;
use kubernetes_rs_scheduler::scheduler::Scheduler;
use kubernetes_rs_storage::MemoryStorage;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Serve `verb -> (status, body)` forever on a local port; unknown verbs 404.
async fn serve(routes: Vec<(&'static str, u16, String)>) -> String {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (mut s, _) = l.accept().await.unwrap();
            let routes = routes.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 1 << 20];
                let n = s.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                let path = req.split_whitespace().nth(1).unwrap_or("").to_string();
                let (code, body) = routes
                    .iter()
                    .find(|(v, _, _)| path.ends_with(&format!("/{v}")))
                    .map(|(_, c, b)| (*c, b.clone()))
                    .unwrap_or((404, String::new()));
                let resp = format!(
                    "HTTP/1.1 {code} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = s.write_all(resp.as_bytes()).await;
            });
        }
    });
    format!("http://{addr}")
}

fn node(name: &str) -> Node {
    serde_json::from_value(serde_json::json!({
        "metadata": {"name": name, "labels": {
            "kubernetes.io/hostname": name, "kubernetes.io/os": "linux", "kubernetes.io/arch": "amd64"}},
        "status": {
            "conditions": [{"type": "Ready", "status": "True"}],
            "capacity": {"cpu": "4", "memory": "8Gi", "pods": "110"},
            "allocatable": {"cpu": "4", "memory": "8Gi", "pods": "110"}
        }
    }))
    .unwrap()
}

fn pod() -> Pod {
    serde_json::from_value(serde_json::json!({
        "metadata": {"name": "p", "namespace": "default", "uid": "u1"},
        "spec": {"containers": [{"name": "c", "image": "i"}]}
    }))
    .unwrap()
}

fn scheduler(exts: Vec<ExtenderConfig>) -> Scheduler<MemoryStorage> {
    Scheduler::new_with_name(
        Arc::new(MemoryStorage::new()),
        1,
        "default-scheduler".into(),
    )
    .with_extenders(
        exts.iter()
            .map(|c| Arc::new(HttpExtender::new(c).unwrap()))
            .collect(),
    )
}

async fn pick(s: &Scheduler<MemoryStorage>, diag: &mut Diagnosis) -> Option<String> {
    let nodes = vec![node("n1"), node("n2")];
    s.select_node_inner(&pod(), &nodes, &[], &HashMap::new(), diag)
        .await
        .map(|n| n.0.metadata.name)
}

fn cfg(url: &str) -> ExtenderConfig {
    ExtenderConfig {
        url_prefix: url.to_string(),
        node_cache_capable: true,
        ..Default::default()
    }
}

#[tokio::test]
async fn extender_cycle_filter_removes_nodes_and_records_status() {
    let url = serve(vec![(
        "filter",
        200,
        r#"{"NodeNames":["n2"],"FailedNodes":{"n1":"extender says no"}}"#.into(),
    )])
    .await;
    let s = scheduler(vec![ExtenderConfig {
        filter_verb: "filter".into(),
        ..cfg(&url)
    }]);
    let mut diag = Diagnosis::default();
    assert_eq!(pick(&s, &mut diag).await.as_deref(), Some("n2"));
    assert_eq!(diag.node_code("n1"), Code::Unschedulable);
    assert!(diag.unschedulable_plugins.contains("Extender"));
}

#[tokio::test]
async fn extender_cycle_filter_failed_and_unresolvable_takes_precedence() {
    let url = serve(vec![(
        "filter",
        200,
        r#"{"NodeNames":[],"FailedNodes":{"n1":"a","n2":"b"},"FailedAndUnresolvableNodes":{"n1":"c"}}"#.into(),
    )])
    .await;
    let s = scheduler(vec![ExtenderConfig {
        filter_verb: "filter".into(),
        ..cfg(&url)
    }]);
    let mut diag = Diagnosis::default();
    assert_eq!(pick(&s, &mut diag).await, None);
    assert_eq!(diag.node_code("n1"), Code::UnschedulableAndUnresolvable);
    assert_eq!(diag.node_code("n2"), Code::Unschedulable);
    assert!(diag.scheduling_error.is_none());
}

#[tokio::test]
async fn extender_cycle_filter_error_is_scheduling_error_unless_ignorable() {
    let url = serve(vec![("filter", 500, String::new())]).await;
    let c = ExtenderConfig {
        filter_verb: "filter".into(),
        ..cfg(&url)
    };
    let mut diag = Diagnosis::default();
    assert_eq!(pick(&scheduler(vec![c.clone()]), &mut diag).await, None);
    assert!(diag.scheduling_error.is_some());

    let mut diag = Diagnosis::default();
    let ignorable = ExtenderConfig {
        ignorable: true,
        ..c
    };
    assert!(pick(&scheduler(vec![ignorable]), &mut diag).await.is_some());
    assert!(diag.scheduling_error.is_none());
}

#[tokio::test]
async fn extender_cycle_prioritize_decides_between_equal_nodes() {
    for (best, scores) in [
        (
            "n1",
            r#"[{"Host":"n1","Score":10},{"Host":"n2","Score":1}]"#,
        ),
        (
            "n2",
            r#"[{"Host":"n1","Score":1},{"Host":"n2","Score":10}]"#,
        ),
    ] {
        let url = serve(vec![("prioritize", 200, scores.into())]).await;
        let s = scheduler(vec![ExtenderConfig {
            prioritize_verb: "prioritize".into(),
            weight: 1,
            ..cfg(&url)
        }]);
        let mut diag = Diagnosis::default();
        assert_eq!(pick(&s, &mut diag).await.as_deref(), Some(best));
    }
}

#[tokio::test]
async fn extender_cycle_prioritize_error_gives_no_score_but_schedules() {
    let url = serve(vec![("prioritize", 500, String::new())]).await;
    let s = scheduler(vec![ExtenderConfig {
        prioritize_verb: "prioritize".into(),
        weight: 1,
        ..cfg(&url)
    }]);
    let mut diag = Diagnosis::default();
    assert!(pick(&s, &mut diag).await.is_some());
    assert!(diag.scheduling_error.is_none());
}

#[tokio::test]
async fn extender_cycle_uninterested_extender_is_skipped() {
    // managedResources set and the pod requests none of them.
    let url = serve(vec![("filter", 500, String::new())]).await;
    let s = scheduler(vec![ExtenderConfig {
        filter_verb: "filter".into(),
        managed_resources: vec![kubernetes_rs_scheduler::extender::ExtenderManagedResource {
            name: "example.com/foo".into(),
            ignored_by_scheduler: false,
        }],
        ..cfg(&url)
    }]);
    let mut diag = Diagnosis::default();
    assert!(pick(&s, &mut diag).await.is_some());
}

#[tokio::test]
async fn extender_binding_first_interested_binder_binds() {
    // schedule_one.go extendersBinding: no binder -> not bound; binder ->
    // bound with its reply error.
    let url = serve(vec![("bind", 200, r#"{"error":""}"#.into())]).await;
    let s = scheduler(vec![cfg(&url)]);
    assert!(s.extenders_binding(&pod(), "n1").await.is_none());

    let mut c = cfg(&url);
    c.bind_verb = "bind".into();
    let s = scheduler(vec![c]);
    assert!(s.extenders_binding(&pod(), "n1").await.unwrap().is_ok());

    let url = serve(vec![("bind", 200, r#"{"error":"nope"}"#.into())]).await;
    let mut c = cfg(&url);
    c.bind_verb = "bind".into();
    let s = scheduler(vec![c]);
    let err = s
        .extenders_binding(&pod(), "n1")
        .await
        .unwrap()
        .unwrap_err();
    assert!(err.to_string().contains("nope"));
}

/// `err != nil && extender.IsIgnorable()` skips the extender and the loop
/// continues (schedule_one.go:1001-1004): a failing ignorable binder is not
/// bound, and a later binder still binds; a failing non-ignorable one stops.
#[tokio::test]
async fn extender_binding_skips_ignorable_binder_errors() {
    let bad = serve(vec![("bind", 200, r#"{"error":"nope"}"#.into())]).await;
    let good = serve(vec![("bind", 200, r#"{"error":""}"#.into())]).await;

    let mut ignorable = cfg(&bad);
    ignorable.bind_verb = "bind".into();
    ignorable.ignorable = true;
    // Only the ignorable binder, failing: nothing claimed the binding.
    let s = scheduler(vec![ignorable.clone()]);
    assert!(s.extenders_binding(&pod(), "n1").await.is_none());

    // Ignorable failure followed by a healthy binder: the second binds.
    let mut second = cfg(&good);
    second.bind_verb = "bind".into();
    let s = scheduler(vec![ignorable, second]);
    assert!(s.extenders_binding(&pod(), "n1").await.unwrap().is_ok());

    // A non-ignorable failure is returned, not skipped.
    let mut hard = cfg(&bad);
    hard.bind_verb = "bind".into();
    let mut later = cfg(&good);
    later.bind_verb = "bind".into();
    let s = scheduler(vec![hard, later]);
    assert!(s
        .extenders_binding(&pod(), "n1")
        .await
        .unwrap()
        .unwrap_err()
        .to_string()
        .contains("nope"));
}

// preemption.go callExtenders: the extender narrows candidates; an extender
// without preemptVerb is skipped; a node without victims is an error unless
// the extender is ignorable.
#[tokio::test]
async fn extender_preemption_narrows_candidates() {
    use kubernetes_rs_scheduler::advanced::PreemptionCandidate;
    let victim = |name: &str, uid: &str, node: &str| -> Pod {
        serde_json::from_value(serde_json::json!({
            "metadata": {"name": name, "namespace": "default", "uid": uid},
            "spec": {"nodeName": node, "containers": [{"name": "c", "image": "i"}]}
        }))
        .unwrap()
    };
    let nodes = vec![node("n1"), node("n2")];
    let all = vec![victim("v1", "v1", "n1"), victim("v2", "v2", "n2")];
    let cands = || {
        vec![
            PreemptionCandidate {
                node_name: "n1".into(),
                victims: vec![all[0].clone()],
                num_pdb_violations: 0,
            },
            PreemptionCandidate {
                node_name: "n2".into(),
                victims: vec![all[1].clone()],
                num_pdb_violations: 0,
            },
        ]
    };
    // No preemptVerb: candidates unchanged.
    let url = serve(vec![]).await;
    let s = scheduler(vec![cfg(&url)]);
    let got = s
        .call_extenders_for_preemption(&pod(), cands(), &nodes, &all)
        .await
        .unwrap();
    assert_eq!(got.len(), 2);

    // Extender keeps only n2.
    let body = r#"{"NodeNameToMetaVictims":{"n2":{"Pods":[{"UID":"v2"}],"NumPDBViolations":1}}}"#;
    let url = serve(vec![("preempt", 200, body.into())]).await;
    let mut c = cfg(&url);
    c.preempt_verb = "preempt".into();
    let s = scheduler(vec![c.clone()]);
    let got = s
        .call_extenders_for_preemption(&pod(), cands(), &nodes, &all)
        .await
        .unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].node_name, "n2");
    assert_eq!(got[0].num_pdb_violations, 1);

    // Error from a non-ignorable extender fails; ignorable keeps candidates.
    let url = serve(vec![("preempt", 500, String::new())]).await;
    let mut c = cfg(&url);
    c.preempt_verb = "preempt".into();
    let s = scheduler(vec![c.clone()]);
    assert!(s
        .call_extenders_for_preemption(&pod(), cands(), &nodes, &all)
        .await
        .is_err());
    c.ignorable = true;
    let s = scheduler(vec![c]);
    let got = s
        .call_extenders_for_preemption(&pod(), cands(), &nodes, &all)
        .await
        .unwrap();
    assert_eq!(got.len(), 2);

    // A node returned without victims (preemption.go:405-415): an error from
    // a non-ignorable extender; dropped from the result by an ignorable one,
    // which can leave no candidate at all.
    let body = r#"{"NodeNameToMetaVictims":{"n1":{"Pods":[{"UID":"v1"}],"NumPDBViolations":0},"n2":{"Pods":[],"NumPDBViolations":0}}}"#;
    let url = serve(vec![("preempt", 200, body.into())]).await;
    let mut c = cfg(&url);
    c.preempt_verb = "preempt".into();
    let s = scheduler(vec![c.clone()]);
    let err = s
        .call_extenders_for_preemption(&pod(), cands(), &nodes, &all)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("expected at least one victim"));
    let url = serve(vec![("preempt", 200, body.into())]).await;
    c.url_prefix = url;
    c.ignorable = true;
    let s = scheduler(vec![c.clone()]);
    let got = s
        .call_extenders_for_preemption(&pod(), cands(), &nodes, &all)
        .await
        .unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].node_name, "n1");

    // Every node eliminated: an empty list (the caller then keeps the
    // nomination, as `Preempt` returns a nil result, preemption.go:321-325).
    let body = r#"{"NodeNameToMetaVictims":{}}"#;
    let url = serve(vec![("preempt", 200, body.into())]).await;
    c.url_prefix = url;
    c.ignorable = false;
    let s = scheduler(vec![c]);
    let got = s
        .call_extenders_for_preemption(&pod(), cands(), &nodes, &all)
        .await
        .unwrap();
    assert!(got.is_empty());
}

// ---- PostFilter (`Evaluator.Preempt`, preemption.go:268-342) with extenders ----

use kubernetes_rs_scheduler::scheduler::PostFilterOutcome;
use std::sync::Mutex;

/// Like [`serve`], but records each request body.
async fn serve_recording(
    routes: Vec<(&'static str, u16, String)>,
) -> (String, Arc<Mutex<Vec<String>>>) {
    let seen: Arc<Mutex<Vec<String>>> = Arc::default();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let seen2 = seen.clone();
    tokio::spawn(async move {
        loop {
            let (mut s, _) = l.accept().await.unwrap();
            let routes = routes.clone();
            let seen = seen2.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 1 << 20];
                let n = s.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                let path = req.split_whitespace().nth(1).unwrap_or("").to_string();
                seen.lock().unwrap().push(req.clone());
                let (code, body) = routes
                    .iter()
                    .find(|(v, _, _)| path.ends_with(&format!("/{v}")))
                    .map(|(_, c, b)| (*c, b.clone()))
                    .unwrap_or((404, String::new()));
                let resp = format!(
                    "HTTP/1.1 {code} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = s.write_all(resp.as_bytes()).await;
            });
        }
    });
    (format!("http://{addr}"), seen)
}

/// Two full nodes, each held by one low-priority pod, and a high-priority
/// pod that needs a whole node: every node is a preemption candidate.
fn preemption_fixture(victim_priority: i32) -> (Pod, Vec<Node>, Vec<Pod>) {
    let running = |name: &str, node: &str| -> Pod {
        serde_json::from_value(serde_json::json!({
            "metadata": {"name": name, "namespace": "default", "uid": name},
            "spec": {"nodeName": node, "priority": victim_priority,
                "containers": [{"name": "c", "image": "i",
                    "resources": {"requests": {"cpu": "4"}}}]},
            "status": {"phase": "Running"}
        }))
        .unwrap()
    };
    let preemptor: Pod = serde_json::from_value(serde_json::json!({
        "metadata": {"name": "hi", "namespace": "default", "uid": "hi"},
        "spec": {"priority": 1000,
            "containers": [{"name": "c", "image": "i",
                "resources": {"requests": {"cpu": "4"}}}]}
    }))
    .unwrap();
    (
        preemptor,
        vec![node("n1"), node("n2")],
        vec![running("v1", "n1"), running("v2", "n2")],
    )
}

async fn post_filter(s: &Scheduler<MemoryStorage>, victim_priority: i32) -> PostFilterOutcome {
    let (p, nodes, pods) = preemption_fixture(victim_priority);
    // Both nodes failed Fit with Unschedulable, so removing pods may help.
    let mut diag = Diagnosis::default();
    for n in ["n1", "n2"] {
        diag.set_node_code(n, Code::Unschedulable);
    }
    s.post_filter(&p, &nodes, &pods, &HashMap::new(), &[], &diag)
        .await
}

fn preempt_cfg(url: &str) -> ExtenderConfig {
    ExtenderConfig {
        preempt_verb: "preempt".into(),
        ..cfg(url)
    }
}

#[tokio::test]
async fn post_filter_extender_narrows_the_chosen_node() {
    let body = r#"{"NodeNameToMetaVictims":{"n2":{"Pods":[{"UID":"v2"}],"NumPDBViolations":0}}}"#;
    let url = serve(vec![("preempt", 200, body.into())]).await;
    let s = scheduler(vec![preempt_cfg(&url)]);
    match post_filter(&s, 0).await {
        PostFilterOutcome::Preempt(n, v) => {
            assert_eq!(n, "n2");
            assert_eq!(v.len(), 1);
            assert_eq!(v[0].metadata.name, "v2");
        }
        o => panic!("{o:?}"),
    }
}

#[tokio::test]
async fn post_filter_extender_failure_keeps_the_nomination() {
    // `callExtenders` error: Preempt returns an Error status and a nil
    // result (preemption.go:316-319): `Wait`, not `ClearNomination`.
    let url = serve(vec![("preempt", 500, String::new())]).await;
    let s = scheduler(vec![preempt_cfg(&url)]);
    let o = post_filter(&s, 0).await;
    assert!(matches!(o, PostFilterOutcome::Wait), "{o:?}");
    // RunPostFilterPlugins reports the plugin's Error status
    // (framework.go:1103-1109).
    let errors = kubernetes_rs_scheduler::metrics::metrics()
        .framework_extension_point_duration
        .with_label_values(&["PostFilter", "Error", "default-scheduler"])
        .get_sample_count();
    assert!(errors > 0, "PostFilter was not observed as Error");
    // An ignorable failure is skipped: preemption proceeds.
    let mut c = preempt_cfg(&url);
    c.ignorable = true;
    let s = scheduler(vec![c]);
    assert!(matches!(
        post_filter(&s, 0).await,
        PostFilterOutcome::Preempt(..)
    ));
}

#[tokio::test]
async fn post_filter_extender_eliminating_every_candidate_keeps_the_nomination() {
    // SelectCandidate on an empty list is nil: "no candidate node for
    // preemption", nil result (preemption.go:321-325).
    let url = serve(vec![(
        "preempt",
        200,
        r#"{"NodeNameToMetaVictims":{}}"#.into(),
    )])
    .await;
    let s = scheduler(vec![preempt_cfg(&url)]);
    let o = post_filter(&s, 0).await;
    assert!(matches!(o, PostFilterOutcome::Wait), "{o:?}");
}

#[tokio::test]
async fn post_filter_without_candidates_clears_the_nomination() {
    // Victims that outrank the preemptor: findCandidates is empty, so
    // `NewPostFilterResultWithNominatedNode("")` (preemption.go:299-313) and
    // the extender is never called.
    let (url, seen) = serve_recording(vec![("preempt", 500, String::new())]).await;
    let s = scheduler(vec![preempt_cfg(&url)]);
    assert!(matches!(
        post_filter(&s, 2000).await,
        PostFilterOutcome::ClearNomination
    ));
    assert!(
        seen.lock().unwrap().is_empty(),
        "extender must not be called"
    );
}

#[tokio::test]
async fn post_filter_extenders_run_in_order_on_the_narrowed_map() {
    // callExtenders replaces victimsMap with each extender's result
    // (preemption.go:409-411): the second extender only sees n2.
    let first = r#"{"NodeNameToMetaVictims":{"n2":{"Pods":[{"UID":"v2"}],"NumPDBViolations":0}}}"#;
    let (u1, seen1) = serve_recording(vec![("preempt", 200, first.into())]).await;
    let (u2, seen2) = serve_recording(vec![("preempt", 200, first.into())]).await;
    let s = scheduler(vec![preempt_cfg(&u1), preempt_cfg(&u2)]);
    assert!(matches!(
        post_filter(&s, 0).await,
        PostFilterOutcome::Preempt(ref n, _) if n == "n2"
    ));
    let one = seen1.lock().unwrap().join("\n");
    let two = seen2.lock().unwrap().join("\n");
    assert!(one.contains("\"n1\"") && one.contains("\"n2\""), "{one}");
    assert!(two.contains("\"n2\"") && !two.contains("\"n1\""), "{two}");
}

#[tokio::test]
async fn post_filter_skips_an_uninterested_extender() {
    // IsInterested (extender.go:419): the pod requests only cpu,
    // the extender manages example.com/bar.
    let (url, seen) = serve_recording(vec![("preempt", 500, String::new())]).await;
    let mut c = preempt_cfg(&url);
    c.managed_resources = vec![kubernetes_rs_scheduler::extender::ExtenderManagedResource {
        name: "example.com/bar".into(),
        ..Default::default()
    }];
    let s = scheduler(vec![c]);
    assert!(matches!(
        post_filter(&s, 0).await,
        PostFilterOutcome::Preempt(..)
    ));
    assert!(seen.lock().unwrap().is_empty());
}

/// `metrics.Goroutines{operation="prioritizing_extender"}` counts the
/// extender calls in flight (schedule_one.go, `prioritizeNodes`).
#[tokio::test]
async fn extender_cycle_prioritize_counts_the_goroutine_in_flight() {
    let gauge = kubernetes_rs_scheduler::metrics::metrics()
        .goroutines
        .with_label_values(&["prioritizing_extender"]);
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    let in_flight = Arc::new(std::sync::Mutex::new(None));
    let (seen, during) = (Arc::clone(&in_flight), gauge.clone());
    tokio::spawn(async move {
        let (mut s, _) = l.accept().await.unwrap();
        let mut buf = vec![0u8; 1 << 20];
        let _ = s.read(&mut buf).await;
        *seen.lock().unwrap() = Some(during.get());
        let body = "[]";
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = s.write_all(resp.as_bytes()).await;
    });
    let s = scheduler(vec![ExtenderConfig {
        prioritize_verb: "prioritize".into(),
        weight: 1,
        ..cfg(&url)
    }]);
    assert!(pick(&s, &mut Diagnosis::default()).await.is_some());
    assert_eq!(*in_flight.lock().unwrap(), Some(1.0));
    assert_eq!(gauge.get(), 0.0);
}

/// Upstream decrements in a `defer` (schedule_one.go, `prioritizeNodes`), so a
/// dropped scheduling cycle must not leave the gauge raised.
#[tokio::test]
async fn extender_cycle_prioritize_goroutine_gauge_survives_cancellation() {
    let gauge = kubernetes_rs_scheduler::metrics::metrics()
        .goroutines
        .with_label_values(&["prioritizing_extender"]);
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    let s = scheduler(vec![ExtenderConfig {
        prioritize_verb: "prioritize".into(),
        weight: 1,
        ..cfg(&url)
    }]);
    let mut diagnosis = Diagnosis::default();
    // Boxed, so that `drop` below drops the future itself.
    let mut cycle = Box::pin(pick(&s, &mut diagnosis));
    // The extender accepts the request and never answers.
    let _connection = tokio::select! {
        _ = &mut cycle => panic!("the extender never answers"),
        connection = async {
            let (mut s, _) = l.accept().await.unwrap();
            let _ = s.read(&mut vec![0u8; 1 << 20]).await;
            s
        } => connection,
    };
    assert_eq!(gauge.get(), 1.0);
    drop(cycle);
    assert_eq!(gauge.get(), 0.0);
}

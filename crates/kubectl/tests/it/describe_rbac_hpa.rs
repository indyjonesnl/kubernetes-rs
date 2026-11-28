//! describeHorizontalPodAutoscaler{V2,V1}, describePodDisruptionBudgetV1 and
//! the Role / RoleBinding describers with the util/rbac helpers.
use chrono::Utc;
use kubernetes_rs_kubectl::commands::describe::rbac_hpa::*;
use serde_json::json;

// Sort key is the generated PolicyRule.String(), which leads with Verbs, so
// `[get list watch]` < `[get list]` < `[get]` (' ' sorts before ']').
#[test]
fn describe_rbac_hpa_role_compacts_and_sorts() {
    let role = json!({
        "metadata": {"name": "r"},
        "rules": [
            {"apiGroups": [""], "resources": ["pods", "pods/log"], "verbs": ["get", "list"]},
            {"apiGroups": [""], "resources": ["pods"], "verbs": ["watch"]},
            {"apiGroups": ["apps"], "resources": ["deployments"], "verbs": ["get"], "resourceNames": ["a", "b"]},
            {"nonResourceURLs": ["/healthz", "/version"], "verbs": ["get"]}
        ]
    });
    let want = "Name:         r\nLabels:       <none>\nAnnotations:  <none>\nPolicyRule:\n  Resources         Non-Resource URLs  Resource Names  Verbs\n  ---------         -----------------  --------------  -----\n  pods              []                 []              [get list watch]\n  pods/log          []                 []              [get list]\n                    [/healthz]         []              [get]\n                    [/version]         []              [get]\n  deployments.apps  []                 [a]             [get]\n  deployments.apps  []                 [b]             [get]\n";
    assert_eq!(describe_role(&role), want);
    assert_eq!(describe_cluster_role(&role), want);
}

#[test]
fn describe_rbac_hpa_combine_resource_group() {
    let s = |v: &[&str]| v.iter().map(|x| x.to_string()).collect::<Vec<_>>();
    assert_eq!(combine_resource_group(&[], &s(&["apps"])), "");
    assert_eq!(combine_resource_group(&s(&["pods"]), &s(&[""])), "pods");
    assert_eq!(
        combine_resource_group(&s(&["deployments/scale"]), &s(&["apps"])),
        "deployments.apps/scale"
    );
}

#[test]
fn describe_rbac_hpa_breakdown_and_compact() {
    let rule = PolicyRule {
        verbs: vec!["get".into(), "list".into()],
        api_groups: vec!["".into()],
        resources: vec!["pods".into(), "nodes".into()],
        ..Default::default()
    };
    let parts = breakdown_rule(&rule);
    assert_eq!(parts.len(), 4);
    assert!(parts
        .iter()
        .all(|p| p.verbs.len() == 1 && p.resources.len() == 1));
    let compact = compact_rules(&parts);
    assert_eq!(compact.len(), 2);
    assert!(compact.iter().all(|p| p.verbs == ["get", "list"]));
}

#[test]
fn describe_rbac_hpa_role_binding() {
    let b = json!({
        "metadata": {"name": "rb", "labels": {"a": "b"}},
        "roleRef": {"kind": "Role", "name": "r"},
        "subjects": [{"kind": "ServiceAccount", "name": "sa", "namespace": "ns"}, {"kind": "User", "name": "bob"}]
    });
    let want = "Name:         rb\nLabels:       a=b\nAnnotations:  <none>\nRole:\n  Kind:  Role\n  Name:  r\nSubjects:\n  Kind            Name  Namespace\n  ----            ----  ---------\n  ServiceAccount  sa    ns\n  User            bob   \n";
    assert_eq!(describe_role_binding(&b), want);
    assert_eq!(describe_cluster_role_binding(&b), want);
}

fn hpa(spec: serde_json::Value, status: serde_json::Value) -> serde_json::Value {
    json!({"metadata": {"name": "bar", "namespace": "foo", "creationTimestamp": "2017-06-05T04:45:56Z"},
           "spec": spec, "status": status})
}

#[test]
fn describe_rbac_hpa_min_replicas_unset() {
    let h = hpa(
        json!({"scaleTargetRef": {"kind": "ReplicationController", "name": "some-rc"}, "maxReplicas": 10}),
        json!({"currentReplicas": 4, "desiredReplicas": 5}),
    );
    let want = "Name:                                                  bar\nNamespace:                                             foo\nLabels:                                                <none>\nAnnotations:                                           <none>\nCreationTimestamp:                                     Mon, 05 Jun 2017 04:45:56 +0000\nReference:                                             ReplicationController/some-rc\nMetrics:                                               ( current / target )\nMin replicas:                                          <unset>\nMax replicas:                                          10\nReplicationController pods:                            4 current / 5 desired\nEvents:                                                <none>\n";
    // Column width is set by the longest key, so check structure by lines.
    let out = describe_horizontal_pod_autoscaler(&h, Some(&[]), Utc::now());
    let norm = |s: &str| {
        s.lines()
            .map(|l| l.split_whitespace().collect::<Vec<_>>().join(" "))
            .collect::<Vec<_>>()
            .join("\n")
    };
    assert_eq!(norm(&out), norm(want), "{out}");
}

#[test]
fn describe_rbac_hpa_metrics_all_types() {
    let h = hpa(
        json!({
        "scaleTargetRef": {"kind": "Deployment", "name": "d"}, "minReplicas": 2, "maxReplicas": 10,
        "metrics": [
          {"type": "External", "external": {"metric": {"name": "ext"}, "target": {"type": "AverageValue", "averageValue": "100m"}}},
          {"type": "External", "external": {"metric": {"name": "ext2"}, "target": {"type": "Value", "value": "2"}}},
          {"type": "Pods", "pods": {"metric": {"name": "pm"}, "target": {"type": "AverageValue", "averageValue": "1"}}},
          {"type": "Object", "object": {"metric": {"name": "om"}, "describedObject": {"kind": "Ingress", "name": "ing"}, "target": {"type": "Value", "value": "10k"}}},
          {"type": "Resource", "resource": {"name": "cpu", "target": {"type": "Utilization", "averageUtilization": 80}}},
          {"type": "Resource", "resource": {"name": "memory", "target": {"type": "AverageValue", "averageValue": "1Gi"}}},
          {"type": "ContainerResource", "containerResource": {"name": "cpu", "container": "app", "target": {"type": "Utilization"}}},
          {"type": "Weird"}
        ]}),
        json!({"currentReplicas": 3, "desiredReplicas": 3,
               "currentMetrics": [
                 {"type": "External", "external": {"current": {"averageValue": "250m"}}},
                 {},
                 {"type": "Pods", "pods": {"current": {"averageValue": "500m"}}},
                 {},
                 {"type": "Resource", "resource": {"current": {"averageUtilization": 50, "averageValue": "200m"}}}
               ],
               "conditions": [{"type": "AbleToScale", "status": "True", "reason": "ReadyForNewScale", "message": "ok"}]}),
    );
    let out = describe_horizontal_pod_autoscaler(&h, None, Utc::now());
    let norm = |s: &str| s.split_whitespace().collect::<Vec<_>>().join(" ");
    let n = norm(&out);
    for want in [
        "\"ext\" (target average value): 250m / 100m",
        "\"ext2\" (target value): <unknown> / 2",
        "\"pm\" on pods: 500m / 1",
        "\"om\" on Ingress/ing (target value): <unknown> / 10k",
        "resource cpu on pods (as a percentage of request): 50% (200m) / 80%",
        "resource memory on pods: <unknown> / 1Gi",
        "resource cpu of container \"app\" on pods (as a percentage of request): <unknown> / <auto>",
        "<unknown metric type \"Weird\">",
        "Min replicas: 2 Max replicas: 10 Deployment pods: 3 current / 3 desired",
        "Conditions: Type Status Reason Message ---- ------ ------ ------- AbleToScale True ReadyForNewScale ok",
    ] {
        assert!(n.contains(want), "missing {want:?} in\n{out}");
    }
    assert!(!out.contains("Events:"));
}

#[test]
fn describe_rbac_hpa_behavior() {
    let h = hpa(
        json!({"scaleTargetRef": {"kind": "Deployment", "name": "d"}, "maxReplicas": 5,
               "behavior": {
                 "scaleUp": {"stabilizationWindowSeconds": 30, "policies": [{"type": "Pods", "value": 4, "periodSeconds": 60}]},
                 "scaleDown": {"selectPolicy": "Min", "policies": [{"type": "Percent", "value": 10, "periodSeconds": 15}]}}}),
        json!({}),
    );
    let out = describe_horizontal_pod_autoscaler(&h, None, Utc::now());
    let want = "Behavior:\n  Scale Up:\n    Stabilization Window: 30 seconds\n    Select Policy: Max\n    Policies:\n      - Type: Pods  Value: 4  Period: 60 seconds\n  Scale Down:\n    Select Policy: Min\n    Policies:\n      - Type: Percent  Value: 10  Period: 15 seconds\n";
    assert!(out.contains(want), "{out}");
}

#[test]
fn describe_rbac_hpa_v1() {
    let h = hpa(
        json!({"scaleTargetRef": {"kind": "ReplicationController", "name": "r"}, "minReplicas": 1,
               "maxReplicas": 5, "targetCPUUtilizationPercentage": 80}),
        json!({"currentReplicas": 2, "desiredReplicas": 3}),
    );
    let out = describe_horizontal_pod_autoscaler_v1(&h, None, Utc::now());
    let n = out.split_whitespace().collect::<Vec<_>>().join(" ");
    assert!(
        n.contains("Target CPU utilization: 80% Current CPU utilization: <unknown>% Min replicas: 1 Max replicas: 5 ReplicationController pods: 2 current / 3 desired"),
        "{out}"
    );
}

#[test]
fn describe_rbac_hpa_pod_disruption_budget() {
    let pdb = json!({"metadata": {"name": "pdb1", "namespace": "ns1"},
        "spec": {"minAvailable": 22, "selector": {"matchLabels": {"app": "x"}}},
        "status": {"disruptionsAllowed": 5, "currentHealthy": 6, "desiredHealthy": 7, "expectedPods": 8}});
    let want = "Name:           pdb1\nNamespace:      ns1\nMin available:  22\nSelector:       app=x\nStatus:\n    Allowed disruptions:  5\n    Current:              6\n    Desired:              7\n    Total:                8\nEvents:                   <none>\n";
    assert_eq!(
        describe_pod_disruption_budget(&pdb, Some(&[]), Utc::now()),
        want
    );
    let max = json!({"metadata": {"name": "p"}, "spec": {"maxUnavailable": "30%"}});
    let out = describe_pod_disruption_budget(&max, None, Utc::now());
    assert!(out.contains("Max unavailable:  30%\n"), "{out}");
    assert!(out.contains("Selector:         <unset>\n"), "{out}");
}

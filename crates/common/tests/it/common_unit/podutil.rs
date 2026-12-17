//! `podutil.ContainerShouldRestart` (`pkg/api/v1/pod/util.go`).

use kubernetes_rs_common::podutil::container_should_restart;
use kubernetes_rs_common::resources::PodSpec;

#[test]
fn container_should_restart_follows_rules_then_container_then_pod() {
    let spec: PodSpec = serde_json::from_value(serde_json::json!({
        "restartPolicy": "Never",
        "containers": [{"name": "c", "image": "i"}]
    }))
    .unwrap();
    let mut c = spec.containers[0].clone();
    assert!(!container_should_restart(&c, &spec, 1));
    c.restart_policy = Some("OnFailure".into());
    assert!(container_should_restart(&c, &spec, 1));
    assert!(!container_should_restart(&c, &spec, 0));
    c.restart_policy = Some("Never".into());
    c.restart_policy_rules = serde_json::from_value(serde_json::json!([
        {"action": "Restart", "exitCodes": {"operator": "In", "values": [42]}}
    ]))
    .unwrap();
    assert!(container_should_restart(&c, &spec, 42));
    assert!(!container_should_restart(&c, &spec, 1));
}

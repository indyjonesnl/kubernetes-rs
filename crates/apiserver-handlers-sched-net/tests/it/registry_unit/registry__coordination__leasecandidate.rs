//! Tests for `src/registry/coordination/leasecandidate.rs`, after
//! `pkg/registry/coordination/leasecandidate/strategy.go`.

use kubernetes_rs_apiserver_handlers_sched_net::registry::coordination::leasecandidate::*;
use kubernetes_rs_apiserver_registry::rest::NamespaceScopedStrategy;
use kubernetes_rs_apiserver_registry::rest::RequestContext;
use kubernetes_rs_apiserver_registry::rest::RestCreateStrategy;
use kubernetes_rs_apiserver_registry::rest::RestUpdateStrategy;
use kubernetes_rs_common::resources::LeaseCandidate;

fn lc(lease: &str) -> LeaseCandidate {
    serde_json::from_value(serde_json::json!({
        "apiVersion": "coordination.k8s.io/v1beta1", "kind": "LeaseCandidate",
        "metadata": {"name": "c", "namespace": "default", "resourceVersion": "1"},
        "spec": {"leaseName": lease, "binaryVersion": "1.35.0",
                 "emulationVersion": "1.35.0", "strategy": "OldestEmulationVersion"}
    }))
    .unwrap()
}

fn ctx() -> RequestContext {
    RequestContext::new(Some("default"))
}

#[test]
fn leasecandidate_strategy_flags_match_upstream() {
    assert!(Strategy.namespace_scoped());
    assert!(Strategy.allow_create_on_update());
    assert!(!Strategy.allow_unconditional_update());
}

#[test]
fn leasecandidate_strategy_validates_create_and_update() {
    assert!(Strategy.validate(&ctx(), &lc("l")).is_empty());
    assert!(!Strategy.validate(&ctx(), &lc("")).is_empty());
    assert!(Strategy
        .validate_update(&ctx(), &lc("l"), &lc("l"))
        .is_empty());
    let errs = Strategy.validate_update(&ctx(), &lc("l2"), &lc("l"));
    assert!(errs.iter().any(|e| e.field == "spec.leaseName"), "{errs:?}");
}

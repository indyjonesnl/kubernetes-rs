//! The CEL validator of a custom resource is built once per CRD revision
//! (`customResourceStrategy.celValidator`, built in `NewStrategy`,
//! registry/customresource/strategy.go:77-78, reused by every Create/Update,
//! :217-221, :305-309) and never outlives the schema it was built from.
use kubernetes_rs_api_server::handlers::cel_validation::{
    custom_resource_validator, validate_cr_cel_upstream, CelValidator,
};
use kubernetes_rs_common::resources::{CustomResource, CustomResourceDefinition};
use serde_json::json;
use std::sync::Arc;

fn crd(uid: &str, rv: &str, rules: &[&str]) -> CustomResourceDefinition {
    let validations: Vec<_> = rules.iter().map(|r| json!({"rule": r})).collect();
    serde_json::from_value(json!({
        "apiVersion": "apiextensions.k8s.io/v1",
        "kind": "CustomResourceDefinition",
        "metadata": {"name": "foos.example.com", "uid": uid, "resourceVersion": rv},
        "spec": {
            "group": "example.com",
            "scope": "Namespaced",
            "names": {"plural": "foos", "singular": "foo", "kind": "Foo", "listKind": "FooList"},
            "versions": [{
                "name": "v1", "served": true, "storage": true,
                "schema": {"openAPIV3Schema": {
                    "type": "object",
                    "properties": {"spec": {
                        "type": "object",
                        "properties": {"a": {"type": "integer"}},
                        "x-kubernetes-validations": validations
                    }}
                }}
            }]
        }
    }))
    .unwrap()
}

fn cr(a: i64) -> CustomResource {
    serde_json::from_value(json!({
        "apiVersion": "example.com/v1", "kind": "Foo",
        "metadata": {"name": "x", "namespace": "default"},
        "spec": {"a": a}
    }))
    .unwrap()
}

fn ok(crd: &CustomResourceDefinition, a: i64) -> bool {
    validate_cr_cel_upstream(crd, "v1", &cr(a), None).is_ok()
}

#[test]
fn each_rule_compiles_once_for_many_validations() {
    let c = crd("uid-compile-once", "1", &["self.a > 5", "self.a > 7"]);
    let schema = c.spec.versions[0]
        .schema
        .as_ref()
        .unwrap()
        .open_apiv3_schema
        .as_ref()
        .unwrap();
    let v = CelValidator::new(schema).expect("has rules");
    assert_eq!(v.compilation_count(), 0);
    let obj = serde_json::to_value(cr(1)).unwrap();
    for _ in 0..10 {
        let out = v.validate("", &obj, None, 10_000_000);
        assert_eq!(out.errors.len(), 2, "{:?}", out.errors);
    }
    assert_eq!(v.compilation_count(), 2);
}

#[test]
fn the_validator_is_reused_for_the_same_crd_revision() {
    let c = crd("uid-reuse", "7", &["self.a > 5"]);
    let first = custom_resource_validator(&c, "v1").unwrap();
    assert!(!ok(&c, 1));
    assert!(ok(&c, 9));
    let second = custom_resource_validator(&c, "v1").unwrap();
    assert!(Arc::ptr_eq(&first, &second));
    // Two writes later the one validator has compiled its rule once.
    assert_eq!(first.compilation_count(), 1);
}

#[test]
fn a_crd_update_takes_effect_on_the_next_write() {
    let v1 = crd("uid-update", "1", &["self.a > 5"]);
    assert!(!ok(&v1, 3));
    let first = custom_resource_validator(&v1, "v1").unwrap();
    // Same CRD, new resourceVersion, rule changed.
    let v2 = crd("uid-update", "2", &["self.a > 1"]);
    assert!(ok(&v2, 3), "the updated rule must apply");
    let second = custom_resource_validator(&v2, "v1").unwrap();
    assert!(!Arc::ptr_eq(&first, &second));
    // And back again.
    let v3 = crd("uid-update", "3", &["self.a > 5"]);
    assert!(!ok(&v3, 3));
}

#[test]
fn a_recreated_crd_does_not_see_the_old_validator() {
    let old = crd("uid-recreate-a", "1", &["self.a > 5"]);
    assert!(!ok(&old, 3));
    // Deleted and recreated: a new uid, even at the same resourceVersion.
    let new = crd("uid-recreate-b", "1", &["self.a > 1"]);
    assert!(ok(&new, 3));
    // A recreated CRD that reuses a uid is still told apart by its revision.
    let again = crd("uid-recreate-a", "2", &["self.a > 1"]);
    assert!(ok(&again, 3));
}

#[test]
fn a_crd_that_was_never_stored_is_not_cached() {
    let c = crd("", "", &["self.a > 5"]);
    let a = custom_resource_validator(&c, "v1").unwrap();
    let b = custom_resource_validator(&c, "v1").unwrap();
    assert!(!Arc::ptr_eq(&a, &b));
}

#[test]
fn compile_failures_are_cached_with_the_rest() {
    let c = crd("uid-compile-error", "1", &["self.zzz > 1"]);
    let v = custom_resource_validator(&c, "v1").unwrap();
    for _ in 0..3 {
        let e = validate_cr_cel_upstream(&c, "v1", &cr(1), None)
            .unwrap_err()
            .to_string();
        assert!(e.contains("rule compile error"), "{e}");
    }
    // Nothing failed to compile into an executable program: none was built.
    assert_eq!(v.compilation_count(), 0);
}

#[test]
fn message_expressions_are_built_once_and_evaluated_many_times() {
    let validations = json!([
        {"rule": "self.a > 5", "messageExpression": "'a is ' + string(self.a)"},
        {"rule": "self.a > 7", "message": "plain"},
        {"rule": "self.a > 0", "messageExpression": "'unused ' + string(self.a)"}
    ]);
    let mut c = crd("uid-message-expression", "1", &[]);
    let schema = c.spec.versions[0]
        .schema
        .as_mut()
        .unwrap()
        .open_apiv3_schema
        .as_mut()
        .unwrap();
    schema
        .properties
        .as_mut()
        .unwrap()
        .get_mut("spec")
        .unwrap()
        .x_kubernetes_validations = Some(validations.as_array().unwrap().clone());
    let schema = c.spec.versions[0]
        .schema
        .as_ref()
        .unwrap()
        .open_apiv3_schema
        .as_ref()
        .unwrap();
    let v = CelValidator::new(schema).expect("has rules");
    let obj = serde_json::to_value(cr(1)).unwrap();
    for _ in 0..10 {
        let out = v.validate("", &obj, None, 10_000_000);
        assert_eq!(out.errors.len(), 2, "{:?}", out.errors);
        assert!(out.errors[0].contains("a is 1"), "{:?}", out.errors);
    }
    // Three rules plus the two messageExpressions: five programs, once each,
    // including the rule that passes and the messageExpression never reached.
    assert_eq!(v.compilation_count(), 5);
}

#[test]
fn concurrent_first_requests_compile_each_rule_once() {
    let rules: Vec<String> = (0..8).map(|i| format!("self.a > {}", i)).collect();
    let refs: Vec<&str> = rules.iter().map(String::as_str).collect();
    let c = crd("uid-concurrent", "1", &refs);
    let schema = c.spec.versions[0]
        .schema
        .as_ref()
        .unwrap()
        .open_apiv3_schema
        .as_ref()
        .unwrap();
    let v = Arc::new(CelValidator::new(schema).expect("has rules"));
    let obj = Arc::new(serde_json::to_value(cr(1)).unwrap());
    let gate = Arc::new(std::sync::Barrier::new(16));
    let handles: Vec<_> = (0..16)
        .map(|_| {
            let (v, obj, gate) = (v.clone(), obj.clone(), gate.clone());
            std::thread::spawn(move || {
                gate.wait();
                v.validate("", &obj, None, 10_000_000).errors.len()
            })
        })
        .collect();
    for h in handles {
        // a = 1: rules a > 1 .. a > 7 fail.
        assert_eq!(h.join().unwrap(), 7);
    }
    assert_eq!(v.compilation_count(), 8);
}

// ---------------------------------------------------------------------------
// End to end: the handlers load the CRD per request, so a stored CRD update or
// a delete and recreate must reach the next write through the cache.
// ---------------------------------------------------------------------------

use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::Value;

const CRD_URI: &str = "/apis/apiextensions.k8s.io/v1/customresourcedefinitions";
const CR_URI: &str = "/apis/example.com/v1/namespaces/default/celcaches";

fn served_crd(rule: &str) -> Value {
    json!({
        "apiVersion": "apiextensions.k8s.io/v1",
        "kind": "CustomResourceDefinition",
        "metadata": {"name": "celcaches.example.com"},
        "spec": {
            "group": "example.com",
            "scope": "Namespaced",
            "names": {"plural": "celcaches", "singular": "celcache",
                      "kind": "CelCache", "listKind": "CelCacheList"},
            "versions": [{
                "name": "v1", "served": true, "storage": true,
                "schema": {"openAPIV3Schema": {
                    "type": "object",
                    "properties": {"spec": {
                        "type": "object",
                        "properties": {"replicas": {"type": "integer"}},
                        "x-kubernetes-validations": [{"rule": rule, "message": "rule"}]
                    }}
                }}
            }]
        }
    })
}

async fn create_cr(router: &TestApiServer, name: &str, replicas: i64) -> u16 {
    let cr = json!({
        "apiVersion": "example.com/v1", "kind": "CelCache",
        "metadata": {"name": name, "namespace": "default"},
        "spec": {"replicas": replicas},
    });
    let (s, body) = router.post(CR_URI, &cr).await;
    if s.is_success() {
        let (d, _) = router.delete(&format!("{CR_URI}/{name}")).await;
        assert!(d.is_success(), "cleanup of {name}");
    }
    let _ = body;
    s.as_u16()
}

#[tokio::test]
async fn crd_update_and_recreate_reach_the_next_custom_resource_write() {
    let router = TestApiServer::new();
    let (s, body) = router.post(CRD_URI, &served_crd("self.replicas > 5")).await;
    assert_eq!(s, 201, "{body}");
    router.wait_crd_established("celcaches.example.com").await;
    assert_eq!(create_cr(&router, "a", 3).await, 422, "rule > 5 rejects 3");
    assert_eq!(create_cr(&router, "b", 9).await, 201);

    // Update the CRD's rule: the next write sees it.
    let uri = format!("{CRD_URI}/celcaches.example.com");
    let (_, mut live) = router.get(&uri).await;
    live["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"]
        ["x-kubernetes-validations"][0]["rule"] = json!("self.replicas > 1");
    let (s, body) = router.put(&uri, &live).await;
    assert!(s.is_success(), "{body}");
    assert_eq!(create_cr(&router, "c", 3).await, 201, "updated rule > 1");
    assert_eq!(
        create_cr(&router, "d", 0).await,
        422,
        "updated rule rejects 0"
    );

    // Delete and recreate with a different rule.
    let (s, _) = router.delete(&uri).await;
    assert!(s.is_success());
    for _ in 0..300 {
        let (s, _) = router.get(&uri).await;
        if s.as_u16() == 404 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let (s, body) = router
        .post(CRD_URI, &served_crd("self.replicas > 100"))
        .await;
    assert_eq!(s, 201, "{body}");
    router.wait_crd_established("celcaches.example.com").await;
    assert_eq!(
        create_cr(&router, "e", 9).await,
        422,
        "recreated rule > 100"
    );
    assert_eq!(create_cr(&router, "f", 101).await, 201);
}

/// The validator's own counter would miss a request path that compiled
/// through the evaluator's program cache, so the process-wide count of
/// executable programs must not move after the first validation either.
/// (nextest runs each test in its own process, so no other test moves it.)
#[test]
fn no_executable_program_is_built_after_the_first_validation() {
    let c = crd("uid-executable-count", "1", &["self.a > 5", "self.a > 7"]);
    let before = kubernetes_rs_cel::cel::executable_compilations();
    assert!(!ok(&c, 1));
    let after_first = kubernetes_rs_cel::cel::executable_compilations();
    assert!(after_first > before, "the rules were compiled");
    for a in 0..10 {
        ok(&c, a);
    }
    assert_eq!(
        kubernetes_rs_cel::cel::executable_compilations(),
        after_first
    );
}

//! `TestMetrics` (`apiextensions-apiserver/pkg/apiserver/validation/
//! metrics_test.go:62`, release-1.35): every custom resource update observes
//! `apiextensions_apiserver_validation_ratcheting_seconds` once.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use kubernetes_rs_apiserver_registry::rest::{RequestContext, RestUpdateStrategy};
use kubernetes_rs_apiserver_registry_apiextensions::customresource::Strategy;
use kubernetes_rs_apiserver_registry_apiextensions::validation_metrics::{self, ValidationMetrics};
use kubernetes_rs_common::resources::{CustomResource, CustomResourceDefinition};
use serde_json::{json, Value};

const NAME: &str = "apiextensions_apiserver_validation_ratcheting_seconds";

/// `fakeMetrics` (metrics_test.go:39-49): records what one strategy observed,
/// which other updates in the process cannot change, and passes it on.
struct FakeMetrics {
    original: Arc<dyn ValidationMetrics>,
    observed: Mutex<Vec<Duration>>,
}

impl ValidationMetrics for FakeMetrics {
    fn observe_ratcheting_time(&self, d: Duration) {
        self.original.observe_ratcheting_time(d);
        self.observed.lock().unwrap().push(d);
    }
}

/// Observations in the registered histogram, shared by the whole process.
fn histogram_count() -> u64 {
    prometheus::default_registry()
        .gather()
        .iter()
        .find(|family| family.name() == NAME)
        .map(|family| family.get_metric()[0].get_histogram().get_sample_count())
        .unwrap_or_default()
}

fn crd(foo_schema: Value) -> Arc<CustomResourceDefinition> {
    Arc::new(
        serde_json::from_value(json!({
            "apiVersion": "apiextensions.k8s.io/v1",
            "kind": "CustomResourceDefinition",
            "metadata": {"name": "foos.example.com"},
            "spec": {
                "group": "example.com",
                "scope": "Namespaced",
                "names": {"plural": "foos", "kind": "Foo"},
                "versions": [{
                    "name": "v1", "served": true, "storage": true,
                    "schema": {"openAPIV3Schema": {
                        "type": "object",
                        "properties": {"foo": foo_schema},
                    }},
                }],
            },
        }))
        .unwrap(),
    )
}

fn foo(value: &str) -> CustomResource {
    serde_json::from_value(json!({
        "apiVersion": "example.com/v1",
        "kind": "Foo",
        "metadata": {"name": "a", "namespace": "default"},
        "foo": value,
    }))
    .unwrap()
}

// Serial with the tests that switch the process-wide feature gates, which
// decide whether an update observes anything.
#[test]
#[serial_test::serial]
fn every_update_observes_the_ratcheting_time() {
    // The four cases of the upstream table: (schema of `foo`, old value,
    // iterations, whether the update is valid).
    let cases = [
        (json!({"type": "string"}), "bar", 5, true),
        (
            json!({"type": "string", "enum": ["barx", "bar"]}),
            "barx",
            3,
            true,
        ),
        (
            json!({"type": "string", "enum": ["incorrect"]}),
            "bar",
            10,
            true,
        ),
        (
            json!({"type": "string", "enum": ["incorrect"]}),
            "barx",
            5,
            false,
        ),
    ];
    for (schema, old, iterations, valid) in cases {
        let fake = Arc::new(FakeMetrics {
            original: validation_metrics::metrics(),
            observed: Mutex::default(),
        });
        let mut strategy = Strategy::new(crd(schema.clone()), "v1");
        strategy.metrics = fake.clone();
        let count = histogram_count();
        for _ in 0..iterations {
            let errs = strategy.validate_update(&RequestContext::new(None), &foo("bar"), &foo(old));
            assert_eq!(errs.is_empty(), valid, "{schema}: {errs:?}");
        }
        let observed = fake.observed.lock().unwrap();
        assert_eq!(observed.len(), iterations, "{schema}");
        assert!(
            observed.iter().sum::<Duration>() > Duration::ZERO,
            "{schema}"
        );
        assert!(histogram_count() - count >= iterations as u64, "{schema}");
    }
}

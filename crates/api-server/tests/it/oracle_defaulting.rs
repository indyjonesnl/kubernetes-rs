//! Differential test against upstream API defaulting. Each case is decoded as
//! the versioned type and run through the real `Scheme.Default` chain by
//! `conformance/oracle/defaulting/oracle.go`; here the same JSON goes through
//! the Rust per-kind `convert_to_internal` (the decode-time defaulting entry
//! points under `registry/`). See `conformance/oracle/defaulting/ORACLE.md`.
//!
//! Comparison is on canonical JSON (see `canon`): nulls, `false`, `""` and
//! `[]` are dropped on both sides, except at the paths the oracle reports as
//! pointer-to-scalar fields (`pointerScalars`), where an explicit zero differs
//! from omitted. `{}` is kept, so a non-nil pointer to an empty struct differs
//! from nil, except at the paths the oracle reports as non-pointer structs
//! (`valueStructs`), which Go always writes.
//!
//! `ORACLE_DUMP=<path>` writes every mismatch instead of failing.

use kubernetes_rs_api_server::registry as r;
use kubernetes_rs_common::feature_gates::{self, Feature};
use kubernetes_rs_common::resources as res;
use serde_json::{json, Map, Value};
use std::collections::HashSet;
use std::path::PathBuf;

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/defaulting")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

/// Drop nulls, `false`, `""` and empty arrays, and `{}` at the `values` paths
/// (post-order). Go `omitempty` drops the zero scalar, Rust may emit it. Inside
/// `status` a numeric `0` is dropped too: Go emits the fields that carry no
/// `omitempty` (`replicas: 0`, `kubeletEndpoint.Port: 0`), which is
/// serialization, not defaulting. Status is otherwise compared, so
/// `status.phase: Pending` and the ResourceList rounding are checked.
fn canon(v: &Value, values: &HashSet<&str>, scalars: &HashSet<&str>) -> Value {
    canon_in(v, &mut Vec::new(), values, scalars)
}

fn canon_in(
    v: &Value,
    path: &mut Vec<String>,
    values: &HashSet<&str>,
    scalars: &HashSet<&str>,
) -> Value {
    let in_status = path.iter().any(|p| p == "status");
    match v {
        Value::Object(m) => {
            let mut out = Map::new();
            for (k, x) in m {
                path.push(k.clone());
                let c = canon_in(x, path, values, scalars);
                let pointer_scalar = !c.is_null() && scalars.contains(path.join(".").as_str());
                let value_struct = c.as_object().is_some_and(Map::is_empty)
                    && values.contains(path.join(".").as_str());
                let zero_number = (in_status || k == "status") && c == json!(0);
                path.pop();
                if pointer_scalar || (!is_empty(&c) && !value_struct && !zero_number) {
                    out.insert(k.clone(), c);
                }
            }
            Value::Object(out)
        }
        Value::Array(a) => Value::Array(
            a.iter()
                .enumerate()
                .map(|(i, x)| {
                    path.push(i.to_string());
                    let c = canon_in(x, path, values, scalars);
                    path.pop();
                    c
                })
                .collect(),
        ),
        o => o.clone(),
    }
}

fn is_empty(v: &Value) -> bool {
    match v {
        Value::Null | Value::Bool(false) => true,
        Value::String(s) => s.is_empty(),
        Value::Array(a) => a.is_empty(),
        _ => false,
    }
}

macro_rules! conv {
    ($obj:expr, $t:ty, $f:expr) => {{
        let mut o: $t = serde_json::from_value($obj.clone()).map_err(|e| e.to_string())?;
        $f(&mut o);
        serde_json::to_value(&o).map_err(|e| e.to_string())
    }};
}

fn rust_default(kind: &str, api: &str, obj: &Value) -> Result<Value, String> {
    match (api, kind) {
        ("v1", "Pod") => conv!(obj, res::Pod, r::core::pod::convert_to_internal),
        ("v1", "Service") => conv!(
            obj,
            res::Service,
            r::core::service::storage::convert_to_internal
        ),
        ("v1", "PersistentVolumeClaim") => conv!(
            obj,
            res::PersistentVolumeClaim,
            r::core::persistentvolumeclaim::convert_to_internal
        ),
        ("v1", "PersistentVolume") => conv!(
            obj,
            res::PersistentVolume,
            r::core::persistentvolume::convert_to_internal
        ),
        ("v1", "ReplicationController") => conv!(
            obj,
            res::ReplicationController,
            r::core::replicationcontroller::convert_to_internal
        ),
        ("v1", "LimitRange") => conv!(
            obj,
            res::LimitRange,
            r::core::limitrange::convert_to_internal
        ),
        ("v1", "ResourceQuota") => conv!(
            obj,
            res::ResourceQuota,
            r::core::resourcequota::convert_to_internal
        ),
        ("v1", "Namespace") => conv!(obj, res::Namespace, r::core::namespace::convert_to_internal),
        ("v1", "Node") => conv!(obj, res::Node, r::core::node::convert_to_internal),
        ("v1", "Endpoints") => conv!(obj, res::Endpoints, r::core::endpoint::convert_to_internal),
        ("v1", "Secret") => conv!(obj, res::Secret, r::core::secret::convert_to_internal),
        ("apps/v1", "Deployment") => conv!(
            obj,
            res::Deployment,
            r::apps::deployment::convert_to_internal
        ),
        ("apps/v1", "ReplicaSet") => conv!(
            obj,
            res::ReplicaSet,
            r::apps::replicaset::convert_to_internal
        ),
        // The upstream oracle only runs `Scheme.Default`; `convert_to_internal`
        // also ports the StatefulSet conversion, so call the defaulter itself.
        ("apps/v1", "StatefulSet") => conv!(
            obj,
            res::StatefulSet,
            kubernetes_rs_apiserver_defaults::defaults::apply_statefulset_defaults
        ),
        ("apps/v1", "DaemonSet") => {
            conv!(obj, res::DaemonSet, r::apps::daemonset::convert_to_internal)
        }
        ("batch/v1", "Job") => conv!(obj, res::Job, r::batch::job::convert_to_internal),
        ("batch/v1", "CronJob") => conv!(obj, res::CronJob, r::batch::cronjob::convert_to_internal),
        ("autoscaling/v2", "HorizontalPodAutoscaler") => conv!(
            obj,
            res::HorizontalPodAutoscaler,
            r::autoscaling::horizontalpodautoscaler::convert_to_internal
        ),
        ("networking.k8s.io/v1", "NetworkPolicy") => conv!(
            obj,
            res::NetworkPolicy,
            r::networking::networkpolicy::convert_to_internal
        ),
        ("storage.k8s.io/v1", "StorageClass") => conv!(
            obj,
            res::StorageClass,
            r::storage::storageclass::convert_to_internal
        ),
        ("storage.k8s.io/v1", "CSIDriver") => conv!(
            obj,
            res::CSIDriver,
            r::storage::csidriver::convert_to_internal
        ),
        ("discovery.k8s.io/v1", "EndpointSlice") => conv!(
            obj,
            res::EndpointSlice,
            r::discovery::endpointslice::convert_to_internal
        ),
        ("v1", "PodTemplate") => conv!(
            obj,
            res::PodTemplate,
            r::core::podtemplate::convert_to_internal
        ),
        ("v1", "Event") => conv!(obj, res::Event, r::core::event::convert_to_internal),
        ("networking.k8s.io/v1", "IngressClass") => conv!(
            obj,
            res::IngressClass,
            r::networking::ingressclass::convert_to_internal
        ),
        // Kinds with no decode-time defaulting upstream and none in Rust.
        ("v1", "ConfigMap" | "ServiceAccount")
        | ("networking.k8s.io/v1", "Ingress")
        | ("policy/v1", "PodDisruptionBudget") => Ok(obj.clone()),
        // No defaulter either, but the typed round trip must add nothing.
        ("apps/v1", "ControllerRevision") => {
            conv!(obj, res::ControllerRevision, |_: &mut _| {})
        }
        ("networking.k8s.io/v1", "ServiceCIDR") => {
            conv!(obj, res::ServiceCIDR, |_: &mut _| {})
        }
        ("networking.k8s.io/v1", "IPAddress") => conv!(obj, res::IPAddress, |_: &mut _| {}),
        _ => Err(format!("no Rust defaulting wired for {api} {kind}")),
    }
}

#[test]
fn defaulting_matches_upstream() {
    let cases = read("cases.json");
    let expected = read("expected.json");
    let mut failures = Vec::new();
    let cases = cases.as_array().unwrap();
    let expected = expected.as_array().unwrap();
    assert_eq!(
        cases.len(),
        expected.len(),
        "oracle case count differs from expected output"
    );
    for (c, e) in cases.iter().zip(expected) {
        let id = c["id"].as_str().unwrap();
        assert_eq!(e["id"], c["id"]);
        let (api, kind) = (
            c["apiVersion"].as_str().unwrap(),
            c["kind"].as_str().unwrap(),
        );
        let paths = |key: &str| -> HashSet<&str> {
            e[key]
                .as_array()
                .into_iter()
                .flatten()
                .map(|p| p.as_str().unwrap())
                .collect()
        };
        let (values, scalars) = (paths("valueStructs"), paths("pointerScalars"));
        let up = canon(&e["object"], &values, &scalars);
        // The gates are process-wide; this is the only test that sets these two.
        let restore: Vec<(Feature, bool)> = c["featureGates"]
            .as_object()
            .into_iter()
            .flatten()
            .map(|(name, on)| {
                let feature = feature_gates::feature_by_name(name).unwrap();
                (feature, feature_gates::set(feature, on.as_bool().unwrap()))
            })
            .collect();
        let rs = match rust_default(kind, api, &c["object"]) {
            Ok(v) => canon(&v, &values, &scalars),
            Err(err) => json!({"error": err}),
        };
        for (feature, previous) in restore {
            feature_gates::set(feature, previous);
        }
        if up == rs {
            continue;
        }
        failures.push(json!({"id": id, "upstream": up, "rust": rs}));
    }
    if let Ok(p) = std::env::var("ORACLE_DUMP") {
        std::fs::write(p, serde_json::to_string_pretty(&failures).unwrap()).unwrap();
        return;
    }
    assert!(
        failures.is_empty(),
        "{} divergences; first: {}",
        failures.len(),
        serde_json::to_string_pretty(&failures[0]).unwrap()
    );
}

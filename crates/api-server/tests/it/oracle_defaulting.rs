//! Differential test against upstream API defaulting. Each case is decoded as
//! the versioned type and run through the real `Scheme.Default` chain by
//! `conformance/oracle/defaulting/oracle.go`; here the same JSON goes through
//! the Rust per-kind `convert_to_internal` (the decode-time defaulting entry
//! points under `registry/`). See `conformance/oracle/defaulting/ORACLE.md`.
//!
//! Comparison is on canonical JSON (see `canon`): nulls, `false`, `""`, `{}`,
//! `[]` are dropped on both sides, so an explicit-empty versus
//! omitted difference is NOT detected here.
//!
//! `ORACLE_DUMP=<path>` writes every mismatch instead of failing.

use kubernetes_rs_api_server::registry as r;
use kubernetes_rs_common::resources as res;
use serde_json::{json, Map, Value};
use std::path::PathBuf;

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/defaulting")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

/// Drop nulls, `false`, `""`, empty objects and empty arrays (post-order).
/// Go `omitempty` drops the zero scalar, Rust may emit it. Inside `status`
/// (a non-pointer struct upstream) a numeric `0` is dropped too: Go emits the
/// fields that carry no `omitempty` (`replicas: 0`, `kubeletEndpoint.Port: 0`),
/// which is serialization, not defaulting. Status is otherwise compared, so
/// `status.phase: Pending` and the ResourceList rounding are checked.
fn canon(v: &Value) -> Value {
    canon_in(v, false)
}

fn canon_in(v: &Value, in_status: bool) -> Value {
    match v {
        Value::Object(m) => {
            let mut out = Map::new();
            for (k, x) in m {
                let c = canon_in(x, in_status || k == "status");
                if !is_empty(&c) && !(in_status && c == json!(0)) {
                    out.insert(k.clone(), c);
                }
            }
            Value::Object(out)
        }
        Value::Array(a) => Value::Array(a.iter().map(|x| canon_in(x, in_status)).collect()),
        o => o.clone(),
    }
}

fn is_empty(v: &Value) -> bool {
    match v {
        Value::Null | Value::Bool(false) => true,
        Value::String(s) => s.is_empty(),
        Value::Object(m) => m.is_empty(),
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
        // Kinds with no decode-time defaulting upstream and none in Rust.
        ("v1", "ConfigMap" | "ServiceAccount")
        | ("networking.k8s.io/v1", "Ingress")
        | ("policy/v1", "PodDisruptionBudget") => Ok(obj.clone()),
        _ => Err(format!("no Rust defaulting wired for {api} {kind}")),
    }
}

#[test]
fn defaulting_matches_upstream() {
    let cases = read("cases.json");
    let expected = read("expected.json");
    let known = read("known-divergences.json");
    let known = known.as_object().cloned().unwrap_or_default();
    let mut seen_known = Vec::new();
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
        let up = canon(&e["object"]);
        let rs = match rust_default(kind, api, &c["object"]) {
            Ok(v) => canon(&v),
            Err(err) => json!({"error": err}),
        };
        if up == rs {
            assert!(!known.contains_key(id), "stale known divergence: {id}");
            continue;
        }
        if let Some(k) = known.get(id) {
            assert_eq!(&rs, &k["rust"], "known divergence {id} changed");
            seen_known.push(id.to_string());
            continue;
        }
        failures.push(json!({"id": id, "upstream": up, "rust": rs}));
    }
    for k in known.keys() {
        assert!(
            cases.iter().any(|c| c["id"].as_str() == Some(k.as_str())),
            "known divergence {k} matches no corpus case"
        );
        assert!(
            seen_known.contains(k) || !failures.iter().any(|f| f["id"] == *k),
            "{k}"
        );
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

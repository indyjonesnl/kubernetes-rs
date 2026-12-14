//! Differential test against upstream built-in admission plugins and the
//! webhook predicates. Inputs, expected outputs and known divergences live in
//! `conformance/oracle/admission/` (see its ORACLE.md); expected.json is
//! produced by real Go via `conformance/oracle/regen.sh admission`.
//!
//! Set `ORACLE_DUMP=<path>` to write every mismatch (id, upstream, rust) as
//! JSON instead of failing, to triage new divergences.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

use serde_json::{json, Map, Value};

use kubernetes_rs_admission_webhook::rules_matcher::{self, RuleAttributes};
use kubernetes_rs_admission_webhook::webhook_match::match_object_selector;
use kubernetes_rs_api_server::admission::apply_limit_range_with;
use kubernetes_rs_api_server::admission::builtin_plugins as bp;
use kubernetes_rs_api_server::handlers::defaults::apply_limit_range_defaults;
use kubernetes_rs_common::admission::Operation;
use kubernetes_rs_common::quantity::Quantity;
use kubernetes_rs_common::resources::{
    LimitRange, Node, PersistentVolumeClaim, Pod, RuleWithOperations, Service,
};
use kubernetes_rs_common::tolerations::add_default_tolerations;
use kubernetes_rs_common::Error;

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/admission")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

/// Drop what Go's `omitempty` drops: nulls, empty strings, arrays and objects.
fn prune(v: &Value) -> Value {
    match v {
        Value::Object(m) => Value::Object(
            m.iter()
                .map(|(k, v)| (k.clone(), prune(v)))
                .filter(|(_, v)| !is_empty(v))
                .collect(),
        ),
        Value::Array(a) => Value::Array(a.iter().map(prune).collect()),
        o => o.clone(),
    }
}

fn is_empty(v: &Value) -> bool {
    match v {
        Value::Null => true,
        Value::String(s) => s.is_empty(),
        Value::Array(a) => a.is_empty(),
        Value::Object(m) => m.is_empty(),
        _ => false,
    }
}

fn operation(c: &Value) -> Operation {
    match c["operation"].as_str().unwrap_or("CREATE") {
        "CREATE" => Operation::Create,
        "UPDATE" => Operation::Update,
        "DELETE" => Operation::Delete,
        "CONNECT" => Operation::Connect,
        o => panic!("bad operation {o}"),
    }
}

fn s(c: &Value, k: &str) -> String {
    c[k].as_str().unwrap_or("").to_string()
}

/// The comparable shape of a plugin error (see `errView` in oracle.go): a
/// non-`APIStatus` Go error is a 500 with an empty reason.
fn err_view(e: &Error) -> Value {
    let message = match e {
        Error::Forbidden(m) => m.clone(),
        Error::Status(st) => st.message.clone().unwrap_or_default(),
        other => other.to_string(),
    };
    json!({"message": message, "code": e.status_code(), "reason": e.reason()})
}

fn result_err<T>(r: &Result<T, Error>) -> Value {
    match r {
        Ok(_) => Value::Null,
        Err(e) => err_view(e),
    }
}

fn canon_map(m: &Option<HashMap<String, String>>) -> Value {
    let mut out = Map::new();
    for (k, v) in m.iter().flatten() {
        let c = Quantity::parse(v)
            .map(|q| q.canonical_string())
            .unwrap_or_else(|_| v.clone());
        out.insert(k.clone(), json!(c));
    }
    Value::Object(out)
}

fn container_resources(cs: &[kubernetes_rs_common::resources::pod::Container]) -> Value {
    Value::Array(
        cs.iter()
            .map(|c| {
                let (requests, limits) = c
                    .resources
                    .as_ref()
                    .map(|r| (canon_map(&r.requests), canon_map(&r.limits)))
                    .unwrap_or_else(|| (json!({}), json!({})));
                json!({"name": c.name, "resources": {"requests": requests, "limits": limits}})
            })
            .collect(),
    )
}

fn run(c: &Value) -> Value {
    match c["plugin"].as_str().unwrap() {
        "rules" => {
            let rule: RuleWithOperations = serde_json::from_value(c["rule"].clone()).unwrap();
            let attr = RuleAttributes {
                group: s(c, "group"),
                version: s(c, "version"),
                resource: s(c, "resource"),
                subresource: s(c, "subresource"),
                namespace: s(c, "namespace"),
                operation: operation(c),
            };
            json!({"matches": rules_matcher::matches(&rule, &attr)})
        }
        "objectselector" => {
            let sel = (!c["selector"].is_null()).then(|| &c["selector"]);
            let obj = (!c["object"].is_null()).then(|| &c["object"]);
            let old = (!c["oldObject"].is_null()).then(|| &c["oldObject"]);
            match match_object_selector(sel, obj, old) {
                Ok(m) => json!({"matches": m, "error": null}),
                // `apierrors.NewInternalError(err)` (object/matcher.go:51-54)
                Err(e) => json!({"matches": false, "error": {
                    "message": format!("Internal error occurred: {e}"), "code": 500, "reason": "InternalError"}}),
            }
        }
        "defaulttolerationseconds" => {
            let mut pod: Pod = serde_json::from_value(c["object"].clone()).unwrap();
            if let Some(spec) = pod.spec.as_mut() {
                add_default_tolerations(spec);
            }
            let t = pod.spec.and_then(|s| s.tolerations).unwrap_or_default();
            json!({"error": null, "tolerations": prune(&serde_json::to_value(t).unwrap())})
        }
        "nodetaint" => {
            let mut node: Node = serde_json::from_value(c["object"].clone()).unwrap();
            bp::node_taint_admit(&mut node);
            let t = node.spec.and_then(|s| s.taints).unwrap_or_default();
            json!({"error": null, "taints": prune(&serde_json::to_value(t).unwrap())})
        }
        "alwayspullimages" => {
            let pod: Pod = serde_json::from_value(c["object"].clone()).unwrap();
            let old: Option<Pod> = (!c["oldObject"].is_null())
                .then(|| serde_json::from_value(c["oldObject"].clone()).unwrap());
            // The chain (endpoints/handlers/admission.rs) skips both phases
            // when the update adds no image (`shouldIgnore`).
            let ignored = bp::is_update_with_no_new_images(&pod, old.as_ref());
            let validate = if ignored {
                Ok(())
            } else {
                bp::always_pull_images_validate("pods", &pod)
            };
            let mut mutated = pod.clone();
            if !ignored {
                bp::always_pull_images_admit(&mut mutated);
            }
            let spec = mutated.spec.unwrap();
            let pol = |cs: &[kubernetes_rs_common::resources::pod::Container]| -> Vec<Value> {
                cs.iter()
                    .map(|c| json!(c.image_pull_policy.clone().unwrap_or_default()))
                    .collect()
            };
            json!({
                "admit_error": null,
                "validate_error": result_err(&validate),
                "pull_policies": {
                    "initContainers": pol(spec.init_containers.as_deref().unwrap_or_default()),
                    "containers": pol(&spec.containers),
                    "ephemeralContainers": spec.ephemeral_containers.iter().flatten()
                        .map(|c| json!(c.image_pull_policy.clone().unwrap_or_default())).collect::<Vec<_>>(),
                    "volumes": spec.volumes.iter().flatten()
                        .filter_map(|v| v.image.as_ref())
                        .map(|i| json!(i.pull_policy.clone().unwrap_or_default())).collect::<Vec<_>>(),
                },
            })
        }
        "antiaffinity" => {
            let pod: Pod = serde_json::from_value(c["object"].clone()).unwrap();
            json!({"error": result_err(&bp::limit_pod_hard_anti_affinity_topology(&pod))})
        }
        "denyserviceexternalips" => {
            let svc: Service = serde_json::from_value(c["object"].clone()).unwrap();
            let old: Option<Service> = (!c["oldObject"].is_null())
                .then(|| serde_json::from_value(c["oldObject"].clone()).unwrap());
            json!({"error": result_err(&bp::deny_service_external_ips(&svc, old.as_ref()))})
        }
        "limitranger.pod" => {
            let mut lr: LimitRange = serde_json::from_value(c["limitRange"].clone()).unwrap();
            apply_limit_range_defaults(&mut lr);
            let mut pod: Pod = serde_json::from_value(c["object"].clone()).unwrap();
            let accepted = apply_limit_range_with(&mut pod, &vec![lr]).unwrap();
            let spec = pod.spec.unwrap();
            json!({
                "accepted": accepted,
                "containers": container_resources(&spec.containers),
                "initContainers": container_resources(spec.init_containers.as_deref().unwrap_or_default()),
            })
        }
        "limitranger.pvc" => {
            let mut lr: LimitRange = serde_json::from_value(c["limitRange"].clone()).unwrap();
            apply_limit_range_defaults(&mut lr);
            let pvc: PersistentVolumeClaim = serde_json::from_value(c["object"].clone()).unwrap();
            let mut errs = bp_pvc_limit(&lr, &pvc);
            errs.sort();
            json!({"errors": errs})
        }
        p => panic!("unknown plugin {p}"),
    }
}

fn bp_pvc_limit(lr: &LimitRange, pvc: &PersistentVolumeClaim) -> Vec<String> {
    kubernetes_rs_api_server::admission::persistent_volume_claim_validate_limit(lr, pvc)
}

/// What the Go oracle emits, restricted to what the Rust side can express:
/// `limitranger.pod` compares acceptance and the container resources (Go also
/// sets the `kubernetes.io/limit-ranger` annotation and reports every
/// violation; Rust's merged mutate+validate does neither), and Go's
/// `mutate_error`/`validate_errors`/`podResources` are not compared.
fn upstream_view(id: &str, e: &Value) -> Value {
    match id.split('/').next().unwrap() {
        "limitranger.pod" => {
            let pod = &e["pod"];
            json!({
                "accepted": e["accepted"],
                "containers": prune_names(&pod["containers"]),
                "initContainers": prune_names(&pod["initContainers"]),
            })
        }
        "defaulttolerationseconds" | "nodetaint" => {
            let mut m = e.as_object().unwrap().clone();
            for k in ["tolerations", "taints"] {
                if let Some(v) = m.get(k) {
                    m.insert(k.into(), prune(v));
                }
            }
            Value::Object(m)
        }
        _ => e.clone(),
    }
}

/// Container resources as the Rust view builds them: canonical quantities and
/// empty maps rather than Go's omitted ones.
fn prune_names(cs: &Value) -> Value {
    Value::Array(
        cs.as_array()
            .unwrap()
            .iter()
            .map(|c| {
                let r = &c["resources"];
                let m = |k: &str| {
                    r.get(k)
                        .filter(|v| !v.is_null())
                        .cloned()
                        .unwrap_or_else(|| json!({}))
                };
                json!({"name": c["name"], "resources": {"requests": m("requests"), "limits": m("limits")}})
            })
            .collect(),
    )
}

#[test]
fn admission_matches_upstream_oracle() {
    let cases = read("cases.json");
    let expected = read("expected.json");
    let known = read("known-divergences.json");
    let cases = cases.as_array().unwrap();
    let exp = expected.as_object().unwrap();
    assert_eq!(
        cases.len(),
        exp.len(),
        "cases.json/expected.json out of sync"
    );
    assert!(cases.len() > 1000, "corpus too small: {}", cases.len());

    let mut mismatches: Vec<Value> = Vec::new();
    for c in cases {
        let id = c["id"].as_str().unwrap();
        let want = upstream_view(
            id,
            exp.get(id).unwrap_or_else(|| panic!("{id}: no expected")),
        );
        let got = run(c);
        if got != want {
            mismatches.push(json!({"id": id, "upstream": want, "rust": got}));
        }
    }

    if let Ok(path) = std::env::var("ORACLE_DUMP") {
        std::fs::write(path, serde_json::to_string_pretty(&mismatches).unwrap()).unwrap();
        return;
    }

    let known: HashMap<String, &Value> = known
        .as_array()
        .unwrap()
        .iter()
        .map(|k| (k["id"].as_str().unwrap().to_string(), k))
        .collect();
    let mut failures = Vec::new();
    let mut seen = HashSet::new();
    for m in &mismatches {
        let id = m["id"].as_str().unwrap();
        match known.get(id) {
            // Narrow exception: Rust must still produce exactly the pinned output.
            Some(k) if k["rust"] == m["rust"] => {
                seen.insert(id.to_string());
            }
            Some(k) => failures.push(format!(
                "{id}: known divergence ({}) changed\n  upstream {}\n  rust     {}\n  pinned   {}",
                k["reason"], m["upstream"], m["rust"], k["rust"]
            )),
            None => failures.push(format!(
                "{id}\n  upstream {}\n  rust     {}",
                m["upstream"], m["rust"]
            )),
        }
    }
    for id in known.keys() {
        if !seen.contains(id) && !failures.iter().any(|f| f.starts_with(id)) {
            failures.push(format!(
                "{id}: now matches upstream, remove it from known-divergences.json"
            ));
        }
    }
    assert!(
        failures.is_empty(),
        "{} unexpected divergence(s):\n{}",
        failures.len(),
        failures.join("\n").chars().take(20000).collect::<String>()
    );
}

//! Differential test against the real in-tree scheduler plugins
//! (`conformance/oracle/scheduler/oracle.go`): per node the Filter status,
//! PreFilter result, PreScore status, raw Score and NormalizeScore output of
//! NodeUnschedulable, NodeName, TaintToleration, NodeAffinity, NodePorts,
//! NodeResourcesFit, NodeResourcesBalancedAllocation and the volume plugins
//! (VolumeRestrictions, VolumeZone, NodeVolumeLimits, VolumeBinding), driven as
//! `RunFilterPlugins` / `RunScorePlugins` do (a Skip skips the coupled
//! Filter / Score). Upstream feature gates are the release-1.35 defaults.
//!
//! `ORACLE_DUMP=<path>` writes every mismatch instead of failing.

use async_trait::async_trait;
use kubernetes_rs_common::resources::{Node, NodeAffinity, Pod};
use kubernetes_rs_scheduler::fwk::{
    CycleState, Handle, NodeInfo, NodeScore, PreFilterResult, Status,
};
use kubernetes_rs_scheduler::in_tree::{
    new_filter_plugin, new_pre_filter_plugin, new_pre_score_plugin, new_score_plugin,
    FilterPluginArgs,
};
use kubernetes_rs_scheduler::pod_topology_spread_score::{
    default_selector_owner, DefaultSelectorInputs, OwnerKind, OwnerSelector,
};
use kubernetes_rs_scheduler::scheduler_config::ResourceSpec;
use kubernetes_rs_scheduler::score::{ResourceAllocationScorer, Strategy};
use serde_json::{json, Map, Value};
use std::path::PathBuf;

/// The handle's listers: the case's namespaces (`SetupPluginWithInformers`
/// feeds the namespace lister) and the Services, ReplicationControllers,
/// ReplicaSets and StatefulSets of its informer factory.
struct CaseListers {
    namespaces: Vec<kubernetes_rs_common::resources::Namespace>,
    services: Vec<kubernetes_rs_common::resources::Service>,
    replication_controllers: Vec<kubernetes_rs_common::resources::ReplicationController>,
    replica_sets: Vec<kubernetes_rs_common::resources::ReplicaSet>,
    stateful_sets: Vec<kubernetes_rs_common::resources::StatefulSet>,
    /// The PVC lister (VolumeRestrictions).
    pvcs: Vec<kubernetes_rs_common::resources::PersistentVolumeClaim>,
    /// The PV and StorageClass listers (VolumeZone).
    pvs: Vec<kubernetes_rs_common::resources::PersistentVolume>,
    classes: Vec<kubernetes_rs_common::resources::StorageClass>,
    /// The CSINode, CSIDriver, CSIStorageCapacity and VolumeAttachment
    /// listers (NodeVolumeLimits, VolumeBinding).
    csi_nodes: Vec<kubernetes_rs_common::resources::CSINode>,
    csi_drivers: Vec<kubernetes_rs_common::resources::CSIDriver>,
    csi_capacities: Vec<kubernetes_rs_common::resources::CSIStorageCapacity>,
    volume_attachments: Vec<kubernetes_rs_common::resources::VolumeAttachment>,
}

fn ns_of(pod: &Pod) -> &str {
    pod.metadata.namespace.as_deref().unwrap_or("default")
}

#[async_trait]
impl Handle for CaseListers {
    async fn list_namespaces(
        &self,
    ) -> Result<Vec<kubernetes_rs_common::resources::Namespace>, String> {
        Ok(self.namespaces.clone())
    }

    /// The PVC lister of namespace `ns`.
    async fn volume_binding_snapshot(
        &self,
        ns: &str,
    ) -> Result<kubernetes_rs_scheduler::volume_binding::VolumeSnapshot, String> {
        Ok(kubernetes_rs_scheduler::volume_binding::VolumeSnapshot {
            pvcs: self
                .pvcs
                .iter()
                .filter(|p| p.metadata.namespace.as_deref().unwrap_or("default") == ns)
                .cloned()
                .collect(),
            pvs: self.pvs.clone(),
            classes: self.classes.clone(),
            csi_drivers: self.csi_drivers.clone(),
            csi_capacities: self.csi_capacities.clone(),
            csi_nodes: self.csi_nodes.clone(),
        })
    }

    async fn node_volume_limits_snapshot(
        &self,
    ) -> Result<kubernetes_rs_scheduler::node_volume_limits::NodeVolumeLimitsSnapshot, String> {
        Ok(
            kubernetes_rs_scheduler::node_volume_limits::NodeVolumeLimitsSnapshot {
                pvcs: self.pvcs.clone(),
                pvs: self.pvs.clone(),
                classes: self.classes.clone(),
                csi_drivers: self.csi_drivers.clone(),
                csi_nodes: self.csi_nodes.clone(),
                volume_attachments: self.volume_attachments.clone(),
            },
        )
    }

    /// The listers' answers to `helper.DefaultSelector`, by namespace and name
    /// (what `read_default_selector_inputs` reads from storage).
    async fn default_selector_inputs(&self, pod: &Pod) -> Result<DefaultSelectorInputs, String> {
        let ns = ns_of(pod);
        let in_ns = |m: &kubernetes_rs_common::types::ObjectMeta| {
            m.namespace.as_deref().unwrap_or("default") == ns
        };
        let service_selectors = self
            .services
            .iter()
            .filter(|s| in_ns(&s.metadata))
            .map(|s| s.spec.selector.clone())
            .collect();
        let owner = match default_selector_owner(pod) {
            None => None,
            Some((OwnerKind::ReplicationController, name)) => self
                .replication_controllers
                .iter()
                .find(|o| in_ns(&o.metadata) && o.metadata.name == name)
                .map(|rc| OwnerSelector::ReplicationController(rc.spec.selector.clone())),
            Some((OwnerKind::ReplicaSet, name)) => self
                .replica_sets
                .iter()
                .find(|o| in_ns(&o.metadata) && o.metadata.name == name)
                .map(|rs| OwnerSelector::Selector(rs.spec.selector.clone())),
            Some((OwnerKind::StatefulSet, name)) => self
                .stateful_sets
                .iter()
                .find(|o| in_ns(&o.metadata) && o.metadata.name == name)
                .map(|ss| OwnerSelector::Selector(ss.spec.selector.clone())),
        };
        Ok(DefaultSelectorInputs {
            service_selectors,
            owner,
        })
    }
}

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/scheduler")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

fn st(s: &Status) -> Value {
    let mut m = Map::new();
    m.insert("code".into(), json!(s.code().as_str()));
    let r = s.reasons();
    if !r.is_empty() {
        m.insert("reasons".into(), json!(r));
    }
    Value::Object(m)
}

/// The plugin registry name of the oracle's plugin label.
fn registered(plugin: &str) -> &str {
    plugin
}

fn rust(c: &Value) -> Value {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    rt.block_on(rust_async(c))
}

async fn rust_async(c: &Value) -> Value {
    let name = registered(c["plugin"].as_str().unwrap());
    let pod: Pod = serde_json::from_value(c["pod"].clone()).unwrap();
    let nodes: Vec<Node> = serde_json::from_value(c["nodes"].clone()).unwrap();
    let pods: Vec<Pod> = serde_json::from_value(c["pods"].clone()).unwrap();
    let added: Option<NodeAffinity> = c["args"]
        .get("addedAffinity")
        .map(|v| serde_json::from_value(v.clone()).unwrap());
    let strategy = c["args"]
        .get("strategy")
        .and_then(Value::as_str)
        .unwrap_or("LeastAllocated");
    let res = || {
        vec![
            ResourceSpec {
                name: "cpu".into(),
                weight: 1,
            },
            ResourceSpec {
                name: "memory".into(),
                weight: 1,
            },
        ]
    };
    let fit_scorer = ResourceAllocationScorer {
        strategy: if strategy == "MostAllocated" {
            Strategy::MostAllocated
        } else {
            Strategy::LeastAllocated
        },
        resources: res(),
        use_requested: false,
        enable_pod_level_resources: false,
    };
    let balanced_scorer = ResourceAllocationScorer::balanced(res());
    let hard = c["args"]
        .get("hardPodAffinityWeight")
        .and_then(Value::as_i64)
        .unwrap_or(1) as i32;
    let ipa_args = kubernetes_rs_scheduler::inter_pod_affinity_score::Args {
        hard_pod_affinity_weight: hard,
        ignore_preferred_terms_of_existing_pods: c["args"]
            .get("ignorePreferredTermsOfExistingPods")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    };
    // `PodTopologySpreadArgs`: `List` (the oracle's default) uses the given
    // constraints, `System` the built-in ones.
    let pts_args = if c["args"].get("defaultingType").and_then(Value::as_str) == Some("System") {
        kubernetes_rs_scheduler::pod_topology_spread_score::Args::default()
    } else {
        kubernetes_rs_scheduler::pod_topology_spread_score::Args {
            default_constraints: c["args"]
                .get("defaultConstraints")
                .map(|v| serde_json::from_value(v.clone()).unwrap())
                .unwrap_or_default(),
            system_defaulted: false,
        }
    };
    let args = FilterPluginArgs {
        inter_pod_affinity: ipa_args,
        pod_topology_spread: Some(&pts_args),
        added_affinity: added.as_ref(),
        fit_scorer: Some(&fit_scorer),
        balanced_scorer: Some(&balanced_scorer),
        ..Default::default()
    };
    let namespaces: Vec<kubernetes_rs_common::resources::Namespace> = c
        .get("namespaces")
        .map(|v| serde_json::from_value(v.clone()).unwrap())
        .unwrap_or_default();
    let objs = |k: &str| c.get(k).cloned().unwrap_or(Value::Array(Vec::new()));
    let h = CaseListers {
        namespaces,
        services: serde_json::from_value(objs("services")).unwrap(),
        replication_controllers: serde_json::from_value(objs("replicationControllers")).unwrap(),
        replica_sets: serde_json::from_value(objs("replicaSets")).unwrap(),
        stateful_sets: serde_json::from_value(objs("statefulSets")).unwrap(),
        pvcs: serde_json::from_value(objs("pvcs")).unwrap(),
        pvs: serde_json::from_value(objs("pvs")).unwrap(),
        classes: serde_json::from_value(objs("storageClasses")).unwrap(),
        csi_nodes: serde_json::from_value(objs("csiNodes")).unwrap(),
        csi_drivers: serde_json::from_value(objs("csiDrivers")).unwrap(),
        csi_capacities: serde_json::from_value(objs("csiStorageCapacities")).unwrap(),
        volume_attachments: serde_json::from_value(objs("volumeAttachments")).unwrap(),
    };
    let mut state = CycleState::new();
    let mut out = Map::new();
    let mut skip_filter = false;
    let mut pods = pods;
    let pre_filter = new_pre_filter_plugin(name, &args);
    if let Some(p) = &pre_filter {
        let (r, s) = p.pre_filter(&mut state, &pod, &nodes, &pods, &h).await;
        out.insert("preFilter".into(), st(&s));
        if s.is_skip() {
            skip_filter = true;
        } else {
            out.insert(
                "preFilterAllNodes".into(),
                json!(PreFilterResult::all_nodes(&r)),
            );
            if let Some(names) = r.and_then(|r| r.node_names) {
                let mut v: Vec<_> = names.into_iter().collect();
                v.sort();
                out.insert("preFilterNodes".into(), json!(v));
            }
        }
        if !s.is_success() && !s.is_skip() {
            skip_filter = true;
        }
    }
    // `PreFilterExtensions` what-if passes (preemption's AddPod / RemovePod).
    if let Some(muts) = c.get("mutate").and_then(Value::as_array) {
        let ext = pre_filter.as_ref().and_then(|p| p.pre_filter_extensions());
        let mut statuses = Vec::new();
        for m in muts.iter().filter(|_| !skip_filter) {
            let mp: Pod = serde_json::from_value(m["pod"].clone()).unwrap();
            let node_name = mp.spec.as_ref().and_then(|s| s.node_name.clone());
            let node = nodes
                .iter()
                .find(|n| Some(&n.metadata.name) == node_name.as_ref());
            let (Some(node), Some(ext)) = (node, ext) else {
                statuses.push(Value::Null);
                continue;
            };
            let remove = m["op"] == "remove";
            if remove {
                pods.retain(|x| {
                    !(x.metadata.name == mp.metadata.name
                        && x.metadata.namespace == mp.metadata.namespace)
                });
            } else {
                pods.push(mp.clone());
            }
            let ni = NodeInfo::new(node, &pods).with_all_nodes(&nodes);
            let s = if remove {
                ext.remove_pod(&mut state, &pod, &mp, &ni)
            } else {
                ext.add_pod(&mut state, &pod, &mp, &ni)
            };
            statuses.push(st(&s));
        }
        if !statuses.is_empty() {
            out.insert("mutations".into(), Value::Array(statuses));
        }
    }
    let mut node_out: Vec<Map<String, Value>> = nodes
        .iter()
        .map(|n| {
            let mut m = Map::new();
            m.insert("name".into(), json!(n.metadata.name));
            m
        })
        .collect();
    if let Some(f) = new_filter_plugin(name, &args) {
        if !skip_filter {
            for (i, n) in nodes.iter().enumerate() {
                let s = f
                    .filter(
                        &state,
                        &pod,
                        &NodeInfo::new(n, &pods).with_all_nodes(&nodes),
                    )
                    .await;
                node_out[i].insert("filter".into(), st(&s));
            }
        }
    }
    let mut skip_score = false;
    if let Some(p) = new_pre_score_plugin(name, &args) {
        let refs: Vec<&Node> = nodes.iter().collect();
        let s = p
            .pre_score(&mut state, &pod, &refs, &pods, &nodes, &h)
            .await;
        out.insert("preScore".into(), st(&s));
        if !s.is_success() {
            skip_score = true;
        }
    }
    if let Some(sp) = new_score_plugin(name, &args) {
        if !skip_score {
            let mut list = Vec::new();
            for (i, n) in nodes.iter().enumerate() {
                let (sc, s) = sp.score(
                    &state,
                    &pod,
                    &NodeInfo::new(n, &pods).with_all_nodes(&nodes),
                );
                assert!(s.is_success(), "score status {:?}", s.reasons());
                node_out[i].insert("score".into(), json!(sc));
                list.push(NodeScore {
                    name: n.metadata.name.clone(),
                    score: sc,
                });
            }
            if let Some(s) = sp.normalize_score(&state, &pod, &mut list) {
                out.insert("normalizeStatus".into(), st(&s));
                for (i, ns) in list.iter().enumerate() {
                    node_out[i].insert("normalized".into(), json!(ns.score));
                }
            }
        }
    }
    out.insert(
        "nodes".into(),
        Value::Array(node_out.into_iter().map(Value::Object).collect()),
    );
    Value::Object(out)
}

/// Drop empty values so an omitted and an empty field compare equal, as the
/// Go side's `omitempty` does.
fn canon(v: &Value) -> Value {
    match v {
        Value::Object(m) => {
            let mut o = Map::new();
            for (k, x) in m {
                let c = canon(x);
                if !matches!(&c, Value::Null | Value::Bool(false))
                    && c != json!({})
                    && c != json!([])
                    && c != json!("")
                {
                    o.insert(k.clone(), c);
                }
            }
            Value::Object(o)
        }
        Value::Array(a) => Value::Array(a.iter().map(canon).collect()),
        o => o.clone(),
    }
}

/// Comparable parts of one case's output, keyed by part name.
fn parts(v: &Value) -> Vec<(String, Value)> {
    let mut out = Vec::new();
    for k in [
        "preFilter",
        "preFilterNodes",
        "preFilterAllNodes",
        "preScore",
        "normalizeStatus",
        "mutations",
    ] {
        // `false` is Go's zero `omitempty`: same as absent.
        let val = if v[k] == Value::Bool(false) {
            Value::Null
        } else {
            canon(&v[k])
        };
        out.push((k.to_string(), val));
    }
    for n in v["nodes"].as_array().into_iter().flatten() {
        out.push((format!("node/{}", n["name"].as_str().unwrap()), canon(n)));
    }
    out
}

#[test]
fn scheduler_plugins_match_upstream() {
    let cases = read("cases.json");
    let expected = read("expected.json");
    let mut failures = Vec::new();
    for (c, x) in cases
        .as_array()
        .unwrap()
        .iter()
        .zip(expected.as_array().unwrap())
    {
        let id = c["id"].as_str().unwrap();
        assert_eq!(x["id"], c["id"]);
        assert!(x["error"].is_null(), "oracle error in {id}: {}", x["error"]);
        let got = rust(c);
        let (up, rs) = (parts(x), parts(&got));
        for ((k, u), (_, r)) in up.iter().zip(rs.iter()) {
            if u == r {
                continue;
            }
            let key = format!("{id}#{k}");
            failures.push(json!({"id": key, "upstream": u, "rust": r}));
        }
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

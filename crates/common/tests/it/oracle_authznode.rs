//! Differential test against the real upstream Node authorizer
//! (`conformance/oracle/authznode/oracle.go`: `node.NewAuthorizer` over the
//! graph, with `bootstrappolicy.NodeRules()` and default feature gates). Each
//! case builds a graph from pods, PVs, volume attachments and resource
//! slices, then authorizes one request; decision and reason text must match.
//! `steps` cases replay informer add/update/delete events through the real
//! populator handlers first; `rules` cases also compare `RulesFor`.
//! `ORACLE_DUMP=<path>` writes every mismatch (blank `known-divergences.json`
//! first) instead of failing.

use kubernetes_rs_common::auth::UserInfo;
use kubernetes_rs_common::authz::node_graph::{GraphPopulator, NodeGraph};
use kubernetes_rs_common::authz::{
    Authorizer, NodeAuthorizer, NodeAuthorizerFeatures, Opinion, RequestAttributes,
};
use kubernetes_rs_common::field_selector::{FieldOperator, FieldRequirement};
use kubernetes_rs_common::resources::dra::ResourceSlice;
use kubernetes_rs_common::resources::podcertificaterequest::PodCertificateRequest;
use kubernetes_rs_common::resources::{PersistentVolume, Pod};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/authznode")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

/// Replay one informer event through the Rust populator, as upstream's
/// `graphPopulator` handlers run it (`graph_populator.go`). A slice or PCR
/// "update" has no handler upstream (`UpdateFunc: nil`).
fn replay(populator: &GraphPopulator, st: &Value) {
    let obj = &st["obj"];
    let old = st.get("old").filter(|o| !o.is_null());
    let op = st["op"].as_str().unwrap();
    macro_rules! de {
        ($t:ty, $v:expr) => {
            serde_json::from_value::<$t>($v.clone()).unwrap()
        };
    }
    match (st["kind"].as_str().unwrap(), op) {
        ("pod", "add") => populator.add_pod(&de!(Pod, obj)),
        ("pod", "update") => {
            let old = old.map(|o| de!(Pod, o));
            populator.update_pod(old.as_ref(), &de!(Pod, obj))
        }
        ("pod", "delete") => populator.delete_pod(&de!(Pod, obj)),
        ("pv", "add" | "update") => populator.add_pv(&de!(PersistentVolume, obj)),
        ("pv", "delete") => populator.delete_pv(&de!(PersistentVolume, obj)),
        ("va", "add") => populator.update_volume_attachment(
            None,
            obj["metadata"]["name"].as_str().unwrap(),
            obj["spec"]["nodeName"].as_str().unwrap_or(""),
        ),
        ("va", "update") => populator.update_volume_attachment(
            old.map(|o| o["spec"]["nodeName"].as_str().unwrap_or("")),
            obj["metadata"]["name"].as_str().unwrap(),
            obj["spec"]["nodeName"].as_str().unwrap_or(""),
        ),
        ("va", "delete") => {
            populator.delete_volume_attachment(obj["metadata"]["name"].as_str().unwrap())
        }
        ("slice", "add") => populator.add_resource_slice(&de!(ResourceSlice, obj)),
        ("slice", "delete") => populator.delete_resource_slice(&de!(ResourceSlice, obj)),
        ("slice" | "pcr", "update") => {}
        ("pcr", "add") => populator.add_pcr(&de!(PodCertificateRequest, obj)),
        ("pcr", "delete") => populator.delete_pcr(&de!(PodCertificateRequest, obj)),
        (k, o) => panic!("unknown step {k} {o}"),
    }
}

struct Verdict {
    decision: String,
    reason: String,
    rules_incomplete: bool,
    rules_error: String,
}

async fn rust(c: &Value) -> Verdict {
    let graph = Arc::new(NodeGraph::new());
    let populator = GraphPopulator::new(graph.clone());
    for p in c["pods"].as_array().unwrap() {
        populator.add_pod(&serde_json::from_value::<Pod>(p.clone()).unwrap());
    }
    for p in c["pvs"].as_array().unwrap() {
        populator.add_pv(&serde_json::from_value::<PersistentVolume>(p.clone()).unwrap());
    }
    for a in c["attachments"].as_array().unwrap() {
        populator.apply_volume_attachment(
            a["metadata"]["name"].as_str().unwrap(),
            a["spec"]["nodeName"].as_str().unwrap_or(""),
        );
    }
    for s in c["slices"].as_array().unwrap() {
        populator.add_resource_slice(&serde_json::from_value::<ResourceSlice>(s.clone()).unwrap());
    }

    for st in c
        .get("steps")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        replay(&populator, st);
    }

    let user = UserInfo {
        username: c["user"].as_str().unwrap().to_string(),
        uid: String::new(),
        groups: c["groups"]
            .as_array()
            .unwrap()
            .iter()
            .map(|g| g.as_str().unwrap().to_string())
            .collect(),
        extra: HashMap::new(),
    };
    let a = &c["attrs"];
    let s = |k: &str| a[k].as_str().unwrap().to_string();
    let opt = |k: &str| Some(s(k)).filter(|v| !v.is_empty());
    let mut attrs = RequestAttributes::new(user, s("verb"), s("resource"));
    attrs.namespace = opt("namespace");
    attrs.api_group = s("apiGroup");
    attrs.api_version = s("apiVersion");
    attrs.name = opt("name");
    attrs.subresource = opt("subresource");
    attrs.path = opt("path");
    attrs.is_non_resource_request = !a["resourceRequest"].as_bool().unwrap();
    attrs.field_selector_requirements = a["fieldSelector"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| FieldRequirement {
            field: r["field"].as_str().unwrap().to_string(),
            operator: if r["op"] == "!=" {
                FieldOperator::NotEquals
            } else {
                FieldOperator::Equals
            },
            value: r["value"].as_str().unwrap().to_string(),
        })
        .collect();
    attrs.field_selector_parsing_err = opt("fieldSelectorErr");

    // The upstream defaults (pkg/features): AuthorizeNodeWithSelectors GA,
    // KubeletServiceAccountTokenForCredentialProviders beta on,
    // PodCertificateRequest beta off.
    let authz = NodeAuthorizer::new(graph).with_features(NodeAuthorizerFeatures {
        authorize_node_with_selectors: true,
        kubelet_service_account_token_for_credential_providers: true,
        pod_certificate_request: c["pcrGate"].as_bool().unwrap_or(false),
    });
    let (decision, reason) = match authz.authorize_opinion(&attrs).await.unwrap() {
        Opinion::Allow(r) => ("allow".to_string(), r),
        Opinion::Deny(r) => ("deny".to_string(), r),
        Opinion::NoOpinion { reason, .. } => ("noopinion".to_string(), reason),
    };
    let (mut rules_incomplete, mut rules_error) = (false, String::new());
    if c["rules"].as_bool().unwrap_or(false) {
        let o = authz
            .get_user_rules_outcome(&attrs.user, attrs.namespace.as_deref().unwrap_or(""))
            .await
            .unwrap();
        rules_incomplete = o.incomplete;
        rules_error = o.error.unwrap_or_default();
    }
    Verdict {
        decision,
        reason,
        rules_incomplete,
        rules_error,
    }
}

#[tokio::test]
async fn node_authorizer_matches_upstream() {
    let cases = read("cases.json");
    let expected = read("expected.json");
    let known = read("known-divergences.json");
    let known = known.as_object().cloned().unwrap_or_default();
    let mut seen = std::collections::BTreeSet::new();
    let mut failures = Vec::new();
    for (c, x) in cases
        .as_array()
        .unwrap()
        .iter()
        .zip(expected.as_array().unwrap())
    {
        let id = c["id"].as_str().unwrap();
        assert_eq!(x["id"], c["id"]);
        assert!(x["error"].is_null(), "oracle error: {}", x["error"]);
        let v = rust(c).await;
        let up = (
            x["decision"].as_str().unwrap(),
            x["reason"].as_str().unwrap_or(""),
        );
        let mut parts: Vec<(&str, Value, Value)> = Vec::new();
        if v.decision != up.0 {
            parts.push(("decision", json!(up.0), json!(v.decision)));
        }
        if v.reason != up.1 {
            parts.push(("reason", json!(up.1), json!(v.reason)));
        }
        if c["rules"].as_bool().unwrap_or(false) {
            let ui = x["rulesIncomplete"].as_bool().unwrap_or(false);
            let ue = x["rulesError"].as_str().unwrap_or("");
            if v.rules_incomplete != ui {
                parts.push(("rulesIncomplete", json!(ui), json!(v.rules_incomplete)));
            }
            if v.rules_error != ue {
                parts.push(("rulesError", json!(ue), json!(v.rules_error)));
            }
        }
        for (part, u, rv) in parts {
            let key = format!("{id}#{part}");
            if let Some(k) = known.get(&key) {
                assert_eq!(&rv, &k["rust"], "known divergence {key} changed");
                seen.insert(key);
            } else {
                failures.push(json!({"id": key, "upstream": u, "rust": rv}));
            }
        }
    }
    for k in known.keys() {
        assert!(seen.contains(k), "stale known divergence: {k}");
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

//! Differential test against the real upstream RBAC authorizer
//! (`conformance/oracle/rbac/oracle.go`: `rbac.New(...).Authorize`, i.e.
//! `DefaultRuleResolver.VisitRulesFor` + `RuleAllows`, over in-memory getters).
//! Each case seeds a fresh `MemoryStorage` with the case's roles and bindings
//! and runs the Rust `RBACAuthorizer::authorize_opinion`; decision and reason
//! text must match. `ORACLE_DUMP=<path>` writes every mismatch (blank
//! `known-divergences.json` first) instead of failing.

use kubernetes_rs_common::auth::UserInfo;
use kubernetes_rs_common::authz::Authorizer;
use kubernetes_rs_common::authz::{Opinion, RBACAuthorizer, RequestAttributes};
use kubernetes_rs_common::resources::{ClusterRole, ClusterRoleBinding, Role, RoleBinding};
use kubernetes_rs_storage::{build_key, memory::MemoryStorage, Storage};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/rbac")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

async fn seed<T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync>(
    mem: &MemoryStorage,
    plural: &str,
    objs: &Value,
) {
    for o in objs.as_array().unwrap() {
        let ns = o["metadata"]["namespace"].as_str();
        let name = o["metadata"]["name"].as_str().unwrap();
        let typed: T = serde_json::from_value(o.clone()).unwrap();
        mem.create(&build_key(plural, ns, name), &typed)
            .await
            .unwrap();
    }
}

async fn rust(c: &Value) -> (String, String) {
    let mem = Arc::new(MemoryStorage::new());
    seed::<Role>(&mem, "roles", &c["roles"]).await;
    seed::<RoleBinding>(&mem, "rolebindings", &c["roleBindings"]).await;
    seed::<ClusterRole>(&mem, "clusterroles", &c["clusterRoles"]).await;
    seed::<ClusterRoleBinding>(&mem, "clusterrolebindings", &c["clusterRoleBindings"]).await;
    let a = &c["attrs"];
    let user = UserInfo {
        username: a["user"].as_str().unwrap().to_string(),
        uid: a["uid"].as_str().unwrap().to_string(),
        groups: a["groups"]
            .as_array()
            .unwrap()
            .iter()
            .map(|g| g.as_str().unwrap().to_string())
            .collect(),
        extra: HashMap::new(),
    };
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
    let authz = RBACAuthorizer::new(mem);
    match authz.authorize_opinion(&attrs).await.unwrap() {
        Opinion::Allow(r) => ("allow".into(), r),
        Opinion::Deny(r) => ("deny".into(), r),
        Opinion::NoOpinion { reason, .. } => ("noopinion".into(), reason),
    }
}

#[tokio::test]
async fn rbac_matches_upstream() {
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
        let (d, reason) = rust(c).await;
        let up = (
            x["decision"].as_str().unwrap(),
            x["reason"].as_str().unwrap_or(""),
        );
        let mut parts: Vec<(&str, Value, Value)> = Vec::new();
        if d != up.0 {
            parts.push(("decision", json!(up.0), json!(d)));
        }
        if reason != up.1 {
            parts.push(("reason", json!(up.1), json!(reason)));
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

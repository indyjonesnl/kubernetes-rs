//! Differential test against the real upstream RBAC escalation machinery
//! (`conformance/oracle/rbacesc/oracle.go`): `ConfirmNoEscalation` over a
//! `DefaultRuleResolver`, `BindingAuthorized`, `RoleEscalationAuthorized`,
//! `EscalationAllowed`, `validation.Covers` and `CompactRules`, with the real
//! RBAC authorizer standing in for the apiserver's. `ORACLE_DUMP=<path>`
//! writes every mismatch (blank `known-divergences.json` first) instead of
//! failing.

use kubernetes_rs_api_server::registry::rbac::escalation_check::{
    binding_authorized, escalation_allowed, role_escalation_authorized,
};
use kubernetes_rs_api_server::registry::rbac::policy_compact::compact_rules;
use kubernetes_rs_api_server::registry::rbac::policy_comparator::covers;
use kubernetes_rs_api_server::registry::rbac::rule::{confirm_no_escalation, DefaultRuleResolver};
use kubernetes_rs_api_server::registry::rest::RequestContext;
use kubernetes_rs_common::auth::UserInfo;
use kubernetes_rs_common::authz::RBACAuthorizer;
use kubernetes_rs_common::resources::{
    ClusterRole, ClusterRoleBinding, PolicyRule, Role, RoleBinding, RoleRef,
};
use kubernetes_rs_storage::{build_key, memory::MemoryStorage, Storage};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/rbacesc")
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

fn rules(v: &Value) -> Vec<PolicyRule> {
    v.as_array()
        .map(|a| {
            a.iter()
                .map(|r| serde_json::from_value(r.clone()).unwrap())
                .collect()
        })
        .unwrap_or_default()
}

/// Go omits empty lists (`omitempty`); Rust keeps `Some(vec![])`. Compare the
/// two as the same value.
fn norm_rules(rs: &[PolicyRule]) -> Value {
    Value::Array(
        rs.iter()
            .map(|r| {
                let mut v = serde_json::to_value(r).unwrap();
                v.as_object_mut()
                    .unwrap()
                    .retain(|_, x| !x.as_array().is_some_and(|a| a.is_empty()) && !x.is_null());
                v
            })
            .collect(),
    )
}

/// `CompactRules` accumulates its simple rules from a Go map, so their order
/// is random upstream (its only caller sorts them into a set): compare the
/// rules as a sorted multiset.
fn sorted(v: Value) -> Value {
    let mut a = v.as_array().cloned().unwrap_or_default();
    a.sort_by_key(|x| x.to_string());
    Value::Array(a)
}

/// What one side reports for a case.
#[derive(Default)]
struct Got {
    bool_: Option<bool>,
    error: String,
    missing: Value,
    rules: Value,
}

async fn rust(c: &Value) -> Got {
    let mem = Arc::new(MemoryStorage::new());
    seed::<Role>(&mem, "roles", &c["roles"]).await;
    seed::<RoleBinding>(&mem, "rolebindings", &c["roleBindings"]).await;
    seed::<ClusterRole>(&mem, "clusterroles", &c["clusterRoles"]).await;
    seed::<ClusterRoleBinding>(&mem, "clusterrolebindings", &c["clusterRoleBindings"]).await;
    let s = |k: &str| c[k].as_str().unwrap_or("").to_string();
    let user = UserInfo {
        username: s("user"),
        uid: String::new(),
        groups: c["groups"]
            .as_array()
            .map(|g| g.iter().map(|g| g.as_str().unwrap().to_string()).collect())
            .unwrap_or_default(),
        extra: HashMap::new(),
    };
    let no_user = c["noUser"].as_bool().unwrap_or(false);
    let namespace = s("namespace");
    let mut ctx = RequestContext::new(Some(&namespace));
    if !no_user {
        ctx = ctx.with_user(&user);
    }
    let authz = RBACAuthorizer::new(mem.clone());
    let mut got = Got::default();
    match c["kind"].as_str().unwrap() {
        "confirm" => {
            let resolver = DefaultRuleResolver::new(mem.clone());
            if let Err(e) = confirm_no_escalation(
                ctx.user.as_ref(),
                ctx.namespace.as_deref(),
                &resolver,
                &rules(&c["rules"]),
            )
            .await
            {
                got.error = e;
            }
        }
        "binding" => {
            let r = &c["roleRef"];
            let role_ref = RoleRef {
                api_group: r["apiGroup"].as_str().unwrap_or("").to_string(),
                kind: r["kind"].as_str().unwrap_or("").to_string(),
                name: r["name"].as_str().unwrap_or("").to_string(),
            };
            got.bool_ = Some(binding_authorized(&ctx, &role_ref, &namespace, &authz).await);
        }
        "roleesc" => {
            // The call-site gate: upstream's `roleResources` and
            // `IsResourceRequest` / `RequestInfoFrom` checks.
            let group = s("apiGroup");
            let resource = s("resource");
            let gated = c["noRequestInfo"].as_bool().unwrap_or(false)
                || c["nonResource"].as_bool().unwrap_or(false)
                || group != "rbac.authorization.k8s.io"
                || !(resource == "roles" || resource == "clusterroles");
            if gated {
                got.bool_ = Some(false);
            } else {
                let ctx = if s("name").is_empty() {
                    ctx
                } else {
                    ctx.with_name(&s("name"))
                };
                got.bool_ = Some(role_escalation_authorized(&ctx, &authz, &resource).await);
            }
        }
        "superuser" => got.bool_ = Some(escalation_allowed(&ctx)),
        "covers" => {
            let (ok, missing) = covers(&rules(&c["owner"]), &rules(&c["rules"]));
            got.bool_ = Some(ok);
            got.missing = norm_rules(&missing);
        }
        "compact" => got.rules = sorted(norm_rules(&compact_rules(&rules(&c["rules"])))),
        k => panic!("unknown kind {k}"),
    }
    got
}

#[tokio::test]
async fn rbac_escalation_matches_upstream() {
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
        let got = rust(c).await;
        let up_missing = norm_rules(&rules(&x["missing"]));
        let up_rules = sorted(norm_rules(&rules(&x["rules"])));
        let mut parts: Vec<(&str, Value, Value)> = Vec::new();
        if x["bool"].as_bool() != got.bool_ {
            parts.push(("bool", x["bool"].clone(), json!(got.bool_)));
        }
        if x["error"].as_str().unwrap_or("") != got.error {
            parts.push(("error", x["error"].clone(), json!(got.error)));
        }
        if c["kind"] == "covers" && up_missing != got.missing {
            parts.push(("missing", up_missing, got.missing.clone()));
        }
        if c["kind"] == "compact" && up_rules != got.rules {
            parts.push(("rules", up_rules, got.rules.clone()));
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

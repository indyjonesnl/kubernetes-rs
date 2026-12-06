//! Differential test against the real upstream `*SubjectAccessReview` REST
//! storage (`conformance/oracle/sar/oracle.go`: `subjectaccessreview`,
//! `localsubjectaccessreview` and `selfsubjectaccessreview` `REST.Create`
//! over the real RBAC authorizer, after the create handler's
//! `WipeObjectMetaSystemFields` / `EnsureObjectNamespaceMatchesRequestNamespace`).
//! Rust runs the same sequence: those two steps, then
//! `handlers::authorization_review::*_status` over `RBACAuthorizer` on a
//! seeded `MemoryStorage`. Compared: `allowed`, `denied`, `reason`,
//! `evaluationError`, or the error Status (code, reason, message, causes).
//! `ORACLE_DUMP=<path>` writes every mismatch (blank `known-divergences.json`
//! first) instead of failing.

use axum::response::IntoResponse;
use kubernetes_rs_api_server::handlers::authorization_review as review;
use kubernetes_rs_api_server::registry::rest::{
    ensure_object_namespace_matches_request_namespace, wipe_object_meta_system_fields,
};
use kubernetes_rs_common::auth::UserInfo;
use kubernetes_rs_common::authz::RBACAuthorizer;
use kubernetes_rs_common::resources::{
    ClusterRole, ClusterRoleBinding, LocalSubjectAccessReview, Role, RoleBinding,
    SelfSubjectAccessReview, SubjectAccessReview, SubjectAccessReviewStatus,
};
use kubernetes_rs_storage::{build_key, memory::MemoryStorage, Storage};
use serde_json::{json, Value};
use std::path::PathBuf;
use std::sync::Arc;

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/sar")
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

fn status_json(s: &SubjectAccessReviewStatus) -> Value {
    json!({
        "allowed": s.allowed,
        "denied": s.denied.unwrap_or(false),
        "reason": s.reason.clone().unwrap_or_default(),
        "evaluationError": s.evaluation_error.clone().unwrap_or_default(),
    })
}

/// The error as the client sees it: the Status the handler would write.
async fn error_json(e: kubernetes_rs_common::Error) -> Value {
    let resp = e.into_response();
    let code = resp.status().as_u16();
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let st: Value = serde_json::from_slice(&body).unwrap();
    let causes: Vec<Value> = st["details"]["causes"]
        .as_array()
        .map(|a| {
            a.iter()
                .map(|c| {
                    json!({
                        "type": c["reason"].as_str().unwrap_or(""),
                        "field": c["field"].as_str().unwrap_or(""),
                        "message": c["message"].as_str().unwrap_or(""),
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    json!({
        "code": code,
        "reason": st["reason"].as_str().unwrap_or(""),
        "message": st["message"].as_str().unwrap_or(""),
        "causes": causes,
    })
}

async fn rust(c: &Value) -> Value {
    let mem = Arc::new(MemoryStorage::new());
    seed::<Role>(&mem, "roles", &c["roles"]).await;
    seed::<RoleBinding>(&mem, "rolebindings", &c["roleBindings"]).await;
    seed::<ClusterRole>(&mem, "clusterroles", &c["clusterRoles"]).await;
    seed::<ClusterRoleBinding>(&mem, "clusterrolebindings", &c["clusterRoleBindings"]).await;
    let authz = RBACAuthorizer::new(mem);
    let review_json = c["review"].clone();
    let path_ns = c["pathNamespace"].as_str().unwrap_or("");
    let result = match c["kind"].as_str().unwrap() {
        "sar" => {
            let mut r: SubjectAccessReview = serde_json::from_value(review_json).unwrap();
            wipe_object_meta_system_fields(&mut r.metadata);
            match ensure_object_namespace_matches_request_namespace(None, &mut r.metadata) {
                Ok(()) => review::subject_access_review_status(&authz, &r).await,
                Err(e) => Err(e),
            }
        }
        "lsar" => {
            let mut r: LocalSubjectAccessReview = serde_json::from_value(review_json).unwrap();
            wipe_object_meta_system_fields(&mut r.metadata);
            match ensure_object_namespace_matches_request_namespace(
                Some(path_ns).filter(|n| !n.is_empty()),
                &mut r.metadata,
            ) {
                Ok(()) => review::local_subject_access_review_status(&authz, path_ns, &r).await,
                Err(e) => Err(e),
            }
        }
        "ssar" => {
            let mut r: SelfSubjectAccessReview = serde_json::from_value(review_json).unwrap();
            wipe_object_meta_system_fields(&mut r.metadata);
            let caller = &c["caller"];
            let user = UserInfo {
                username: caller["user"].as_str().unwrap().to_string(),
                uid: caller["uid"].as_str().unwrap().to_string(),
                groups: serde_json::from_value(caller["groups"].clone()).unwrap(),
                extra: serde_json::from_value(caller["extra"].clone()).unwrap(),
            };
            match ensure_object_namespace_matches_request_namespace(None, &mut r.metadata) {
                Ok(()) => review::self_subject_access_review_status(&authz, &user, &r).await,
                Err(e) => Err(e),
            }
        }
        k => panic!("unknown kind {k}"),
    };
    match result {
        Ok(s) => status_json(&s),
        Err(e) => json!({"error": error_json(e).await}),
    }
}

fn upstream(x: &Value) -> Value {
    if let Some(e) = x.get("error").filter(|e| !e.is_null()) {
        let causes: Vec<Value> = e["causes"]
            .as_array()
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .map(|c| json!({"type": c["type"], "field": c["field"], "message": c["message"]}))
            .collect();
        return json!({"error": {
            "code": e["code"], "reason": e["reason"], "message": e["message"], "causes": causes,
        }});
    }
    json!({
        "allowed": x["allowed"].as_bool().unwrap_or(false),
        "denied": x["denied"].as_bool().unwrap_or(false),
        "reason": x["reason"].as_str().unwrap_or(""),
        "evaluationError": x["evaluationError"].as_str().unwrap_or(""),
    })
}

#[tokio::test]
async fn subject_access_review_matches_upstream() {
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
        let up = upstream(x);
        let r = rust(c).await;
        let mut parts: Vec<(String, Value, Value)> = Vec::new();
        if up.get("error").is_some() || r.get("error").is_some() {
            if up != r {
                for k in ["code", "reason", "message", "causes"] {
                    let (u, v) = (up["error"][k].clone(), r["error"][k].clone());
                    if u != v {
                        parts.push((k.to_string(), u, v));
                    }
                }
                if parts.is_empty() {
                    parts.push(("outcome".into(), up.clone(), r.clone()));
                }
            }
        } else {
            for k in ["allowed", "denied", "reason", "evaluationError"] {
                if up[k] != r[k] {
                    parts.push((k.to_string(), up[k].clone(), r[k].clone()));
                }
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

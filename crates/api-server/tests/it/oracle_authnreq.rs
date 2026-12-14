//! Differential test against the real upstream request authenticators
//! (`conformance/oracle/authnreq/oracle.go`: `headerrequest.New`,
//! `anonymous.NewAuthenticator`, `union.New`/`NewFailOnError`,
//! `group.NewAuthenticatedGroupAdder`). Each case is a chain of authenticator
//! specs run over a header set and URL path; compared: construction error,
//! ok/error, user, uid, groups, extra and the headers left on the request.
//! `ORACLE_DUMP=<path>` writes every mismatch (blank `known-divergences.json`
//! first) instead of failing.

use async_trait::async_trait;
use axum::http::{HeaderMap, HeaderName, HeaderValue};
use kubernetes_rs_common::auth::UserInfo;
use kubernetes_rs_middleware::request_header::RequestHeaderConfig;
use kubernetes_rs_middleware::secure_serving::authn::{
    AnonymousAuthenticator, AuthRequest, AuthResult, AuthenticatedGroupAdder, RequestAuthenticator,
    RequestHeaderAuthenticator, RequestHeaderSettings, Response, UnionAuthenticator,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::{Arc, RwLock};

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/authnreq")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

fn strs(v: &Value) -> Vec<String> {
    v.as_array()
        .map(|a| a.iter().map(|s| s.as_str().unwrap().to_string()).collect())
        .unwrap_or_default()
}

/// `authenticator.RequestFunc` returning a fixed result.
struct Stub {
    result: String,
    user: String,
    err: String,
}

#[async_trait]
impl RequestAuthenticator for Stub {
    async fn authenticate_request(&self, _req: &mut AuthRequest<'_>) -> AuthResult {
        match self.result.as_str() {
            "ok" => Ok(Some(Response {
                audiences: Vec::new(),
                user: UserInfo {
                    username: self.user.clone(),
                    uid: String::new(),
                    groups: vec![],
                    extra: HashMap::new(),
                },
            })),
            "error" => Err(self.err.clone()),
            _ => Ok(None),
        }
    }
}

fn build(s: &Value) -> Result<Arc<dyn RequestAuthenticator>, String> {
    Ok(match s["type"].as_str().unwrap() {
        "requestheader" => {
            // `headerrequest.New` trims every header and rejects empty ones.
            let c = RequestHeaderConfig::new(
                &strs(&s["name"]),
                &strs(&s["uid"]),
                &strs(&s["group"]),
                &strs(&s["extra"]),
                &[],
            )?;
            Arc::new(RequestHeaderAuthenticator::new(Arc::new(RwLock::new(
                RequestHeaderSettings {
                    username_headers: c.username_headers,
                    uid_headers: c.uid_headers,
                    group_headers: c.group_headers,
                    extra_header_prefixes: c.extra_header_prefixes,
                    allowed_client_names: vec![],
                },
            ))))
        }
        "anonymous" => Arc::new(AnonymousAuthenticator {
            allowed_paths: strs(&s["paths"]),
        }),
        "stub" => Arc::new(Stub {
            result: s["result"].as_str().unwrap().to_string(),
            user: s["user"].as_str().unwrap_or("").to_string(),
            err: s["err"].as_str().unwrap_or("").to_string(),
        }),
        t => panic!("bad spec {t}"),
    })
}

async fn rust(c: &Value) -> Value {
    let mut hs = vec![];
    for s in c["chain"].as_array().unwrap() {
        match build(s) {
            Ok(a) => hs.push(a),
            Err(e) => return json!({"newError": e}),
        }
    }
    let mut auth: Arc<dyn RequestAuthenticator> = if c["failOnError"].as_bool().unwrap() {
        UnionAuthenticator::new_fail_on_error(hs)
    } else {
        UnionAuthenticator::new(hs)
    };
    if c["addAuthenticatedGroup"].as_bool().unwrap() {
        auth = Arc::new(AuthenticatedGroupAdder::new(auth));
    }
    let mut headers = HeaderMap::new();
    for kv in c["headers"].as_array().unwrap() {
        headers.append(
            HeaderName::from_bytes(kv[0].as_str().unwrap().as_bytes()).unwrap(),
            HeaderValue::from_str(kv[1].as_str().unwrap()).unwrap(),
        );
    }
    let path = c["path"].as_str().unwrap().to_string();
    let res = auth
        .authenticate_request(&mut AuthRequest {
            headers: &mut headers,
            path: &path,
            peer_certs: &[],
        })
        .await;
    let mut remaining: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (k, v) in headers.iter() {
        remaining
            .entry(k.as_str().to_string())
            .or_default()
            .push(String::from_utf8_lossy(v.as_bytes()).into_owned());
    }
    let mut out = json!({"remaining": remaining});
    match res {
        Err(e) => out["error"] = json!(e),
        Ok(None) => out["ok"] = json!(false),
        Ok(Some(r)) => {
            out["ok"] = json!(true);
            out["user"] = json!(r.user.username);
            out["uid"] = json!(r.user.uid);
            out["groups"] = json!(r.user.groups);
            out["extra"] = json!(r.user.extra);
        }
    }
    out
}

#[tokio::test]
async fn request_authenticators_match_upstream() {
    let cases = read("cases.json");
    let expected = read("expected.json");
    let known = read("known-divergences.json");
    let mut failures: Vec<Value> = vec![];
    let mut seen = std::collections::HashSet::new();
    for (c, x) in cases
        .as_array()
        .unwrap()
        .iter()
        .zip(expected.as_array().unwrap())
    {
        let id = c["id"].as_str().unwrap();
        assert_eq!(x["id"], c["id"]);
        let r = rust(c).await;
        let mut parts: Vec<(&str, Value, Value)> = vec![];
        let norm_list = |v: &Value| if v.is_null() { json!([]) } else { v.clone() };
        let norm_map = |v: &Value| if v.is_null() { json!({}) } else { v.clone() };
        let ne = |v: &Value| v["newError"].as_str().unwrap_or("").to_string();
        if ne(x) != ne(&r) {
            parts.push(("newError", json!(ne(x)), json!(ne(&r))));
        } else if x["newError"].is_null() {
            let ok = |v: &Value| v["ok"].as_bool().unwrap_or(false);
            let er = |v: &Value| v["error"].as_str().unwrap_or("").to_string();
            if ok(x) != ok(&r) {
                parts.push(("ok", json!(ok(x)), json!(ok(&r))));
            }
            if er(x) != er(&r) {
                parts.push(("error", json!(er(x)), json!(er(&r))));
            }
            if ok(x) && ok(&r) {
                for f in ["user", "uid"] {
                    let g = |v: &Value| v[f].as_str().unwrap_or("").to_string();
                    if g(x) != g(&r) {
                        parts.push((f, json!(g(x)), json!(g(&r))));
                    }
                }
                if norm_list(&x["groups"]) != norm_list(&r["groups"]) {
                    parts.push(("groups", x["groups"].clone(), r["groups"].clone()));
                }
                if norm_map(&x["extra"]) != norm_map(&r["extra"]) {
                    parts.push(("extra", x["extra"].clone(), r["extra"].clone()));
                }
            }
            if norm_map(&x["remaining"]) != norm_map(&r["remaining"]) {
                parts.push(("remaining", x["remaining"].clone(), r["remaining"].clone()));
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
    for k in known.as_object().unwrap().keys() {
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

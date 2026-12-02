//! Differential test against the real upstream service-account authenticator
//! (`conformance/oracle/authn/oracle.go`: `serviceaccount.JWTTokenAuthenticator`
//! and `NewValidator`). The Go program mints each token (RSA, deterministic) and
//! authenticates it; Rust authenticates the same token string with
//! `TokenManager::authenticate_token_observed` followed by the middleware's
//! `validate_service_account_token` over a seeded `MemoryStorage`.
//! Compared: authenticated, error text, user name/uid/extra, audiences.
//! `ORACLE_DUMP=<path>` writes every mismatch (blank `known-divergences.json`
//! first) instead of failing.

use kubernetes_rs_common::auth::{ServiceAccountOptions, TokenManager, UserInfo};
use kubernetes_rs_common::resources::{Node, Pod, Secret, ServiceAccount};
use kubernetes_rs_middleware::{validate_service_account_token, AuthObservations};
use kubernetes_rs_storage::{build_key, MemoryStorage, Storage, StorageBackend};
use serde_json::{json, Value};
use std::path::PathBuf;
use std::sync::Arc;

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/authn")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

async fn seed<T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync>(
    mem: &MemoryStorage,
    plural: &str,
    kind: &str,
    objs: &Value,
) {
    for o in objs.as_array().unwrap() {
        let ns = o["namespace"].as_str().filter(|n| !n.is_empty());
        let mut meta = json!({
            "name": o["name"], "uid": o["uid"],
        });
        if let Some(ns) = ns {
            meta["namespace"] = json!(ns);
        }
        if o["deleted"].as_bool() == Some(true) {
            meta["deletionTimestamp"] = json!("2000-01-01T00:00:00Z");
        }
        if o["terminating"].as_bool() == Some(true) {
            meta["deletionTimestamp"] = json!("2100-01-01T00:00:00Z");
        }
        let typed: T =
            serde_json::from_value(json!({"apiVersion": "v1", "kind": kind, "metadata": meta}))
                .unwrap();
        mem.create(&build_key(plural, ns, o["name"].as_str().unwrap()), &typed)
            .await
            .unwrap();
    }
}

fn strs(v: &Value) -> Vec<String> {
    v.as_array()
        .map(|a| a.iter().map(|s| s.as_str().unwrap().to_string()).collect())
        .unwrap_or_default()
}

/// (authenticated, error, user, uid, extra, audiences)
async fn rust(keys: &Value, tmp: &std::path::Path, c: &Value, token: &str) -> Value {
    let key_file = tmp.join("sa.pub");
    std::fs::write(&key_file, keys["publicKeys"]["main"].as_str().unwrap()).unwrap();
    let opts = ServiceAccountOptions {
        key_files: vec![key_file.to_string_lossy().into_owned()],
        issuers: strs(&c["issuers"]),
        api_audiences: strs(&c["implicitAuds"]),
        signing_key_file: None,
        ..Default::default()
    };
    // `validate` demands a signing key alongside the issuers; the test only
    // verifies, so skip the flag-set validation and apply the pieces.
    let tm = TokenManager::new_rsa(
        keys["keys"]["main"].as_str().unwrap().as_bytes(),
        keys["publicKeys"]["main"].as_str().unwrap().as_bytes(),
    )
    .unwrap()
    .with_service_account_options(&ServiceAccountOptions {
        signing_key_file: Some({
            let p = tmp.join("sa.key");
            std::fs::write(&p, keys["keys"]["main"].as_str().unwrap()).unwrap();
            p.to_string_lossy().into_owned()
        }),
        ..opts
    })
    .unwrap();

    let mem = Arc::new(MemoryStorage::new());
    seed::<ServiceAccount>(
        &mem,
        "serviceaccounts",
        "ServiceAccount",
        &c["serviceAccounts"],
    )
    .await;
    seed::<Pod>(&mem, "pods", "Pod", &c["pods"]).await;
    seed::<Secret>(&mem, "secrets", "Secret", &c["secrets"]).await;
    seed::<Node>(&mem, "nodes", "Node", &c["nodes"]).await;
    let storage = StorageBackend::Memory(mem);

    let requested: Option<Vec<String>> = c["requestedAuds"]
        .as_array()
        .map(|_| strs(&c["requestedAuds"]));
    let mut obs = AuthObservations::default();
    let authn = tm.authenticate_token_observed(token, requested.as_deref(), &mut |_| {});
    let res = match authn {
        Ok((claims, matched)) => {
            match validate_service_account_token(
                &storage,
                token,
                &claims,
                tm.service_account_lookup(),
                &mut obs,
            )
            .await
            {
                Ok(()) => Ok((claims, matched)),
                Err(e) => Err(e),
            }
        }
        Err(e) => Err(e.to_string()),
    };
    match res {
        Ok((claims, matched)) => {
            let u = UserInfo::from_service_account_claims(&claims);
            let mut extra = serde_json::Map::new();
            for (k, v) in &u.extra {
                extra.insert(k.clone(), json!(v));
            }
            // The union adds system:authenticated after the authenticator.
            let groups: Vec<&String> = u
                .groups
                .iter()
                .filter(|g| *g != "system:authenticated")
                .collect();
            json!({"authenticated": true, "user": u.username, "uid": u.uid,
                   "groups": groups, "extra": extra, "audiences": matched})
        }
        Err(e) => {
            // `AuthenticateToken` returns `(nil, false, nil)` for a token that
            // is not ours (`hasCorrectIssuer`); the filter reads that as "not
            // authenticated", not an error (middleware: `sa_errored`).
            let e = if tm.has_correct_issuer(token) {
                e.strip_prefix("Authentication error: Invalid token: ")
                    .unwrap_or(&e)
                    .to_string()
            } else {
                String::new()
            };
            json!({"authenticated": false, "error": e})
        }
    }
}

#[tokio::test]
async fn service_account_authn_matches_upstream() {
    let input = read("cases.json");
    let expected = read("expected.json");
    let known = read("known-divergences.json");
    let known = known.as_object().cloned().unwrap_or_default();
    let tmp = tempfile::tempdir().unwrap();
    let mut seen = std::collections::BTreeSet::new();
    let mut failures = Vec::new();
    for (c, x) in input["cases"]
        .as_array()
        .unwrap()
        .iter()
        .zip(expected.as_array().unwrap())
    {
        let id = c["id"].as_str().unwrap();
        assert_eq!(x["id"], c["id"]);
        let token = x["token"].as_str().unwrap();
        let r = rust(&input, tmp.path(), c, token).await;
        let up = |k: &str| x.get(k).cloned().unwrap_or(Value::Null);
        let empty = |v: Value| if v.is_null() { json!([]) } else { v };
        let mut parts: Vec<(&str, Value, Value)> = Vec::new();
        let ua = x["authenticated"].as_bool().unwrap();
        if ua != r["authenticated"].as_bool().unwrap() {
            parts.push(("authenticated", json!(ua), r["authenticated"].clone()));
        }
        if ua {
            for (part, k) in [("user", "user"), ("uid", "uid")] {
                let (u, v) = (up(k), r[k].clone());
                if u != v && !(u.is_null() && v == json!("")) {
                    parts.push((part, u, v));
                }
            }
            for (part, k) in [("groups", "groups"), ("audiences", "audiences")] {
                let (u, v) = (empty(up(k)), empty(r[k].clone()));
                if u != v {
                    parts.push((part, u, v));
                }
            }
            let (u, v) = (up("extra"), r["extra"].clone());
            let norm = |v: Value| if v.is_null() { json!({}) } else { v };
            if norm(u.clone()) != norm(v.clone()) {
                parts.push(("extra", u, v));
            }
        } else {
            // Upstream reports `(nil, false, nil)` for "not our token" and an
            // error otherwise; compare the error text.
            let u = x["error"].as_str().unwrap_or("");
            let v = r["error"].as_str().unwrap_or("");
            if u != v {
                parts.push(("error", json!(u), json!(v)));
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

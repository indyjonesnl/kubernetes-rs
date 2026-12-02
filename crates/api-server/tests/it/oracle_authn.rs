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

/// The `TokenManager` (trusting `verifyKeys`) and the seeded storage of a case.
async fn setup(
    keys: &Value,
    tmp: &std::path::Path,
    c: &Value,
) -> Result<(TokenManager, StorageBackend), String> {
    // `verifyKeys` (default `["main"]`) are the trusted public keys, one
    // `--service-account-key-file` each, in order (RSA, ECDSA P-256/384/521).
    let verify: Vec<String> = c["verifyKeys"]
        .as_array()
        .map(|_| strs(&c["verifyKeys"]))
        .unwrap_or_else(|| vec!["main".to_string()]);
    let key_files: Vec<String> = verify
        .iter()
        .enumerate()
        .map(|(i, name)| {
            let f = tmp.join(format!("sa{i}.pub"));
            std::fs::write(&f, keys["publicKeys"][name].as_str().unwrap()).unwrap();
            f.to_string_lossy().into_owned()
        })
        .collect();
    let opts = ServiceAccountOptions {
        key_files,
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
    // A key file Rust cannot load (P-521) fails at startup; the message is
    // pinned with the temp dir masked.
    .map_err(|e| {
        e.to_string()
            .replace(&tmp.to_string_lossy().into_owned(), "<tmp>")
    })?;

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
    Ok((tm, StorageBackend::Memory(mem)))
}

/// (authenticated, error, user, uid, extra, audiences)
async fn rust(keys: &Value, tmp: &std::path::Path, c: &Value, token: &str) -> Value {
    let (tm, storage) = match setup(keys, tmp, c).await {
        Ok(v) => v,
        Err(e) => return json!({"authenticated": false, "error": format!("setup: {e}")}),
    };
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
            let e = tm.authenticator_error_text(token, &e);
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
    for k in known.keys().filter(|k| !k.contains("#tokenreview-")) {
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

/// `tokenreview.REST.Create` (the Go `tokenReview` block of the oracle): the
/// registry over the bearer-token request authenticator.
#[tokio::test]
async fn token_review_matches_upstream() {
    use kubernetes_rs_api_server::handlers::authentication::token_review_status;
    let input = read("cases.json");
    let expected = read("expected.json");
    let tmp = tempfile::tempdir().unwrap();
    let known = read("known-divergences.json");
    let known = known.as_object().cloned().unwrap_or_default();
    let mut seen = std::collections::BTreeSet::new();
    let mut failures = Vec::new();
    for (c, x) in input["cases"]
        .as_array()
        .unwrap()
        .iter()
        .zip(expected.as_array().unwrap())
    {
        let id = c["id"].as_str().unwrap();
        let token = x["token"].as_str().unwrap();
        let (tm, storage) = match setup(&input, tmp.path(), c).await {
            Ok(v) => v,
            Err(e) => {
                let key = format!("{id}#tokenreview-setup");
                let rust = json!(format!("setup: {e}"));
                match known.get(&key) {
                    Some(k) => {
                        assert_eq!(&rust, &k["rust"], "known divergence {key} changed");
                        seen.insert(key);
                    }
                    None => failures
                        .push(json!({"id": key, "upstream": x["tokenReview"], "rust": rust})),
                }
                continue;
            }
        };
        let spec_auds = strs(&c["requestedAuds"]);
        let got = token_review_status(&tm, &storage, token, &spec_auds).await;
        let up = &x["tokenReview"];
        let mut parts: Vec<(&str, Value, Value)> = Vec::new();
        match got {
            Err(e) => {
                let msg = e.to_string();
                let code = e.status_code();
                if up["apiError"].as_str() != Some(&msg) || up["apiCode"] != json!(code) {
                    parts.push((
                        "api-error",
                        up.clone(),
                        json!({"message": msg, "code": code}),
                    ));
                }
            }
            Ok((st, _)) => {
                if let Some(api) = up["apiError"].as_str() {
                    parts.push(("api-error", json!(api), json!("no error")));
                    continue_push(&mut failures, &known, &mut seen, id, parts);
                    continue;
                }
                let ua = up["authenticated"].as_bool().unwrap_or(false);
                if ua != st.authenticated.unwrap_or(false) {
                    parts.push(("authenticated", json!(ua), json!(st.authenticated)));
                }
                let (ue, re) = (
                    up["error"].as_str().unwrap_or(""),
                    st.error.clone().unwrap_or_default(),
                );
                if ue != re {
                    parts.push(("error", json!(ue), json!(re)));
                }
                let (ua_, ra) = (
                    strs(&up["audiences"]),
                    st.audiences.clone().unwrap_or_default(),
                );
                if ua_ != ra {
                    parts.push(("audiences", json!(ua_), json!(ra)));
                }
                if ua {
                    let u = st.user.clone().unwrap_or_default();
                    let name = u.username.clone().unwrap_or_default();
                    if up["user"].as_str().unwrap_or("") != name {
                        parts.push(("user", up["user"].clone(), json!(name)));
                    }
                    if up["uid"].as_str().unwrap_or("") != u.uid.clone().unwrap_or_default() {
                        parts.push(("uid", up["uid"].clone(), json!(u.uid)));
                    }
                    let groups: Vec<String> = u
                        .groups
                        .clone()
                        .unwrap_or_default()
                        .into_iter()
                        .filter(|g| g != "system:authenticated")
                        .collect();
                    if strs(&up["groups"]) != groups {
                        parts.push(("groups", up["groups"].clone(), json!(groups)));
                    }
                    let extra = json!(u.extra.clone().unwrap_or_default());
                    let ue = if up["extra"].is_null() {
                        json!({})
                    } else {
                        up["extra"].clone()
                    };
                    if ue != extra {
                        parts.push(("extra", ue, extra));
                    }
                }
            }
        }
        continue_push(&mut failures, &known, &mut seen, id, parts);
    }
    for k in known.keys().filter(|k| k.contains("#tokenreview-")) {
        assert!(seen.contains(k), "stale known divergence: {k}");
    }
    assert!(
        failures.is_empty(),
        "{} TokenReview divergences; first: {}",
        failures.len(),
        serde_json::to_string_pretty(&failures[0]).unwrap()
    );
}

fn continue_push(
    failures: &mut Vec<Value>,
    known: &serde_json::Map<String, Value>,
    seen: &mut std::collections::BTreeSet<String>,
    id: &str,
    parts: Vec<(&str, Value, Value)>,
) {
    for (part, u, r) in parts {
        let key = format!("{id}#tokenreview-{part}");
        if let Some(k) = known.get(&key) {
            assert_eq!(&r, &k["rust"], "known divergence {key} changed");
            seen.insert(key);
        } else {
            failures.push(json!({"id": key, "upstream": u, "rust": r}));
        }
    }
}

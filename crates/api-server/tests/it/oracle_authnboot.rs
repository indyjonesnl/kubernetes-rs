//! Differential test against the real upstream bootstrap-token authenticator
//! (`conformance/oracle/authnboot/oracle.go`:
//! `plugin/pkg/auth/authenticator/token/bootstrap`). Each case is a bearer
//! token plus optionally one Secret in the lister; compared: ok, error, user
//! name and groups. `ORACLE_DUMP=<path>` writes every mismatch (blank
//! `known-divergences.json` first) instead of failing.

use kubernetes_rs_api_server::bootstrap_token_authenticator::BootstrapTokenAuthenticator;
use kubernetes_rs_common::resources::Secret;
use kubernetes_rs_storage::{build_key, MemoryStorage, Storage};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/authnboot")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

#[tokio::test]
async fn bootstrap_token_authn_matches_upstream() {
    let cases = read("cases.json");
    let expected = read("expected.json");
    let known = read("known-divergences.json");
    let mut failures: Vec<Value> = vec![];
    let mut seen = std::collections::BTreeSet::new();

    for (case, exp) in cases
        .as_array()
        .unwrap()
        .iter()
        .zip(expected.as_array().unwrap())
    {
        let id = case["id"].as_str().unwrap();
        assert_eq!(exp["id"], case["id"]);
        let st = MemoryStorage::new();
        if let Some(s) = case["secret"].as_object() {
            let ns = s["namespace"].as_str().unwrap();
            let name = s["name"].as_str().unwrap();
            let mut sec = Secret::new(name, ns);
            sec.secret_type =
                Some(s["type"].as_str().unwrap().to_string()).filter(|t| !t.is_empty());
            sec.data = s["data"].as_object().map(|d| {
                d.iter()
                    .map(|(k, v)| (k.clone(), v.as_str().unwrap().as_bytes().to_vec()))
                    .collect::<HashMap<_, _>>()
            });
            if s["deleted"].as_bool().unwrap() {
                sec.metadata.deletion_timestamp = Some(chrono::Utc::now());
            }
            st.create(&build_key("secrets", Some(ns), name), &sec)
                .await
                .unwrap();
        }
        let got = BootstrapTokenAuthenticator::new(&st)
            .authenticate_token(case["token"].as_str().unwrap())
            .await;
        let (ok, err, user, groups) = match got {
            Ok(Some(u)) => (true, String::new(), u.username, u.groups),
            Ok(None) => (false, String::new(), String::new(), vec![]),
            Err(e) => (false, e.to_string(), String::new(), vec![]),
        };
        let mut parts: Vec<(&str, Value, Value)> = vec![];
        let eok = exp["ok"].as_bool().unwrap_or(false);
        if eok != ok {
            parts.push(("ok", json!(eok), json!(ok)));
        }
        let eerr = exp["error"].as_str().unwrap_or("");
        if eerr != err {
            parts.push(("error", json!(eerr), json!(err)));
        }
        if eok && ok {
            let euser = exp["user"].as_str().unwrap_or("");
            if euser != user {
                parts.push(("user", json!(euser), json!(user)));
            }
            if exp["groups"] != json!(groups) {
                parts.push(("groups", exp["groups"].clone(), json!(groups)));
            }
        }
        for (part, u, r) in parts {
            let key = format!("{id}#{part}");
            if let Some(k) = known.get(&key) {
                assert_eq!(&r, &k["rust"], "known divergence {key} changed");
                seen.insert(key);
            } else {
                failures.push(json!({"id": key, "upstream": u, "rust": r}));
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

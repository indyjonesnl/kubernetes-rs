//! Differential test against the real upstream x509 authenticator pieces
//! (`conformance/oracle/authnx509/oracle.go`: `CommonNameUserConversion` and
//! `Verifier.verifySubject`). Each case is a certificate subject (ordered RDN
//! attributes with explicit ASN.1 string types) built into a deterministic
//! self-signed certificate by Go; the DER is stored in `expected.json` so Rust
//! converts the very same bytes. Compared: ok, error, user, uid, groups,
//! credential-id and the allowed-common-names verdict. Certificates Go itself
//! refuses to parse must not authenticate in Rust either.
//! `ORACLE_DUMP=<path>` writes every mismatch (blank `known-divergences.json`
//! first) instead of failing.

use base64::Engine;
use kubernetes_rs_middleware::secure_serving::authn::{
    common_name_user_conversion, verify_subject,
};
use serde_json::{json, Value};
use std::path::PathBuf;

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/authnx509")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

#[test]
fn x509_authn_matches_upstream() {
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
        let der = base64::engine::general_purpose::STANDARD
            .decode(exp["der"].as_str().unwrap())
            .unwrap();
        let allowed: Vec<String> = case["allowed"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s.as_str().unwrap().to_string())
            .collect();
        let mut parts: Vec<(&str, Value, Value)> = vec![];

        let got = common_name_user_conversion(std::slice::from_ref(&der));
        if exp.get("parseError").is_some() {
            // Go refuses the certificate; it must not authenticate here.
            if matches!(got, Ok(Some(_))) {
                parts.push(("parse-error-authenticated", json!(false), json!(true)));
            }
        } else {
            let (ok, err, user, uid, groups, extra) = match &got {
                Ok(Some(r)) => (
                    true,
                    String::new(),
                    r.user.username.clone(),
                    r.user.uid.clone(),
                    r.user.groups.clone(),
                    r.user.extra.clone(),
                ),
                Ok(None) => (
                    false,
                    String::new(),
                    String::new(),
                    String::new(),
                    vec![],
                    Default::default(),
                ),
                Err(e) => (
                    false,
                    e.clone(),
                    String::new(),
                    String::new(),
                    vec![],
                    Default::default(),
                ),
            };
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
                let euid = exp["uid"].as_str().unwrap_or("");
                if euid != uid {
                    parts.push(("uid", json!(euid), json!(uid)));
                }
                if exp["groups"] != json!(groups) {
                    parts.push(("groups", exp["groups"].clone(), json!(groups)));
                }
                if exp["extra"] != json!(extra) {
                    parts.push(("extra", exp["extra"].clone(), json!(extra)));
                }
            }
            let ev = exp["verifySubject"].as_str().unwrap_or("");
            let rv = verify_subject(&der, &allowed).err().unwrap_or_default();
            if ev != rv {
                parts.push(("verifySubject", json!(ev), json!(rv)));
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

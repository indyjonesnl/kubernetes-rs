//! Differential test against the upstream PATCH handler's patchers
//! (`conformance/oracle/patch/oracle.go`): JSON patch, JSON merge patch and the
//! strategic-merge step, with the handler's error mapping. The Rust side runs
//! the same pipeline as `endpoints::handlers::patch`: decode the patch text,
//! `apply_patch_with_schema`, `patch_error`, then the Status the error becomes.
//!
//! The result object is compared exactly (key order aside). Statuses compare
//! code, reason and `details`; the free-text `message` of a decode failure is
//! Go's `encoding/json` wording and is compared only when both sides agree on
//! everything else (a differing message is its own pinned part).
//! `ORACLE_DUMP=<path>` writes every mismatch (with `known-divergences.json`
//! blanked) instead of failing.

use axum::response::IntoResponse;
use kubernetes_rs_api_server::endpoints::handlers::patch::{decode_patch_document, patch_error};
use kubernetes_rs_api_server::patch::{apply_patch_with_body, PatchSchema, PatchType};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/patch")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

/// The oracle decodes without a validation directive (`Ignore`), so a merge
/// patch that is not JSON is `Invalid JSON Patch`.
fn ignore() -> HashMap<String, String> {
    HashMap::from([("fieldValidation".to_string(), "Ignore".to_string())])
}

async fn status_of(e: kubernetes_rs_common::Error) -> Value {
    let resp = e.into_response();
    let code = resp.status().as_u16();
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let mut v: Value = serde_json::from_slice(&body).unwrap();
    // Go's ErrorToAPIStatus leaves `status`/`metadata`; keep what both emit.
    v["code"] = json!(code);
    v
}

/// `(ok, result|status)` for the Rust pipeline.
async fn rust(c: &Value) -> (bool, Value) {
    let typ = c["type"].as_str().unwrap();
    let pt = match typ {
        "json" => PatchType::JsonPatch,
        "merge" => PatchType::JsonMergePatch,
        _ => PatchType::StrategicMergePatch,
    };
    let text = c["patch"].as_str().unwrap();
    let body = match c["repeat"].as_u64() {
        Some(n) if n > 0 => format!("[{}{}]", format!("{text},").repeat(n as usize - 1), text),
        _ => text.to_string(),
    };
    let patch = match decode_patch_document(&ignore(), &pt, body.as_bytes()) {
        Ok(p) => p,
        Err(e) => return (false, status_of(e).await),
    };
    let schema = PatchSchema::for_kind(
        c["group"].as_str().unwrap(),
        c["version"].as_str().unwrap(),
        c["kind"].as_str().unwrap(),
    );
    match apply_patch_with_body(
        &c["original"],
        &patch,
        Some(body.as_bytes()),
        pt.clone(),
        schema.as_ref(),
    ) {
        Ok(v) => (true, v),
        Err(e) => (false, status_of(patch_error(e, &pt)).await),
    }
}

/// The comparable part of a Status.
fn shape(s: &Value) -> Value {
    json!({"code": s["code"], "reason": s["reason"], "details": s["details"]})
}

#[tokio::test]
async fn patch_matches_upstream() {
    let cases = read("cases.json");
    let expected = read("expected.json");
    let known = read("known-divergences.json");
    let known = known.as_object().cloned().unwrap_or_default();
    let mut seen = std::collections::BTreeSet::new();
    let mut failures = Vec::new();
    let cases = cases.as_array().unwrap();
    let expected = expected.as_array().unwrap();
    assert_eq!(
        cases.len(),
        expected.len(),
        "oracle case count differs from expected output"
    );
    for (c, x) in cases.iter().zip(expected) {
        let id = c["id"].as_str().unwrap();
        assert_eq!(x["id"], c["id"]);
        assert!(x["error"].is_null(), "oracle error: {}", x["error"]);
        let (ok, got) = rust(c).await;
        let up_ok = x["ok"].as_bool().unwrap_or(false);
        let mut parts: Vec<(&str, Value, Value)> = Vec::new();
        if ok != up_ok {
            parts.push(("outcome", json!(up_ok), json!(ok)));
            let up = if up_ok {
                x["result"].clone()
            } else {
                shape(&x["status"])
            };
            let rs = if ok { got } else { shape(&got) };
            parts.push(("detail", up, rs));
        } else if ok {
            if got != x["result"] {
                parts.push(("result", x["result"].clone(), got));
            }
        } else {
            if shape(&got) != shape(&x["status"]) {
                parts.push(("status", shape(&x["status"]), shape(&got)));
            } else if got["message"] != x["status"]["message"] {
                parts.push((
                    "message",
                    x["status"]["message"].clone(),
                    got["message"].clone(),
                ));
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

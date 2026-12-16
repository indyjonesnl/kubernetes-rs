//! Differential test of served discovery documents against the real Go
//! kube-apiserver. Inputs, expected outputs and known divergences live in
//! `conformance/oracle/discovery/` (see its ORACLE.md); expected.json is
//! produced by real Go via `conformance/oracle/regen.sh discovery`.
//!
//! Every request in expected.json (`GET /api`, `/apis`, `/apis/<g>`,
//! `/apis/<g>/<v>`, plus aggregated discovery v2 on `/api` and `/apis`) is
//! replayed against the real router and the documents are compared leaf by
//! leaf. Lists of named objects (groups, versions, resources, subresources,
//! aggregated items) are keyed by name so a mismatch pins one field of one
//! resource, and their order is compared separately.
//!
//! Set `ORACLE_DUMP=<path>` to write every mismatch (id, upstream, rust) as
//! JSON instead of failing, to triage new divergences.

use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/discovery")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

/// Identity of an element of a list of objects: the field that names it in
/// `APIGroupList.groups` (`name`), `APIGroup.versions` (`groupVersion`),
/// `APIResourceList.resources` (`name`), `APIGroupDiscoveryList.items`
/// (`metadata.name`), `.versions` (`version`), `.resources` (`resource`) and
/// `.subresources` (`subresource`).
fn identity(v: &Value) -> Option<String> {
    let o = v.as_object()?;
    for k in ["name", "groupVersion", "version", "resource", "subresource"] {
        if let Some(s) = o.get(k).and_then(Value::as_str) {
            return Some(s.to_string());
        }
    }
    // `metadata.name` is `omitempty` upstream, so the core group item has `metadata: {}`.
    let meta = o.get("metadata")?.as_object()?;
    Some(
        meta.get("name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
    )
}

/// Flattens a document into `pointer -> leaf`. Lists of named objects use the
/// name in the pointer and add a `<ptr>#order` entry with the names in order.
fn flatten(ptr: &str, v: &Value, out: &mut BTreeMap<String, Value>) {
    match v {
        Value::Object(m) => {
            if m.is_empty() {
                out.insert(ptr.to_string(), v.clone());
            }
            for (k, vv) in m {
                flatten(&format!("{ptr}/{k}"), vv, out);
            }
        }
        Value::Array(a) if !a.is_empty() && a.iter().all(|e| identity(e).is_some()) => {
            let names: Vec<Value> = a.iter().map(|e| json!(identity(e).unwrap())).collect();
            out.insert(format!("{ptr}#order"), Value::Array(names));
            for e in a {
                flatten(&format!("{ptr}[{}]", identity(e).unwrap()), e, out);
            }
        }
        _ => {
            out.insert(ptr.to_string(), v.clone());
        }
    }
}

fn absent() -> Value {
    json!("<absent>")
}

/// Shortest prefix of `key` that ends a list element (`...[name]`) and under
/// which `other` has no entry at all: the element exists on one side only.
fn missing_element(key: &str, other: &BTreeMap<String, Value>) -> Option<String> {
    key.match_indices(']')
        .map(|(i, _)| &key[..=i])
        .find(|p| !other.keys().any(|k| k.starts_with(*p)))
        .map(str::to_string)
}

fn subtree(m: &BTreeMap<String, Value>, prefix: &str) -> Value {
    Value::Object(
        m.iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
    )
}

/// Mismatching leaves between two documents. An element present on one side
/// only is one entry at the element pointer (value = its flattened leaves).
fn diff(want: &Value, got: &Value) -> Vec<(String, Value, Value)> {
    let (mut w, mut g) = (BTreeMap::new(), BTreeMap::new());
    flatten("", want, &mut w);
    flatten("", got, &mut g);
    let mut keys: Vec<&String> = w.keys().chain(g.keys()).collect();
    keys.sort();
    keys.dedup();
    let mut out: Vec<(String, Value, Value)> = Vec::new();
    for k in keys {
        if out
            .last()
            .is_some_and(|(p, _, _)| p.ends_with(']') && k.starts_with(p.as_str()))
        {
            continue;
        }
        match (w.get(k), g.get(k)) {
            (Some(a), Some(b)) if a == b => {}
            (Some(a), Some(b)) => out.push((k.clone(), a.clone(), b.clone())),
            (Some(a), None) => match missing_element(k, &g) {
                Some(p) => out.push((p.clone(), subtree(&w, &p), absent())),
                None => out.push((k.clone(), a.clone(), absent())),
            },
            (None, Some(b)) => match missing_element(k, &w) {
                Some(p) => out.push((p.clone(), absent(), subtree(&g, &p))),
                None => out.push((k.clone(), absent(), b.clone())),
            },
            (None, None) => unreachable!(),
        }
    }
    out
}

/// True for a real `host:port` (IPv4, bracketed IPv6 or a hostname), the shape
/// `DefaultAddresses.ServerAddressByClientCIDRs` advertises. Anything else
/// (empty, free text) is NOT normalised, so it shows up as a mismatch.
fn is_host_port(s: &str) -> bool {
    if s.parse::<std::net::SocketAddr>().is_ok() {
        return true;
    }
    match s.rsplit_once(':') {
        Some((host, port)) => {
            !host.is_empty()
                && !host.contains(char::is_whitespace)
                && host
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '-')
                && port.parse::<u16>().is_ok()
        }
        None => false,
    }
}

/// `serverAddress` is where the server listens, so a valid `host:port` is a
/// placeholder in the fixture.
fn normalise(v: &mut Value) {
    match v {
        Value::Object(m) => {
            if let Some(Value::String(s)) = m.get_mut("serverAddress") {
                if is_host_port(s) {
                    *s = "<server-address>".into();
                }
            }
            for vv in m.values_mut() {
                normalise(vv);
            }
        }
        Value::Array(a) => a.iter_mut().for_each(normalise),
        _ => {}
    }
}

#[tokio::test]
async fn discovery_documents_match_upstream_oracle() {
    let expected = read("expected.json");
    let known = read("known-divergences.json");
    let exp = expected.as_array().unwrap();
    assert_eq!(
        exp.len(),
        55,
        "corpus size changed; regenerate and update this"
    );

    // The Go server advertises its `ExternalAddress` as the default
    // `serverAddress` (server/config.go:725); give this one a `host:port` too.
    let api = TestApiServer::builder()
        .token_manager(
            kubernetes_rs_common::auth::TokenManager::new(b"test-secret")
                .with_external_address("127.0.0.1:6443"),
        )
        .build();
    let mut mismatches: Vec<Value> = Vec::new();
    for e in exp {
        let path = e["path"].as_str().unwrap();
        let accept = e["accept"].as_str().unwrap_or("application/json");
        let (status, headers, _bytes, mut body) = api
            .send_with_headers("GET", path, &[("accept", accept)], None)
            .await;
        normalise(&mut body);
        let ct = headers
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        let id = |what: &str| format!("GET {path} [{}]|{what}", e["accept"].as_str().unwrap_or(""));
        let mut push = |what: String, up: Value, rs: Value| {
            mismatches.push(json!({"id": id(&what), "upstream": up, "rust": rs}));
        };
        if status.as_u16() as i64 != e["status"].as_i64().unwrap() {
            push("status".into(), e["status"].clone(), json!(status.as_u16()));
        }
        if e["status"] != 200 {
            // Error bodies are the errors oracle's subject; only the status counts.
            continue;
        }
        if ct != e["contentType"].as_str().unwrap_or("") {
            push("contentType".into(), e["contentType"].clone(), json!(ct));
        }
        for (ptr, up, rs) in diff(&e["body"], &body) {
            push(format!("body{ptr}"), up, rs);
        }
    }

    if let Ok(path) = std::env::var("ORACLE_DUMP") {
        std::fs::write(path, serde_json::to_string_pretty(&mismatches).unwrap()).unwrap();
        return;
    }

    let known: HashMap<String, &Value> = known
        .as_array()
        .unwrap()
        .iter()
        .map(|k| (k["id"].as_str().unwrap().to_string(), k))
        .collect();
    let mut failures = Vec::new();
    let mut seen = HashSet::new();
    for m in &mismatches {
        let id = m["id"].as_str().unwrap();
        match known.get(id) {
            // Narrow exception: Rust must still produce exactly the pinned output.
            Some(k) if k["rust"] == m["rust"] && k["upstream"] == m["upstream"] => {
                seen.insert(id.to_string());
            }
            Some(k) => failures.push(format!(
                "{id}: known divergence ({}) changed\n  upstream {}\n  rust     {}\n  pinned   {}",
                k["reason"], m["upstream"], m["rust"], k["rust"]
            )),
            None => failures.push(format!(
                "{id}\n  upstream {}\n  rust     {}",
                m["upstream"], m["rust"]
            )),
        }
    }
    for id in known.keys() {
        if !seen.contains(id) && !failures.iter().any(|f| f.starts_with(id.as_str())) {
            failures.push(format!(
                "{id}: now matches upstream, remove it from known-divergences.json"
            ));
        }
    }
    assert!(
        failures.is_empty(),
        "{} unexpected divergence(s):\n{}",
        failures.len(),
        failures.join("\n")
    );
}

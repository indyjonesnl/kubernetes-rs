//! Differential test against upstream `k8s.io/kube-aggregator`. Inputs, expected
//! outputs and known divergences live in `conformance/oracle/aggregator/` (see
//! its ORACLE.md); expected.json is produced by real Go via
//! `conformance/oracle/regen.sh aggregator`.
//!
//! Kinds (the Go side is `oracle.go`):
//! - `strategy`: APIService create/update/status strategy through
//!   `BeforeCreate`/`BeforeUpdate`
//! - `available`: the remote availability controller's Available condition
//! - `resolve`: the aggregator service resolvers
//! - `sorted`: `SortedByGroupAndVersion`
//! - `autoreg`: the autoregister controller's create/update/delete calls
//!
//! Each case is compared as `<id>#<part>` keys. `ORACLE_DUMP=<path>` writes
//! every mismatch (blank `known-divergences.json` first) instead of failing.

use async_trait::async_trait;
use axum::response::IntoResponse;
use kubernetes_rs_api_server::aggregator_mux::sorted_by_group_and_version;
use kubernetes_rs_api_server::autoregister::{
    APIServiceClient, AutoRegisterController, ClientError,
};
use kubernetes_rs_api_server::handlers::aggregator::{
    availability_discovery_request, AggregatorTarget,
};
use kubernetes_rs_api_server::registry::apiregistration::apiservice::{
    convert_to_internal, StatusStrategy, Strategy,
};
use kubernetes_rs_api_server::registry::metadata::HasMetadata;
use kubernetes_rs_api_server::registry::rest::{
    before_create, before_update, fill_object_meta_system_fields, with_group_kind, RequestContext,
};
use kubernetes_rs_api_server::service_resolver::{Routing, ServiceResolver};
use kubernetes_rs_common::resources::apiregistration::set_defaults_api_service;
use kubernetes_rs_common::resources::{APIService, EndpointSlice, Service};
use kubernetes_rs_controller_core::apiservice::{APIServiceAvailabilityController, DiscoveryProbe};
use kubernetes_rs_storage::memory::MemoryStorage;
use kubernetes_rs_storage::{build_key, Storage};
use serde_json::{json, Map, Value};
use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/aggregator")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

/// Drop nulls, `false`, `""`, `{}` and `[]` (Go omits them, Rust may not).
fn canon(v: &Value) -> Value {
    match v {
        Value::Object(m) => {
            let mut out = Map::new();
            for (k, x) in m {
                let c = canon(x);
                if !empty(&c) {
                    out.insert(k.clone(), c);
                }
            }
            Value::Object(out)
        }
        Value::Array(a) => Value::Array(a.iter().map(canon).collect()),
        o => o.clone(),
    }
}

fn empty(v: &Value) -> bool {
    match v {
        Value::Null | Value::Bool(false) => true,
        Value::String(s) => s.is_empty(),
        Value::Object(m) => m.is_empty(),
        Value::Array(a) => a.is_empty(),
        _ => false,
    }
}

fn strings(v: &Value) -> Vec<String> {
    v.as_array()
        .map(|a| a.iter().map(|s| s.as_str().unwrap().to_string()).collect())
        .unwrap_or_default()
}

/// One comparable piece of a case: `(part, upstream, rust)`.
type Part = (&'static str, Value, Value);

// ---------------------------------------------------------------- strategy

struct Outcome {
    kind: &'static str, // decode | invalid | ok
    status: Value,
    warnings: Vec<String>,
    object: Value,
}

fn mask_condition_times(o: &mut Value) {
    if let Some(cs) = o
        .pointer_mut("/status/conditions")
        .and_then(Value::as_array_mut)
    {
        for c in cs {
            if let Some(m) = c.as_object_mut() {
                m.remove("lastTransitionTime");
            }
        }
    }
}

async fn strategy_rust(c: &Value) -> Outcome {
    let decode_fail = || Outcome {
        kind: "decode",
        status: Value::Null,
        warnings: vec![],
        object: Value::Null,
    };
    let op = c["op"].as_str().unwrap();
    let ctx = RequestContext::new(None).with_group_version("apiregistration.k8s.io", "v1");
    let Ok(mut obj) = serde_json::from_value::<APIService>(c["object"].clone()) else {
        return decode_fail();
    };
    convert_to_internal(&mut obj);
    let res = match op {
        "create" => {
            fill_object_meta_system_fields(obj.metadata_mut());
            before_create(&Strategy, &ctx, &mut obj).await
        }
        _ => {
            let Ok(mut old) = serde_json::from_value::<APIService>(c["old"].clone()) else {
                return decode_fail();
            };
            convert_to_internal(&mut old);
            fill_object_meta_system_fields(old.metadata_mut());
            old.metadata_mut().resource_version = Some("1".to_string());
            if obj.metadata().uid.is_empty() {
                obj.metadata_mut().uid = old.metadata().uid.clone();
            }
            if obj
                .metadata()
                .resource_version
                .as_deref()
                .is_none_or(str::is_empty)
            {
                obj.metadata_mut().resource_version = Some("1".to_string());
            }
            if op == "update" {
                before_update(&Strategy, &ctx, &mut obj, &old).await
            } else {
                before_update(&StatusStrategy, &ctx, &mut obj, &old).await
            }
        }
    };
    let warnings = ctx.warnings();
    match res {
        Ok(()) => {
            let mut o = serde_json::to_value(&obj).unwrap();
            if let Some(m) = o.get_mut("metadata").and_then(Value::as_object_mut) {
                m.remove("uid");
                m.remove("creationTimestamp");
            }
            mask_condition_times(&mut o);
            Outcome {
                kind: "ok",
                status: Value::Null,
                warnings,
                object: canon(&o),
            }
        }
        Err(e) => {
            let e = with_group_kind(e, "apiregistration.k8s.io", &obj);
            let resp = e.into_response();
            let code = resp.status().as_u16();
            let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap();
            let body: Value = serde_json::from_slice(&body).unwrap();
            let mut status = canon(&body);
            status["code"] = json!(code);
            Outcome {
                kind: "invalid",
                status,
                warnings,
                object: Value::Null,
            }
        }
    }
}

fn strategy_upstream(x: &Value) -> Outcome {
    if x["ok"].as_bool().unwrap() {
        return Outcome {
            kind: "ok",
            status: Value::Null,
            warnings: strings(&x["warnings"]),
            object: canon(&x["object"]),
        };
    }
    if x["error"].as_str().is_some_and(|e| e.starts_with("decode")) {
        return Outcome {
            kind: "decode",
            status: Value::Null,
            warnings: vec![],
            object: Value::Null,
        };
    }
    assert!(x["error"].is_null(), "oracle error: {}", x["error"]);
    Outcome {
        kind: "invalid",
        status: canon(&x["status"]),
        warnings: strings(&x["warnings"]),
        object: Value::Null,
    }
}

async fn strategy_parts(c: &Value, x: &Value) -> Vec<Part> {
    let up = strategy_upstream(x);
    let rs = strategy_rust(c).await;
    let mut parts: Vec<Part> = Vec::new();
    if up.kind != rs.kind {
        parts.push(("outcome", json!(up.kind), json!(rs.kind)));
    } else {
        if up.status != rs.status {
            parts.push(("status", up.status, rs.status));
        }
        if up.object != rs.object {
            parts.push(("object", up.object, rs.object));
        }
    }
    if up.warnings != rs.warnings {
        parts.push(("warnings", json!(up.warnings), json!(rs.warnings)));
    }
    parts
}

// --------------------------------------------------------------- available

/// A backend that answers every connection with `status`; `"refused"` binds
/// and drops the listener so the connect fails.
async fn backend(kind: &str) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    if kind == "refused" {
        return port;
    }
    let status: u16 = if kind == "ok" {
        200
    } else {
        kind.trim_start_matches("status_").parse().unwrap()
    };
    tokio::spawn(async move {
        loop {
            let Ok((mut s, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let _ = s.read(&mut buf).await;
                let loc = if status / 100 == 3 {
                    "Location: /elsewhere\r\n"
                } else {
                    ""
                };
                let resp = format!("HTTP/1.1 {status} X\r\n{loc}Content-Length: 0\r\n\r\n");
                let _ = s.write_all(resp.as_bytes()).await;
            });
        }
    });
    port
}

async fn put<T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync>(
    storage: &MemoryStorage,
    resource: &str,
    ns: Option<&str>,
    name: &str,
    v: &Value,
) {
    let obj: T = serde_json::from_value(v.clone()).unwrap();
    storage
        .create::<T>(&build_key(resource, ns, name), &obj)
        .await
        .unwrap();
}

fn mask_backend(s: &str) -> String {
    let mut out = String::new();
    let b = s.as_bytes();
    let mut i = 0;
    while i < b.len() {
        if s[i..].starts_with("127.0.0.1:") {
            out.push_str("<backend>");
            i += "127.0.0.1:".len();
            while i < b.len() && b[i].is_ascii_digit() {
                i += 1;
            }
        } else {
            let ch = s[i..].chars().next().unwrap();
            out.push(ch);
            i += ch.len_utf8();
        }
    }
    out
}

async fn available_rust(c: &Value) -> Value {
    let storage = Arc::new(MemoryStorage::new());
    let mut svc: APIService = serde_json::from_value(c["apiservice"].clone()).unwrap();
    set_defaults_api_service(&mut svc);
    let name = svc.metadata.name.clone();
    storage
        .create::<APIService>(&build_key("apiservices", None, &name), &svc)
        .await
        .unwrap();
    for s in c["services"].as_array().unwrap() {
        let ns = s["metadata"]["namespace"].as_str().unwrap();
        let n = s["metadata"]["name"].as_str().unwrap();
        put::<Service>(&storage, "services", Some(ns), n, s).await;
    }
    for s in c["endpointslices"].as_array().unwrap() {
        let ns = s["metadata"]["namespace"].as_str().unwrap();
        let n = s["metadata"]["name"].as_str().unwrap();
        put::<EndpointSlice>(&storage, "endpointslices", Some(ns), n, s).await;
    }
    let kind = c["backend"].as_str().unwrap_or("none");
    let controller = if kind == "none" {
        APIServiceAvailabilityController::new(storage.clone())
    } else {
        let port = backend(kind).await;
        let probe: DiscoveryProbe = Arc::new(move |as_json: Value| {
            Box::pin(async move {
                let target = AggregatorTarget {
                    host: "127.0.0.1".to_string(),
                    port,
                    insecure_skip_tls_verify: true,
                    ca_bundle: None,
                    scheme: "http",
                    server_name: None,
                };
                let g = |p: &str| {
                    as_json
                        .pointer(p)
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string()
                };
                availability_discovery_request(
                    &target,
                    &g("/metadata/name"),
                    &g("/spec/group"),
                    &g("/spec/version"),
                )
                .await
            })
        });
        APIServiceAvailabilityController::with_discovery_probe(storage.clone(), probe)
    };
    let _ = controller.reconcile(&name).await;
    let got: APIService = storage
        .get(&build_key("apiservices", None, &name))
        .await
        .unwrap();
    match got
        .status
        .conditions
        .iter()
        .find(|c| c.type_ == "Available")
    {
        None => Value::Null,
        Some(cd) => json!({
            "type": cd.type_, "status": cd.status, "reason": cd.reason,
            "message": mask_backend(&cd.message),
        }),
    }
}

/// The OS error text after the URL is Go's (`dial tcp ...: connect: connection
/// refused`); only the part Kubernetes writes is compared for a refused backend.
fn trim_os_error(cond: &mut Value) {
    let Some(msg) = cond.get("message").and_then(Value::as_str) else {
        return;
    };
    let prefix = "failing or missing response from http://<backend>/apis/remote.group/v1: ";
    if msg.starts_with(prefix) {
        cond["message"] = json!(prefix);
    }
}

async fn available_parts(c: &Value, x: &Value) -> Vec<Part> {
    assert!(x["error"].is_null(), "oracle error: {}", x["error"]);
    let mut up = x["condition"].clone();
    let mut rs = available_rust(c).await;
    if c["backend"] == "refused" {
        trim_os_error(&mut up);
        trim_os_error(&mut rs);
    }
    if up != rs {
        vec![("condition", up, rs)]
    } else {
        vec![]
    }
}

// ----------------------------------------------------------------- resolve

fn go_url(host: &str, port: u16) -> String {
    if host.contains(':') {
        format!("https://[{host}]:{port}")
    } else {
        format!("https://{host}:{port}")
    }
}

async fn resolve_rust(c: &Value) -> Value {
    let storage = MemoryStorage::new();
    for s in c["services"].as_array().unwrap() {
        let ns = s["metadata"]["namespace"].as_str().unwrap();
        let n = s["metadata"]["name"].as_str().unwrap();
        put::<Service>(&storage, "services", Some(ns), n, s).await;
    }
    for s in c["endpointslices"].as_array().unwrap() {
        let ns = s["metadata"]["namespace"].as_str().unwrap();
        let n = s["metadata"]["name"].as_str().unwrap();
        put::<EndpointSlice>(&storage, "endpointslices", Some(ns), n, s).await;
    }
    let resolver = match c["resolver"].as_str().unwrap() {
        "endpoint" => ServiceResolver {
            routing: Routing::Endpoint,
            loopback: None,
        },
        "cluster" => ServiceResolver {
            routing: Routing::ClusterIp,
            loopback: None,
        },
        "loopback" => ServiceResolver {
            routing: Routing::Endpoint,
            loopback: Some(("127.0.0.1".to_string(), 6443)),
        },
        r => panic!("unknown resolver {r}"),
    };
    let ns = c["namespace"].as_str().unwrap();
    let name = c["name"].as_str().unwrap();
    let port = c["port"].as_i64().unwrap() as i32;
    // Endpoint choice is random: report the distinct outcomes.
    let mut urls = BTreeSet::new();
    let mut errors = BTreeSet::new();
    for _ in 0..64 {
        match resolver.resolve_endpoint(&storage, ns, name, port).await {
            Ok((h, p)) => {
                urls.insert(go_url(&h, p));
            }
            Err(e) => {
                errors.insert(e);
            }
        }
    }
    let mut out = json!({ "urls": urls.into_iter().collect::<Vec<_>>() });
    if let Some(e) = errors.into_iter().next() {
        out["error"] = json!(e);
    }
    out
}

async fn resolve_parts(c: &Value, x: &Value) -> Vec<Part> {
    assert!(
        !x["error"].as_str().is_some_and(|e| e.starts_with("decode")),
        "oracle error: {}",
        x["error"]
    );
    let mut up = json!({ "urls": x["urls"] });
    if let Some(e) = x.get("error").filter(|e| !e.is_null()) {
        up["error"] = e.clone();
    }
    let rs = resolve_rust(c).await;
    if up != rs {
        vec![("resolved", up, rs)]
    } else {
        vec![]
    }
}

// ------------------------------------------------------------------ sorted

fn sorted_parts(c: &Value, x: &Value) -> Vec<Part> {
    let svcs: Vec<APIService> = c["apiservices"]
        .as_array()
        .unwrap()
        .iter()
        .map(|o| {
            let mut s: APIService = serde_json::from_value(o.clone()).unwrap();
            set_defaults_api_service(&mut s);
            s
        })
        .collect();
    let rs: Vec<Vec<String>> = sorted_by_group_and_version(&svcs)
        .iter()
        .map(|g| g.iter().map(|s| s.metadata.name.clone()).collect())
        .collect();
    let up: Vec<Vec<String>> = x["groups"]
        .as_array()
        .unwrap()
        .iter()
        .map(strings)
        .collect();
    if up != rs {
        vec![("groups", json!(up), json!(rs))]
    } else {
        vec![]
    }
}

// ----------------------------------------------------------------- autoreg

/// The fake clientset: a name-keyed store plus the mutating calls it served.
#[derive(Default)]
struct FakeClient {
    objects: Mutex<Vec<APIService>>,
    actions: Mutex<Vec<Value>>,
}

#[async_trait]
impl APIServiceClient for FakeClient {
    async fn get(&self, name: &str) -> Result<Option<APIService>, ClientError> {
        Ok(self
            .objects
            .lock()
            .unwrap()
            .iter()
            .find(|o| o.metadata.name == name)
            .cloned())
    }
    async fn list_names(&self) -> Result<Vec<String>, ClientError> {
        Ok(self
            .objects
            .lock()
            .unwrap()
            .iter()
            .map(|o| o.metadata.name.clone())
            .collect())
    }
    async fn create(&self, a: &APIService) -> Result<(), ClientError> {
        let mut objs = self.objects.lock().unwrap();
        if objs.iter().any(|o| o.metadata.name == a.metadata.name) {
            return Err(ClientError::AlreadyExists);
        }
        self.actions.lock().unwrap().push(json!({
            "verb": "create", "name": a.metadata.name,
            "spec": serde_json::to_value(&a.spec).unwrap(),
            "labels": a.metadata.labels,
        }));
        objs.push(a.clone());
        Ok(())
    }
    async fn update(&self, a: &APIService) -> Result<(), ClientError> {
        let mut objs = self.objects.lock().unwrap();
        let Some(o) = objs.iter_mut().find(|o| o.metadata.name == a.metadata.name) else {
            return Err(ClientError::NotFound);
        };
        self.actions.lock().unwrap().push(json!({
            "verb": "update", "name": a.metadata.name,
            "spec": serde_json::to_value(&a.spec).unwrap(),
            "labels": a.metadata.labels,
        }));
        *o = a.clone();
        Ok(())
    }
    async fn delete(&self, name: &str, uid: &str) -> Result<(), ClientError> {
        let mut objs = self.objects.lock().unwrap();
        self.actions
            .lock()
            .unwrap()
            .push(json!({ "verb": "delete", "name": name, "uid": uid }));
        objs.retain(|o| o.metadata.name != name);
        Ok(())
    }
}

/// Drain the queue like `Run`'s single worker; every write the controller
/// makes comes back through the informer handlers, as it does upstream.
async fn drain(ctrl: &AutoRegisterController, client: &FakeClient) -> Vec<Value> {
    let from = client.actions.lock().unwrap().len();
    let mut rounds = 0;
    while !ctrl.queue.is_idle() {
        rounds += 1;
        assert!(rounds < 200, "autoregister queue never drained");
        let Some(name) = ctrl.queue.get().await else {
            break;
        };
        let before = client.get(&name).await.unwrap();
        ctrl.check_api_service(client, &name)
            .await
            .unwrap_or_else(|e| panic!("{name}: {e:?}"));
        let after = client.get(&name).await.unwrap();
        // An informer only delivers an event when the object changed.
        match (before, after) {
            (None, Some(a)) => ctrl.on_add(&a),
            (Some(b), Some(a)) if b != a => ctrl.on_update(&a),
            (Some(b), None) => ctrl.on_delete(&b),
            _ => {}
        }
        ctrl.queue.done(&name);
    }
    let mut acts = client.actions.lock().unwrap()[from..].to_vec();
    // Order across names depends on the informer's initial list order.
    acts.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    acts.iter().map(canon).collect()
}

async fn autoreg_rust(c: &Value) -> Value {
    let client = FakeClient::default();
    let ctrl = AutoRegisterController::new();
    let decode = |o: &Value| {
        let mut a: APIService = serde_json::from_value(o.clone()).unwrap();
        set_defaults_api_service(&mut a);
        a
    };
    for o in c["current"].as_array().unwrap() {
        client.objects.lock().unwrap().push(decode(o));
    }
    let add = |d: &Value| {
        let a = decode(&d["object"]);
        if d["on_start"] == json!(true) {
            ctrl.add_api_service_to_sync_on_start(&a);
        } else {
            ctrl.add_api_service_to_sync(&a);
        }
    };
    for d in c["desired"].as_array().unwrap() {
        add(d);
    }
    // `Run`: remember what existed, and the informer's Add for each of them.
    let current = client.objects.lock().unwrap().clone();
    ctrl.record_present_at_start(current.iter().map(|o| o.metadata.name.clone()));
    for o in &current {
        ctrl.on_add(o);
    }
    let mut passes = vec![Value::Array(drain(&ctrl, &client).await)];
    for names in c["passes"].as_array().unwrap() {
        for n in names.as_array().unwrap() {
            for d in c["desired"].as_array().unwrap() {
                if d["object"]["metadata"]["name"] == *n {
                    add(d);
                }
            }
        }
        passes.push(Value::Array(drain(&ctrl, &client).await));
    }
    Value::Array(passes)
}

async fn autoreg_parts(c: &Value, x: &Value) -> Vec<Part> {
    assert!(x["error"].is_null(), "oracle error: {}", x["error"]);
    let up = Value::Array(
        x["passes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| {
                let mut acts: Vec<Value> = p.as_array().cloned().unwrap_or_default();
                acts.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
                Value::Array(acts.iter().map(canon).collect())
            })
            .collect(),
    );
    let rs = autoreg_rust(c).await;
    if up != rs {
        vec![("actions", up, rs)]
    } else {
        vec![]
    }
}

// -------------------------------------------------------------------- main

#[tokio::test(flavor = "multi_thread")]
async fn aggregator_matches_upstream() {
    let cases = read("cases.json");
    let expected = read("expected.json");
    let known = read("known-divergences.json");
    let known = known.as_object().cloned().unwrap_or_default();
    let cases = cases.as_array().unwrap();
    let expected = expected.as_array().unwrap();
    assert_eq!(cases.len(), expected.len());
    assert!(cases.len() > 250, "corpus too small: {}", cases.len());

    let mut mismatches: Vec<(String, Value, Value)> = Vec::new();
    for (c, x) in cases.iter().zip(expected) {
        let id = c["id"].as_str().unwrap();
        assert_eq!(x["id"], c["id"], "cases.json/expected.json out of sync");
        let parts = match c["kind"].as_str().unwrap() {
            "strategy" => strategy_parts(c, x).await,
            "available" => available_parts(c, x).await,
            "resolve" => resolve_parts(c, x).await,
            "sorted" => sorted_parts(c, x),
            "autoreg" => autoreg_parts(c, x).await,
            k => panic!("unknown kind {k}"),
        };
        for (part, up, rs) in parts {
            mismatches.push((format!("{id}#{part}"), up, rs));
        }
    }

    if let Ok(path) = std::env::var("ORACLE_DUMP") {
        let dump: Vec<Value> = mismatches
            .iter()
            .map(|(id, up, rs)| json!({ "id": id, "upstream": up, "rust": rs }))
            .collect();
        std::fs::write(path, serde_json::to_string_pretty(&dump).unwrap()).unwrap();
        return;
    }

    let mut failures = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for (id, up, rs) in &mismatches {
        match known.get(id) {
            // Narrow exception: Rust must still produce exactly the pinned output.
            Some(k) if &k["rust"] == rs => {
                seen.insert(id.clone());
            }
            Some(k) => failures.push(format!(
                "{id}: known divergence ({}) changed\n  upstream {up}\n  rust     {rs}\n  pinned   {}",
                k["reason"], k["rust"]
            )),
            None => failures.push(format!("{id}\n  upstream {up}\n  rust     {rs}")),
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

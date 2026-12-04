//! Differential test against upstream's generic REST storage: the real
//! `registry/generic/registry.Store` (Create/Update/Delete/DeleteCollection/
//! Get) and `registry/rest.BeforeDelete`, run by
//! `conformance/oracle/reststorage/oracle.go` over embedded etcd3 with the real
//! core `ConfigMap` type. The Rust side drives `registry::generic::store::Store`
//! over `MemoryStorage` with the same test strategy and the same scenarios.
//! See `conformance/oracle/reststorage/ORACLE.md`.
//!
//! A case is a scenario (config + steps). Each step's observable result is
//! compared; mismatches are separate divergence keys `<case>#<step>`.
//! `ORACLE_DUMP=<path>` writes every mismatch instead of failing.

use async_trait::async_trait;
use axum::response::IntoResponse;
use chrono::{DateTime, Duration, Utc};
use kubernetes_rs_api_server::registry::generic::store::{
    CreateOptions, Deleted, GetOptions, Store, UpdateOptions,
};
use kubernetes_rs_api_server::registry::rest::{
    DefaultUpdatedObjectInfo, GarbageCollectionPolicy, GroupResource, NamespaceScopedStrategy,
    RequestContext, RestCreateStrategy, RestDeleteStrategy, RestGracefulDeleteStrategy,
    RestStorage, RestUpdateStrategy, ValidateObject, ValidateObjectUpdate,
};
use kubernetes_rs_common::deletion::DeleteOptions;
use kubernetes_rs_common::resources::ConfigMap;
use kubernetes_rs_common::validation::field::{Error as FieldError, ErrorList, Path};
use kubernetes_rs_common::{Error, Result};
use kubernetes_rs_storage::MemoryStorage;
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::Arc;

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/reststorage")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

// ---------------------------------------------------------------------------
// Test strategy: store_test.go `testRESTStrategy` + the variants the oracle's
// config selects (oracle.go `newStrategy`).
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct TestStrategy {
    namespace_scoped: bool,
    allow_create_on_update: bool,
    allow_unconditional_update: bool,
    bump_generation: bool,
    /// "", "always", "mutating"
    graceful: String,
    gc_policy: Option<GarbageCollectionPolicy>,
}

impl TestStrategy {
    fn from_config(c: &Value) -> Self {
        Self {
            namespace_scoped: c["namespaceScoped"].as_bool().unwrap_or(true),
            allow_create_on_update: c["allowCreateOnUpdate"].as_bool().unwrap_or(false),
            allow_unconditional_update: c["allowUnconditionalUpdate"].as_bool().unwrap_or(false),
            bump_generation: c["bumpGeneration"].as_bool().unwrap_or(false),
            graceful: c["graceful"].as_str().unwrap_or("").to_string(),
            gc_policy: match c["gcPolicy"].as_str().unwrap_or("") {
                "orphan" => Some(GarbageCollectionPolicy::OrphanDependents),
                "deleteDependents" => Some(GarbageCollectionPolicy::DeleteDependents),
                "unsupported" => Some(GarbageCollectionPolicy::Unsupported),
                _ => None,
            },
        }
    }
}

/// `invalidData`: a `data["invalid"]` entry fails validation.
fn invalid_data(obj: &ConfigMap) -> ErrorList {
    match obj.data.as_ref().and_then(|d| d.get("invalid")) {
        Some(v) => vec![FieldError::invalid(
            &Path::new("data").key("invalid"),
            json!(v),
            "test failure",
        )],
        None => Vec::new(),
    }
}

impl NamespaceScopedStrategy for TestStrategy {
    fn namespace_scoped(&self) -> bool {
        self.namespace_scoped
    }
}

impl RestCreateStrategy<ConfigMap> for TestStrategy {
    fn prepare_for_create(&self, _: &RequestContext, obj: &mut ConfigMap) {
        obj.metadata
            .labels
            .get_or_insert_with(Default::default)
            .insert("prepare_create".to_string(), "true".to_string());
        if self.bump_generation {
            obj.metadata.generation = Some(1);
        }
    }
    fn validate(&self, _: &RequestContext, obj: &ConfigMap) -> ErrorList {
        invalid_data(obj)
    }
}

impl RestUpdateStrategy<ConfigMap> for TestStrategy {
    fn allow_create_on_update(&self) -> bool {
        self.allow_create_on_update
    }
    fn prepare_for_update(&self, _: &RequestContext, obj: &mut ConfigMap, old: &ConfigMap) {
        if self.bump_generation && obj.data != old.data {
            obj.metadata.generation = Some(old.metadata.generation.unwrap_or(0) + 1);
        }
    }
    fn validate_update(&self, _: &RequestContext, obj: &ConfigMap, _: &ConfigMap) -> ErrorList {
        invalid_data(obj)
    }
    fn allow_unconditional_update(&self) -> bool {
        self.allow_unconditional_update
    }
}

impl RestGracefulDeleteStrategy<ConfigMap> for TestStrategy {
    fn check_graceful_delete(
        &self,
        _: &RequestContext,
        _: &ConfigMap,
        options: &mut DeleteOptions,
    ) -> bool {
        match self.graceful.as_str() {
            "mutating" => options.grace_period_seconds = Some(10),
            "default" if options.grace_period_seconds.is_none() => {
                options.grace_period_seconds = Some(30)
            }
            _ => {}
        }
        true
    }
}

impl RestDeleteStrategy<ConfigMap> for TestStrategy {
    fn default_garbage_collection_policy(
        &self,
        _: &RequestContext,
    ) -> Option<GarbageCollectionPolicy> {
        self.gc_policy
    }
    fn graceful(&self) -> Option<&dyn RestGracefulDeleteStrategy<ConfigMap>> {
        (!self.graceful.is_empty()).then_some(self as &dyn RestGracefulDeleteStrategy<ConfigMap>)
    }
}

/// `denyErr`: the validating admission a `deny` step installs.
struct Deny;
fn deny_err() -> Error {
    Error::Forbidden("admission denied".to_string())
}
#[async_trait]
impl ValidateObject<ConfigMap> for Deny {
    async fn validate(&self, _: &RequestContext, _: &ConfigMap) -> Result<()> {
        Err(deny_err())
    }
}
#[async_trait]
impl ValidateObjectUpdate<ConfigMap> for Deny {
    async fn validate(&self, _: &RequestContext, _: &ConfigMap, _: &ConfigMap) -> Result<()> {
        Err(deny_err())
    }
}

// ---------------------------------------------------------------------------
// Inputs
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct Recorded {
    uid: String,
    rv: String,
}

fn resolve_refs(v: &Value, rec: &[Recorded]) -> Value {
    match v {
        Value::String(s) if s.starts_with('@') => {
            if let Some((n, what)) = s[1..].split_once('.') {
                if let Ok(n) = n.parse::<usize>() {
                    if let Some(r) = rec.get(n) {
                        return Value::String(if what == "uid" {
                            r.uid.clone()
                        } else {
                            r.rv.clone()
                        });
                    }
                }
            }
            v.clone()
        }
        Value::Object(m) => Value::Object(
            m.iter()
                .map(|(k, e)| (k.clone(), resolve_refs(e, rec)))
                .collect(),
        ),
        Value::Array(a) => Value::Array(a.iter().map(|e| resolve_refs(e, rec)).collect()),
        o => o.clone(),
    }
}

fn build_object(spec: &Value) -> ConfigMap {
    let mut m = Map::new();
    // No apiVersion/kind: the Go oracle builds `api.ConfigMap` without TypeMeta
    // and the Store must resolve the Kind from the type, as upstream does.
    m.insert(
        "metadata".into(),
        spec.get("metadata").cloned().unwrap_or_else(|| json!({})),
    );
    if let Some(d) = spec.get("data") {
        m.insert("data".into(), d.clone());
    }
    serde_json::from_value(Value::Object(m)).unwrap()
}

/// The options the handler would decode from the request body. Every field is
/// absent unless the step names it (`zero_delete_options`). A body the typed
/// `DeleteOptions` cannot decode (an unknown `propagationPolicy`, which Go
/// carries as a plain string and rejects in `ValidateDeleteOptions`) is an
/// error here.
fn build_delete_options(o: &Value, dry_run: bool) -> std::result::Result<DeleteOptions, String> {
    let body = if o.is_null() { json!({}) } else { o.clone() };
    let mut opts: DeleteOptions = serde_json::from_value(body).map_err(|e| e.to_string())?;
    if dry_run {
        opts.dry_run = Some(vec!["All".to_string()]);
    }
    Ok(opts)
}

// ---------------------------------------------------------------------------
// Projection (mirrors oracle.go `project` / `projectStatus`)
// ---------------------------------------------------------------------------

fn project(cm: &ConfigMap, t0: DateTime<Utc>, t1: DateTime<Utc>) -> Value {
    let meta = &cm.metadata;
    let mut m = Map::new();
    if !meta.name.is_empty() {
        m.insert("name".into(), json!(meta.name));
    }
    if let Some(g) = meta.generate_name.as_deref().filter(|g| !g.is_empty()) {
        m.insert("generateName".into(), json!(g));
    }
    if let Some(ns) = meta.namespace.as_deref().filter(|n| !n.is_empty()) {
        m.insert("namespace".into(), json!(ns));
    }
    if !meta.uid.is_empty() {
        m.insert("uid".into(), json!(meta.uid));
    }
    if let Some(rv) = meta.resource_version.as_deref().filter(|r| !r.is_empty()) {
        m.insert("resourceVersion".into(), json!(rv));
    }
    if let Some(g) = meta.generation.filter(|g| *g != 0) {
        m.insert("generation".into(), json!(g));
    }
    if meta.creation_timestamp.is_some() {
        m.insert("creationTimestamp".into(), json!("set"));
    }
    let grace = meta.deletion_grace_period_seconds.unwrap_or(0);
    if let Some(g) = meta.deletion_grace_period_seconds {
        m.insert("deletionGracePeriodSeconds".into(), json!(g));
    }
    if let Some(ts) = meta.deletion_timestamp {
        let lo = t0 + Duration::seconds(grace - 2);
        let hi = t1 + Duration::seconds(grace + 2);
        let v = if ts >= lo && ts <= hi {
            "ok".to_string()
        } else {
            "out of range".to_string()
        };
        m.insert("deletionTimestamp".into(), json!(v));
    }
    let mut map_field = |key: &str, v: &Option<BTreeMap<String, String>>| {
        if let Some(v) = v.as_ref().filter(|v| !v.is_empty()) {
            m.insert(key.into(), json!(v));
        }
    };
    map_field(
        "labels",
        &meta
            .labels
            .as_ref()
            .map(|l| l.iter().map(|(k, v)| (k.clone(), v.clone())).collect()),
    );
    map_field(
        "annotations",
        &meta
            .annotations
            .as_ref()
            .map(|l| l.iter().map(|(k, v)| (k.clone(), v.clone())).collect()),
    );
    if let Some(f) = meta.finalizers.as_ref().filter(|f| !f.is_empty()) {
        m.insert("finalizers".into(), json!(f));
    }
    if let Some(refs) = meta.owner_references.as_ref().filter(|r| !r.is_empty()) {
        m.insert(
            "ownerReferences".into(),
            Value::Array(
                refs.iter()
                    .map(|r| json!({"kind": r.kind, "name": r.name, "uid": r.uid}))
                    .collect(),
            ),
        );
    }
    if let Some(d) = cm.data.as_ref().filter(|d| !d.is_empty()) {
        m.insert("data".into(), json!(d.iter().collect::<BTreeMap<_, _>>()));
    }
    Value::Object(m)
}

/// A `Status` body as the Go oracle projects it: only the populated fields.
fn project_status(body: &Value) -> Value {
    let mut m = Map::new();
    for k in ["status", "message", "reason", "code"] {
        match body.get(k) {
            None | Some(Value::Null) => {}
            Some(Value::String(s)) if s.is_empty() => {}
            Some(Value::Number(n)) if n.as_i64() == Some(0) => {}
            Some(v) => {
                m.insert(k.into(), v.clone());
            }
        }
    }
    if let Some(d) = body.get("details").and_then(Value::as_object) {
        let mut dm = Map::new();
        for k in ["name", "group", "kind", "uid", "retryAfterSeconds"] {
            match d.get(k) {
                None | Some(Value::Null) => {}
                Some(Value::String(s)) if s.is_empty() => {}
                Some(Value::Number(n)) if n.as_i64() == Some(0) => {}
                Some(v) => {
                    dm.insert(k.into(), v.clone());
                }
            }
        }
        if let Some(causes) = d.get("causes").and_then(Value::as_array) {
            let cs: Vec<Value> = causes
                .iter()
                .map(|c| {
                    let mut cm = Map::new();
                    for k in ["reason", "message", "field"] {
                        if let Some(s) = c.get(k).and_then(Value::as_str).filter(|s| !s.is_empty())
                        {
                            cm.insert(k.into(), json!(s));
                        }
                    }
                    Value::Object(cm)
                })
                .collect();
            if !cs.is_empty() {
                dm.insert("causes".into(), Value::Array(cs));
            }
        }
        if !dm.is_empty() {
            m.insert("details".into(), Value::Object(dm));
        }
    }
    Value::Object(m)
}

async fn error_out(err: Error) -> Value {
    let resp = err.into_response();
    let code = resp.status().as_u16();
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let mut body: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    if body.get("code").is_none() {
        body["code"] = json!(code);
    }
    project_status(&body)
}

// ---------------------------------------------------------------------------
// Normalisation (identical algorithm to oracle.go `normalizer`)
// ---------------------------------------------------------------------------

struct Normalizer {
    uids: HashMap<String, String>,
    rvs: HashMap<String, String>,
    prefixes: Vec<String>,
}

fn is_uuid(b: &[u8]) -> bool {
    b.len() == 36
        && b.iter().enumerate().all(|(i, c)| match i {
            8 | 13 | 18 | 23 => *c == b'-',
            _ => matches!(c, b'0'..=b'9' | b'a'..=b'f'),
        })
}

impl Normalizer {
    fn uid(&mut self, s: &str) -> String {
        let n = self.uids.len();
        self.uids
            .entry(s.to_string())
            .or_insert_with(|| format!("uid-{n}"))
            .clone()
    }

    fn rv(&mut self, s: &str) -> String {
        let n = self.rvs.len();
        self.rvs
            .entry(s.to_string())
            .or_insert_with(|| format!("rv-{n}"))
            .clone()
    }

    fn str(&mut self, key: &str, s: &str) -> String {
        if key == "resourceVersion" {
            return self.rv(s);
        }
        // UUIDs.
        let b = s.as_bytes();
        let mut out = String::new();
        let mut i = 0;
        while i < b.len() {
            if i + 36 <= b.len() && s.is_char_boundary(i + 36) && is_uuid(&b[i..i + 36]) {
                out.push_str(&self.uid(&s[i..i + 36]));
                i += 36;
            } else {
                let ch = s[i..].chars().next().unwrap();
                out.push(ch);
                i += ch.len_utf8();
            }
        }
        // Resource versions quoted in a message.
        for marker in [
            "ResourceVersion in precondition: ",
            "ResourceVersion in object meta: ",
            "current: ",
            "ResourceVersion in the precondition (",
            "ResourceVersion in record (",
        ] {
            let mut res = String::new();
            let mut rest = out.as_str();
            while let Some(p) = rest.find(marker) {
                let after = p + marker.len();
                res.push_str(&rest[..after]);
                let digits: String = rest[after..]
                    .chars()
                    .take_while(|c| c.is_ascii_digit())
                    .collect();
                if digits.is_empty() {
                    rest = &rest[after..];
                    continue;
                }
                res.push_str(&self.rv(&digits));
                rest = &rest[after + digits.len()..];
            }
            res.push_str(rest);
            out = res;
        }
        // Names minted from generateName: prefix + 5 chars of the alphabet.
        const ALPHA: &str = "bcdfghjklmnpqrstvwxz2456789";
        for p in self.prefixes.clone() {
            let mut res = String::new();
            let mut rest = out.as_str();
            while let Some(pos) = rest.find(&p) {
                let after = pos + p.len();
                let tail: Vec<char> = rest[after..].chars().take(5).collect();
                if tail.len() == 5 && tail.iter().all(|c| ALPHA.contains(*c)) {
                    res.push_str(&rest[..pos]);
                    res.push_str(&p);
                    res.push_str("<gen>");
                    rest = &rest[after + 5..];
                } else {
                    res.push_str(&rest[..after]);
                    rest = &rest[after..];
                }
            }
            res.push_str(rest);
            out = res;
        }
        out
    }

    fn walk(&mut self, key: &str, v: &Value) -> Value {
        match v {
            Value::String(s) => Value::String(self.str(key, s)),
            Value::Object(m) => {
                let mut keys: Vec<&String> = m.keys().collect();
                keys.sort();
                let mut out = Map::new();
                for k in keys {
                    out.insert(k.clone(), self.walk(k, &m[k]));
                }
                Value::Object(out)
            }
            Value::Array(a) => Value::Array(a.iter().map(|e| self.walk(key, e)).collect()),
            o => o.clone(),
        }
    }
}

// ---------------------------------------------------------------------------
// Execution
// ---------------------------------------------------------------------------

async fn run_case(c: &Value) -> Value {
    let cfg = &c["config"];
    let strategy = Arc::new(TestStrategy::from_config(cfg));
    let mut store: Store<ConfigMap, MemoryStorage> = Store::new(
        Arc::new(MemoryStorage::new()),
        GroupResource::new("", "configmaps"),
        strategy,
    );
    store.enable_garbage_collection = !cfg["disableGC"].as_bool().unwrap_or(false);
    store.return_deleted_object = cfg["returnDeletedObject"].as_bool().unwrap_or(false);

    let mut rec: Vec<Recorded> = Vec::new();
    let mut steps: Vec<Value> = Vec::new();
    let mut prefixes: Vec<String> = Vec::new();
    for s in c["steps"].as_array().unwrap() {
        let ns = s["ns"].as_str().unwrap_or("test");
        let ctx = RequestContext::new(Some(ns));
        let obj_spec = resolve_refs(&s["obj"], &rec);
        let obj = build_object(&obj_spec);
        if let Some(g) = obj
            .metadata
            .generate_name
            .as_deref()
            .filter(|g| !g.is_empty())
        {
            // SimpleNameGenerator truncates the base to 58 characters.
            prefixes.push(g.chars().take(58).collect());
        }
        let name = s["name"].as_str().unwrap_or("");
        let dry_run = s["dryRun"].as_bool().unwrap_or(false);
        let deny = s["deny"].as_bool().unwrap_or(false);
        let deny_obj: Option<&dyn ValidateObject<ConfigMap>> = deny.then_some(&Deny);
        let deny_upd: Option<&dyn ValidateObjectUpdate<ConfigMap>> = deny.then_some(&Deny);
        let op = s["op"].as_str().unwrap();
        let mut out = Map::new();
        out.insert("op".into(), json!(op));
        let t0 = Utc::now();
        #[allow(clippy::large_enum_variant)]
        enum Res {
            Obj(ConfigMap),
            Status(Value),
            Items(Vec<ConfigMap>),
            /// The request body did not decode into the typed options.
            Decode(String),
        }
        let res: Result<Res> = match op {
            "create" => store
                .create(&ctx, obj, deny_obj, &CreateOptions { dry_run })
                .await
                .map(Res::Obj),
            "update" => {
                let info = DefaultUpdatedObjectInfo::new(Some(obj), Vec::new());
                store
                    .update(
                        &ctx,
                        name,
                        &info,
                        deny_obj,
                        deny_upd,
                        s["force"].as_bool().unwrap_or(false),
                        &UpdateOptions { dry_run },
                    )
                    .await
                    .map(|(o, created)| {
                        out.insert("created".into(), json!(created));
                        Res::Obj(o)
                    })
            }
            "get" => store
                .get(
                    &ctx,
                    name,
                    &GetOptions {
                        resource_version: resolve_refs(&s["rv"], &rec)
                            .as_str()
                            .unwrap_or("")
                            .to_string(),
                    },
                )
                .await
                .map(Res::Obj),
            "delete" | "deleteCollection"
                if build_delete_options(&resolve_refs(&s["options"], &rec), dry_run).is_err() =>
            {
                let e =
                    build_delete_options(&resolve_refs(&s["options"], &rec), dry_run).unwrap_err();
                Ok(Res::Decode(e))
            }
            "delete" => {
                let opts =
                    build_delete_options(&resolve_refs(&s["options"], &rec), dry_run).unwrap();
                store
                    .delete(&ctx, name, deny_obj, opts)
                    .await
                    .map(|(deleted, immediate)| {
                        out.insert("immediate".into(), json!(immediate));
                        match deleted {
                            Deleted::Object(o) => Res::Obj(o),
                            Deleted::Status(d) => {
                                let mut details = Map::new();
                                for (k, v) in [
                                    ("name", d.name),
                                    ("group", d.group),
                                    ("kind", d.kind),
                                    ("uid", d.uid),
                                ] {
                                    if let Some(v) = v.filter(|v| !v.is_empty()) {
                                        details.insert(k.into(), json!(v));
                                    }
                                }
                                Res::Status(json!({"status": "Success", "details": details}))
                            }
                        }
                    })
            }
            "deleteCollection" => {
                let opts =
                    build_delete_options(&resolve_refs(&s["options"], &rec), dry_run).unwrap();
                let mut list_options = HashMap::new();
                if let Some(sel) = s["labelSelector"].as_str().filter(|x| !x.is_empty()) {
                    list_options.insert("labelSelector".to_string(), sel.to_string());
                }
                RestStorage::delete_collection(&store, &ctx, deny_obj, &opts, &list_options)
                    .await
                    .map(|d| Res::Items(d.items))
            }
            other => panic!("unknown op {other}"),
        };
        let t1 = Utc::now();
        let mut r = Recorded::default();
        match res {
            Err(e) => {
                out.insert("error".into(), error_out(e).await);
            }
            Ok(Res::Obj(o)) => {
                r = Recorded {
                    uid: o.metadata.uid.clone(),
                    rv: o.metadata.resource_version.clone().unwrap_or_default(),
                };
                out.insert("object".into(), project(&o, t0, t1));
            }
            Ok(Res::Status(v)) => {
                out.insert("object".into(), v);
            }
            Ok(Res::Decode(e)) => {
                out.insert("error".into(), json!({"decodeError": e}));
            }
            Ok(Res::Items(items)) => {
                out.insert(
                    "items".into(),
                    Value::Array(items.iter().map(|o| project(o, t0, t1)).collect()),
                );
            }
        }
        rec.push(r);
        steps.push(Value::Object(out));
    }
    let mut n = Normalizer {
        uids: HashMap::new(),
        rvs: HashMap::new(),
        prefixes,
    };
    json!({"name": c["name"], "steps": n.walk("", &Value::Array(steps))})
}

#[tokio::test]
async fn reststorage_matches_upstream() {
    let cases = read("cases.json");
    let expected = read("expected.json");
    let known = read("known-divergences.json");
    let known = known.as_object().cloned().unwrap_or_default();
    let cases = cases["cases"].as_array().unwrap();
    let expected = expected.as_array().unwrap();
    assert_eq!(cases.len(), expected.len(), "expected.json is stale");

    let mut failures: Vec<Value> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for (c, x) in cases.iter().zip(expected) {
        assert_eq!(x["name"], c["name"], "expected.json is stale");
        let got = run_case(c).await;
        let up_steps = x["steps"].as_array().unwrap();
        let rs_steps = got["steps"].as_array().unwrap();
        assert_eq!(up_steps.len(), rs_steps.len());
        for (i, (u, r)) in up_steps.iter().zip(rs_steps).enumerate() {
            if u == r {
                continue;
            }
            let key = format!("{}#{i}", c["name"].as_str().unwrap());
            if let Some(k) = known.get(&key) {
                assert_eq!(r, &k["rust"], "known divergence {key} changed");
                seen.insert(key);
            } else {
                failures.push(json!({"id": key, "upstream": u, "rust": r}));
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

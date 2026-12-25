//! Differential test against upstream registry strategies through
//! `rest.BeforeCreate` / `rest.BeforeUpdate`. Inputs are versioned JSON
//! objects; expected output is produced by real Go (`conformance/oracle/
//! validation/oracle.go`) and the Rust side runs the same pipeline:
//! deserialize, decode-time defaulting (`convert_to_internal`), system
//! fields, `before_create` / `before_update`. See ORACLE.md.
//!
//! Compared per case, as separate divergence keys `<id>#<part>`:
//! - `outcome`: decode error / validation error / success
//! - `status`: the Status written for the error (canonical JSON)
//! - `warnings`: `WarningsOnCreate/Update` in order
//! - `object`: the prepared object (success only; canonical JSON)
//!
//! `ORACLE_DUMP=<path>` writes every mismatch instead of failing.

use axum::response::IntoResponse;
use kubernetes_rs_api_server::registry as r;
use kubernetes_rs_api_server::registry::rest::{
    before_create, before_update, fill_object_meta_system_fields, with_group_kind, Object,
    RequestContext, RestCreateStrategy, RestUpdateStrategy,
};
use kubernetes_rs_common::resources as res;
use serde_json::{json, Map, Value};
use std::path::PathBuf;

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/validation")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

/// Drop nulls, `false`, `""`, `{}`, `[]` and `status` blocks of objects.
fn canon(v: &Value, top: bool) -> Value {
    match v {
        Value::Object(m) => {
            let mut out = Map::new();
            for (k, x) in m {
                if top && k == "status" {
                    continue;
                }
                let c = canon(x, false);
                if !empty(&c) {
                    out.insert(k.clone(), c);
                }
            }
            Value::Object(out)
        }
        Value::Array(a) => Value::Array(a.iter().map(|x| canon(x, false)).collect()),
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

/// What one pipeline run produced, in comparable form.
struct Outcome {
    kind: &'static str, // "decode" | "invalid" | "ok"
    status: Value,
    warnings: Vec<String>,
    object: Value,
}

/// Both implementations mint random values (a `generateName` suffix, a Job's
/// controller-uid, a UUID name some Rust registries give an empty `name`).
/// Mask them so the object part compares structure, not entropy.
/// A name is generated only for an input without one (`BeforeCreate`,
/// apiserver `registry/rest/create.go`); an input's own name is compared.
fn mask_generated_name(m: &mut serde_json::Map<String, Value>, input: &Value) {
    let named = input["metadata"]["name"]
        .as_str()
        .is_some_and(|n| !n.is_empty());
    if !named
        && m.get("generateName")
            .and_then(Value::as_str)
            .is_some_and(|g| !g.is_empty())
    {
        m.remove("name");
    }
}

fn mask_uuids(v: &mut Value) {
    match v {
        Value::String(s) => *s = mask_str(s),
        Value::Array(a) => a.iter_mut().for_each(mask_uuids),
        Value::Object(o) => o.values_mut().for_each(mask_uuids),
        _ => {}
    }
}

/// Replace UUID substrings with `<uuid>`, then sort the tokens of any quoted
/// `k=v,k=v` label-set rendering (Go sorts, Rust's order is unspecified).
fn mask_str(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = String::new();
    let mut i = 0;
    while i < b.len() {
        if i + 36 <= b.len() && is_uuid(&b[i..i + 36]) {
            out.push_str("<uuid>");
            i += 36;
        } else {
            let ch = s[i..].chars().next().unwrap();
            out.push(ch);
            i += ch.len_utf8();
        }
    }
    out.split('"')
        .enumerate()
        .map(|(n, seg)| {
            if n % 2 == 1 && seg.contains('=') && seg.contains(',') && !seg.contains(' ') {
                let mut t: Vec<&str> = seg.split(',').collect();
                t.sort();
                t.join(",")
            } else {
                seg.to_string()
            }
        })
        .collect::<Vec<_>>()
        .join("\"")
}

fn is_uuid(b: &[u8]) -> bool {
    b.iter().enumerate().all(|(i, c)| match i {
        8 | 13 | 18 | 23 => *c == b'-',
        _ => c.is_ascii_hexdigit(),
    })
}

async fn exec<T, S>(c: &Value, group: &str, conv: fn(&mut T), strat: &S) -> Outcome
where
    T: Object,
    S: RestCreateStrategy<T> + RestUpdateStrategy<T>,
{
    let decode_fail = || Outcome {
        kind: "decode",
        status: Value::Null,
        warnings: vec![],
        object: Value::Null,
    };
    let ns = c["namespace"].as_str().unwrap_or("");
    let (api, _) = (c["apiVersion"].as_str().unwrap(), ());
    let (g, v) = api.split_once('/').unwrap_or(("", api));
    let ctx = RequestContext::new(Some(ns)).with_group_version(g, v);
    let Ok(mut obj) = serde_json::from_value::<T>(c["object"].clone()) else {
        return decode_fail();
    };
    conv(&mut obj);
    let res = match c["op"].as_str().unwrap() {
        "create" => {
            fill_object_meta_system_fields(obj.metadata_mut());
            before_create(strat, &ctx, &mut obj).await
        }
        _ => {
            let Ok(mut old) = serde_json::from_value::<T>(c["old"].clone()) else {
                return decode_fail();
            };
            conv(&mut old);
            carry_over(&mut obj, &mut old);
            before_update(strat, &ctx, &mut obj, &old).await
        }
    };
    finish(c, group, obj, res, ctx.warnings(), true).await
}

/// An update through a subresource strategy. The status is part of what such a
/// strategy stores, so the top-level `status` is compared.
async fn exec_sub<T, S>(c: &Value, group: &str, conv: fn(&mut T), strat: &S) -> Outcome
where
    T: Object,
    S: RestUpdateStrategy<T>,
{
    let decode_fail = || Outcome {
        kind: "decode",
        status: Value::Null,
        warnings: vec![],
        object: Value::Null,
    };
    let ns = c["namespace"].as_str().unwrap_or("");
    let api = c["apiVersion"].as_str().unwrap();
    let (g, v) = api.split_once('/').unwrap_or(("", api));
    let ctx = RequestContext::new(Some(ns)).with_group_version(g, v);
    let (Ok(mut obj), Ok(mut old)) = (
        serde_json::from_value::<T>(c["object"].clone()),
        serde_json::from_value::<T>(c["old"].clone()),
    ) else {
        return decode_fail();
    };
    conv(&mut obj);
    conv(&mut old);
    carry_over(&mut obj, &mut old);
    let res = before_update(strat, &ctx, &mut obj, &old).await;
    finish(c, group, obj, res, ctx.warnings(), false).await
}

/// The stored copy's system fields, and the UID and resourceVersion the new
/// object arrives with.
fn carry_over<T: Object>(obj: &mut T, old: &mut T) {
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
}

async fn finish<T: Object>(
    c: &Value,
    group: &str,
    obj: T,
    res: Result<(), kubernetes_rs_common::Error>,
    warnings: Vec<String>,
    strip_status: bool,
) -> Outcome {
    match res {
        Ok(()) => {
            let mut o = serde_json::to_value(&obj).unwrap();
            if let Some(m) = o.get_mut("metadata").and_then(Value::as_object_mut) {
                m.remove("uid");
                m.remove("creationTimestamp");
                mask_generated_name(m, &c["object"]);
            }
            mask_uuids(&mut o);
            Outcome {
                kind: "ok",
                status: Value::Null,
                warnings,
                object: canon(&o, strip_status),
            }
        }
        Err(e) => {
            let e = with_group_kind(e, group, &obj);
            let resp = e.into_response();
            let code = resp.status().as_u16();
            let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap();
            let body: Value = serde_json::from_slice(&body).unwrap();
            let mut canon_body = canon(&body, false);
            canon_body["code"] = json!(code);
            Outcome {
                kind: "invalid",
                status: canon_body,
                warnings,
                object: Value::Null,
            }
        }
    }
}

fn noop<T>(_: &mut T) {}

async fn rust_subresource_outcome(c: &Value, group: &str, sub: &str) -> Outcome {
    macro_rules! k {
        ($t:ty, $conv:expr, $s:expr) => {
            exec_sub::<$t, _>(c, group, $conv, &$s).await
        };
    }
    match (sub, c["kind"].as_str().unwrap()) {
        ("status", "Pod") => k!(
            res::Pod,
            r::core::pod::convert_to_internal,
            r::core::pod::StatusStrategy
        ),
        ("resize", "Pod") => k!(
            res::Pod,
            r::core::pod::convert_to_internal,
            r::core::pod::ResizeStrategy
        ),
        ("ephemeralcontainers", "Pod") => k!(
            res::Pod,
            r::core::pod::convert_to_internal,
            r::core::pod::EphemeralContainersStrategy
        ),
        ("status", "Node") => k!(
            res::Node,
            r::core::node::convert_to_internal,
            r::core::node::StatusStrategy
        ),
        ("status", "Namespace") => k!(
            res::Namespace,
            r::core::namespace::convert_to_internal,
            r::core::namespace::StatusStrategy
        ),
        ("status", "PersistentVolume") => k!(
            res::PersistentVolume,
            r::core::persistentvolume::convert_to_internal,
            r::core::persistentvolume::StatusStrategy
        ),
        ("status", "PersistentVolumeClaim") => k!(
            res::PersistentVolumeClaim,
            r::core::persistentvolumeclaim::convert_to_internal,
            r::core::persistentvolumeclaim::StatusStrategy
        ),
        ("status", "ReplicationController") => k!(
            res::ReplicationController,
            r::core::replicationcontroller::convert_to_internal,
            r::core::replicationcontroller::StatusStrategy
        ),
        ("status", "ResourceQuota") => k!(
            res::ResourceQuota,
            noop,
            r::core::resourcequota::StatusStrategy
        ),
        ("status", "Deployment") => k!(
            res::Deployment,
            r::apps::deployment::convert_to_internal,
            r::apps::deployment::StatusStrategy
        ),
        ("status", "ReplicaSet") => k!(
            res::ReplicaSet,
            r::apps::replicaset::convert_to_internal,
            r::apps::replicaset::StatusStrategy
        ),
        ("status", "StatefulSet") => k!(
            res::StatefulSet,
            r::apps::statefulset::convert_to_internal,
            r::apps::statefulset::StatusStrategy
        ),
        ("status", "DaemonSet") => k!(
            res::DaemonSet,
            r::apps::daemonset::convert_to_internal,
            r::apps::daemonset::StatusStrategy
        ),
        ("status", "Job") => k!(
            res::Job,
            r::batch::job::convert_to_internal,
            r::batch::job::StatusStrategy
        ),
        ("status", "CronJob") => k!(
            res::CronJob,
            r::batch::cronjob::convert_to_internal,
            r::batch::cronjob::StatusStrategy
        ),
        ("status", "HorizontalPodAutoscaler") => k!(
            res::HorizontalPodAutoscaler,
            r::autoscaling::horizontalpodautoscaler::convert_to_internal,
            r::autoscaling::horizontalpodautoscaler::StatusStrategy
        ),
        ("status", "Service") => k!(
            res::Service,
            r::core::service::storage::convert_to_internal,
            r::core::service::strategy::StatusStrategy
        ),
        ("status", "Ingress") => k!(res::Ingress, noop, r::networking::ingress::StatusStrategy),
        ("status", "PodDisruptionBudget") => k!(
            res::PodDisruptionBudget,
            noop,
            r::policy::poddisruptionbudget::StatusStrategy
        ),
        ("status", "ServiceCIDR") => k!(
            res::ServiceCIDR,
            noop,
            r::networking::servicecidr::StatusStrategy
        ),
        other => panic!("no Rust strategy for {other:?}"),
    }
}

async fn rust_outcome(c: &Value) -> Outcome {
    let api = c["apiVersion"].as_str().unwrap();
    let group = api.split_once('/').map_or("", |(g, _)| g);
    macro_rules! k {
        ($t:ty, $conv:expr, $s:expr) => {
            exec::<$t, _>(c, group, $conv, &$s).await
        };
    }
    if let Some(sub) = c["subresource"].as_str() {
        return rust_subresource_outcome(c, group, sub).await;
    }
    match c["kind"].as_str().unwrap() {
        "Pod" => k!(
            res::Pod,
            r::core::pod::convert_to_internal,
            r::core::pod::Strategy
        ),
        "ConfigMap" => k!(res::ConfigMap, noop, r::core::configmap::Strategy),
        "Secret" => k!(
            res::Secret,
            r::core::secret::convert_to_internal,
            r::core::secret::Strategy
        ),
        "ServiceAccount" => k!(res::ServiceAccount, noop, r::core::serviceaccount::Strategy),
        "Namespace" => k!(
            res::Namespace,
            r::core::namespace::convert_to_internal,
            r::core::namespace::Strategy
        ),
        "Node" => k!(
            res::Node,
            r::core::node::convert_to_internal,
            r::core::node::Strategy
        ),
        "PersistentVolume" => k!(
            res::PersistentVolume,
            r::core::persistentvolume::convert_to_internal,
            r::core::persistentvolume::Strategy
        ),
        "PersistentVolumeClaim" => k!(
            res::PersistentVolumeClaim,
            r::core::persistentvolumeclaim::convert_to_internal,
            r::core::persistentvolumeclaim::Strategy
        ),
        "ReplicationController" => k!(
            res::ReplicationController,
            r::core::replicationcontroller::convert_to_internal,
            r::core::replicationcontroller::Strategy
        ),
        "LimitRange" => k!(
            res::LimitRange,
            r::core::limitrange::convert_to_internal,
            r::core::limitrange::Strategy
        ),
        "ResourceQuota" => k!(res::ResourceQuota, noop, r::core::resourcequota::Strategy),
        "Endpoints" => k!(
            res::Endpoints,
            r::core::endpoint::convert_to_internal,
            r::core::endpoint::Strategy
        ),
        "Deployment" => k!(
            res::Deployment,
            r::apps::deployment::convert_to_internal,
            r::apps::deployment::Strategy
        ),
        "ReplicaSet" => k!(
            res::ReplicaSet,
            r::apps::replicaset::convert_to_internal,
            r::apps::replicaset::Strategy
        ),
        "StatefulSet" => k!(
            res::StatefulSet,
            r::apps::statefulset::convert_to_internal,
            r::apps::statefulset::Strategy
        ),
        "DaemonSet" => k!(
            res::DaemonSet,
            r::apps::daemonset::convert_to_internal,
            r::apps::daemonset::Strategy
        ),
        "Job" => k!(
            res::Job,
            r::batch::job::convert_to_internal,
            r::batch::job::Strategy
        ),
        "CronJob" => k!(
            res::CronJob,
            r::batch::cronjob::convert_to_internal,
            r::batch::cronjob::Strategy
        ),
        "HorizontalPodAutoscaler" => k!(
            res::HorizontalPodAutoscaler,
            r::autoscaling::horizontalpodautoscaler::convert_to_internal,
            r::autoscaling::horizontalpodautoscaler::Strategy
        ),
        "Ingress" => k!(res::Ingress, noop, r::networking::ingress::Strategy),
        "NetworkPolicy" => k!(
            res::NetworkPolicy,
            r::networking::networkpolicy::convert_to_internal,
            r::networking::networkpolicy::Strategy
        ),
        "PodDisruptionBudget" => k!(
            res::PodDisruptionBudget,
            noop,
            r::policy::poddisruptionbudget::Strategy
        ),
        "StorageClass" => k!(
            res::StorageClass,
            r::storage::storageclass::convert_to_internal,
            r::storage::storageclass::Strategy
        ),
        "EndpointSlice" => k!(
            res::EndpointSlice,
            r::discovery::endpointslice::convert_to_internal,
            r::discovery::endpointslice::Strategy
        ),
        "Role" => k!(res::Role, noop, r::rbac::role::Strategy),
        "RoleBinding" => k!(
            res::RoleBinding,
            r::rbac::rolebinding::convert_to_internal,
            r::rbac::rolebinding::Strategy
        ),
        "PriorityClass" => k!(
            res::PriorityClass,
            r::scheduling::priorityclass::convert_to_internal,
            r::scheduling::priorityclass::Strategy
        ),
        "PodTemplate" => k!(
            res::PodTemplate,
            r::core::podtemplate::convert_to_internal,
            r::core::podtemplate::Strategy
        ),
        "ControllerRevision" => k!(
            res::ControllerRevision,
            noop,
            r::apps::controllerrevision::Strategy
        ),
        "IngressClass" => k!(
            res::IngressClass,
            r::networking::ingressclass::convert_to_internal,
            r::networking::ingressclass::Strategy
        ),
        "ServiceCIDR" => k!(res::ServiceCIDR, noop, r::networking::servicecidr::Strategy),
        "IPAddress" => k!(res::IPAddress, noop, r::networking::ipaddress::Strategy),
        "Service" => k!(
            res::Service,
            r::core::service::storage::convert_to_internal,
            r::core::service::strategy::Strategy
        ),
        "Event" if group.is_empty() => k!(
            res::Event,
            r::core::event::convert_to_internal,
            r::core::event::Strategy
        ),
        "Event" => events_v1_outcome(c).await,
        k => panic!("no Rust strategy wired for {k}"),
    }
}

/// `events.k8s.io/v1` bodies are converted onto the core Event on decode and
/// back on encode (pkg/apis/events/v1/conversion.go:29-60).
async fn events_v1_outcome(c: &Value) -> Outcome {
    let mut core = c.clone();
    for key in ["object", "old"] {
        if let Some(v) = c.get(key) {
            let Ok(e) = serde_json::from_value::<res::EventV1>(v.clone()) else {
                // Left as it is, `exec` reports the decode failure.
                continue;
            };
            core[key] = serde_json::to_value(e.into_core()).unwrap();
        }
    }
    let mut out = exec::<res::Event, _>(
        &core,
        // The events Store is core for both APIs, and so is the error's kind.
        "",
        r::core::event::convert_to_internal,
        &r::core::event::Strategy,
    )
    .await;
    if out.kind == "ok" {
        let e: res::Event = serde_json::from_value(out.object).unwrap();
        out.object = canon(&serde_json::to_value(e.to_events_v1()).unwrap(), true);
    }
    out
}

fn upstream_outcome(c: &Value, x: &Value) -> Outcome {
    if x["ok"].as_bool().unwrap() {
        return Outcome {
            kind: "ok",
            status: Value::Null,
            warnings: strings(&x["warnings"]),
            object: {
                let mut o = x["object"].clone();
                if let Some(m) = o.get_mut("metadata").and_then(Value::as_object_mut) {
                    mask_generated_name(m, &c["object"]);
                }
                mask_uuids(&mut o);
                canon(&o, c["subresource"].is_null())
            },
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
        status: canon(&x["status"], false),
        warnings: strings(&x["warnings"]),
        object: Value::Null,
    }
}

fn strings(v: &Value) -> Vec<String> {
    v.as_array()
        .unwrap()
        .iter()
        .map(|s| s.as_str().unwrap().to_string())
        .collect()
}

#[tokio::test]
async fn validation_matches_upstream() {
    let cases = read("cases.json");
    let expected = read("expected.json");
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
        let mut up = upstream_outcome(c, x);
        let mut rs = rust_outcome(c).await;
        mask_uuids(&mut up.status);
        mask_uuids(&mut rs.status);
        let mut parts: Vec<(&str, Value, Value)> = Vec::new();
        if up.kind != rs.kind {
            parts.push(("outcome", json!(up.kind), json!(rs.kind)));
        } else {
            if up.status != rs.status {
                parts.push(("status", up.status.clone(), rs.status.clone()));
            }
            if up.object != rs.object {
                parts.push(("object", up.object.clone(), rs.object.clone()));
            }
        }
        if up.warnings != rs.warnings {
            parts.push(("warnings", json!(up.warnings), json!(rs.warnings)));
        }
        for (part, u, rv) in parts {
            let key = format!("{id}#{part}");
            failures.push(json!({"id": key, "upstream": u, "rust": rv}));
        }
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

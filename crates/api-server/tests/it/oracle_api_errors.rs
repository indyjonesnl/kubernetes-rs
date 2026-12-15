//! Differential test against upstream `apimachinery/pkg/api/errors`
//! constructors and `responsewriters.ErrorToAPIStatus`. Inputs, expected
//! output and known divergences live in `conformance/oracle/api-errors/`
//! (see ORACLE.md); regenerate with `conformance/oracle/regen.sh api-errors`.
//!
//! Per case the whole `metav1.Status`, `ReasonForError` and the client-side
//! `Is*` predicates / `SuggestsClientDelay` (run on the expected Status the
//! way a client decodes it) are compared. Status JSON is canonicalised by
//! dropping nulls and empty objects/arrays/strings (Go emits `metadata: {}`,
//! `details: {}`).
//!
//! `ORACLE_DUMP=<path>` writes every mismatch instead of failing.

use kubernetes_rs_client::api_status as client;
use kubernetes_rs_common::api_errors as e;
use kubernetes_rs_common::types::StatusCause;
use kubernetes_rs_common::validation::field::{BadValue, Error as FieldError, ErrorList, Path};
use kubernetes_rs_common::Error;
use serde_json::{json, Map, Value};
use std::path::PathBuf;

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/api-errors")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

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
        Value::Null => true,
        Value::String(s) => s.is_empty(),
        Value::Object(m) => m.is_empty(),
        Value::Array(a) => a.is_empty(),
        _ => false,
    }
}

fn s<'a>(c: &'a Value, k: &str) -> &'a str {
    c[k].as_str().unwrap_or("")
}

fn path(segs: &[Value]) -> Path {
    let mut p: Option<Path> = None;
    for (i, seg) in segs.iter().enumerate() {
        p = Some(match (seg, p) {
            (Value::String(n), None) => Path::new(n.clone()),
            (Value::String(n), Some(p)) => p.child(n.clone()),
            (Value::Number(n), Some(p)) => p.index(n.as_u64().unwrap() as usize),
            _ => panic!("bad path segment {i}"),
        });
    }
    p.unwrap()
}

fn bad_value(v: &Value) -> BadValue {
    match v {
        Value::String(x) => BadValue::String(x.clone()),
        Value::Bool(b) => BadValue::Bool(*b),
        Value::Number(n) if n.is_i64() => BadValue::I64(n.as_i64().unwrap()),
        o => BadValue::Json(o.clone()),
    }
}

fn field_errors(c: &Value) -> ErrorList {
    c["errs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| {
            let p = path(f["path"].as_array().unwrap());
            let detail = f["detail"].as_str().unwrap_or("").to_string();
            let max = f["max"].as_u64().unwrap_or(0) as usize;
            match f["type"].as_str().unwrap() {
                "Required" => FieldError::required(&p, detail),
                "Invalid" => FieldError::invalid(&p, bad_value(&f["value"]), detail),
                "NotFound" => FieldError::not_found(&p, bad_value(&f["value"])),
                "Duplicate" => FieldError::duplicate(&p, bad_value(&f["value"])),
                "Forbidden" => FieldError::forbidden(&p, detail),
                "TooLong" => FieldError::too_long(&p, max),
                "TooMany" => FieldError::too_many(&p, f["value"].as_u64().unwrap() as usize, max),
                "NotSupported" => {
                    let valid: Vec<String> = f["valid"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|v| v.as_str().unwrap().to_string())
                        .collect();
                    FieldError::not_supported(&p, bad_value(&f["value"]), &valid)
                }
                t => panic!("unknown field error type {t}"),
            }
        })
        .collect()
}

fn rust_error(c: &Value) -> Error {
    let (g, r, n, m) = (s(c, "group"), s(c, "resource"), s(c, "name"), s(c, "msg"));
    let retry = c["retry"].as_i64().unwrap_or(0) as i32;
    match s(c, "fn") {
        "NewNotFound" => e::new_not_found(g, r, n),
        "NewAlreadyExists" => e::new_already_exists(g, r, n),
        "NewGenerateNameConflict" => e::new_generate_name_conflict(g, r, n, retry),
        "NewUnauthorized" => e::new_unauthorized(m),
        "NewForbidden" => e::new_forbidden(g, r, n, m),
        "NewConflict" => e::new_conflict(g, r, n, m),
        "NewApplyConflict" => e::new_apply_conflict(
            c["causes"]
                .as_array()
                .unwrap()
                .iter()
                .map(|x| StatusCause {
                    reason: Some(s(x, "type").to_string()),
                    message: Some(s(x, "message").to_string()),
                    field: Some(s(x, "field").to_string()),
                })
                .collect(),
            m,
        ),
        "NewGone" => e::new_gone(m),
        "NewResourceExpired" => e::new_resource_expired(m),
        "NewInvalid" => Error::new_invalid(g, r, n, field_errors(c)),
        "NewBadRequest" => e::new_bad_request(m),
        "NewTooManyRequests" => e::new_too_many_requests(m, retry),
        "NewServiceUnavailable" => e::new_service_unavailable(m),
        "NewMethodNotSupported" => e::new_method_not_supported(g, r, m),
        "NewServerTimeout" => e::new_server_timeout(g, r, m, retry),
        "NewServerTimeoutForKind" => e::new_server_timeout_for_kind(g, r, m, retry),
        "NewInternalError" => e::new_internal_error(m),
        "NewTimeoutError" => e::new_timeout_error(m, retry),
        "NewTooManyRequestsError" => e::new_too_many_requests_error(m),
        "NewRequestEntityTooLargeError" => e::new_request_entity_too_large_error(m),
        "NewGenericServerResponse" => Error::generic_server_response(
            c["code"].as_u64().unwrap() as u16,
            s(c, "verb"),
            g,
            r,
            n,
            m,
            retry,
            c["unexpected"].as_bool().unwrap(),
        ),
        // A Go error that is not a Status: ErrorToAPIStatus's default arm.
        "plain" => Error::unknown_error(m),
        // `fmt.Errorf("wrapped: %w", err)` is not a StatusError for the type
        // switch in ErrorToAPIStatus either.
        "wrapped" => Error::unknown_error(format!(
            "wrapped: {}",
            match e::new_not_found(g, r, n) {
                Error::Status(st) => st.message.unwrap(),
                _ => unreachable!(),
            }
        )),
        f => panic!("unknown fn {f}"),
    }
}

fn status_json(err: &Error) -> Value {
    match err {
        // What the endpoint writes: `ErrorToAPIStatus` over the Status.
        Error::Status(st) => {
            serde_json::to_value(kubernetes_rs_common::error::error_to_api_status(st)).unwrap()
        }
        o => panic!("constructor produced {o:?}, not a Status"),
    }
}

/// A raw `err.Status()` has no TypeMeta; a client decodes the wire form.
fn on_the_wire(raw: &Value) -> Value {
    let mut v = raw.clone();
    v["kind"] = json!("Status");
    v["apiVersion"] = json!("v1");
    v
}

/// The client-side predicates, run over the expected Status as a client sees it.
fn predicates(raw: &Value, wrapped: bool) -> (Value, Value) {
    // Not an APIStatus: reason "" and code 0, nothing for the predicates.
    let err = if raw.is_null() {
        anyhow::anyhow!("not a status")
    } else {
        let e = anyhow::Error::new(client::from_status_object(&on_the_wire(raw)).unwrap());
        // `fmt.Errorf("...: %w", err)`: `errors.As` finds the Status in the chain.
        if wrapped {
            e.context("wrapped")
        } else {
            e
        }
    };
    let is = json!({
        "NotFound": client::is_not_found(&err),
        "AlreadyExists": client::is_already_exists(&err),
        "Conflict": client::is_conflict(&err),
        "Invalid": client::is_invalid(&err),
        "Gone": client::is_gone(&err),
        "ResourceExpired": client::is_resource_expired(&err),
        "UnsupportedMediaType": client::is_unsupported_media_type(&err),
        "BadRequest": client::is_bad_request(&err),
        "Forbidden": client::is_forbidden(&err),
        "Timeout": client::is_timeout(&err),
        "InternalError": client::is_internal_error(&err),
        "TooManyRequests": client::is_too_many_requests(&err),
    });
    let delay = client::suggests_client_delay(&err);
    (is, json!(delay))
}

#[test]
fn api_errors_match_upstream() {
    let cases = read("cases.json");
    let expected = read("expected.json");
    let known = read("known-divergences.json");
    let known = known.as_object().cloned().unwrap_or_default();
    let mut failures = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for (c, x) in cases
        .as_array()
        .unwrap()
        .iter()
        .zip(expected.as_array().unwrap())
    {
        let id = c["id"].as_str().unwrap();
        assert_eq!(x["id"], c["id"]);
        let err = rust_error(c);
        let wrapped = s(c, "fn") == "wrapped";
        // `ReasonForError` unwraps; Rust's `Error` has no wrapping, so the
        // wrapped case takes the reason from the client chain.
        let rust_reason = if wrapped {
            client::reason_and_code_for_error(
                &anyhow::Error::new(client::from_status_object(&on_the_wire(&x["raw"])).unwrap())
                    .context("wrapped"),
            )
            .0
        } else {
            err.reason().to_string()
        };
        let rust = json!({
            "status": canon(&status_json(&err)),
            "reason": rust_reason,
        });
        let up = json!({"status": canon(&x["status"]), "reason": x["reason"]});
        // Predicates: only for cases whose Status is a real upstream error.
        let (is, delay) = predicates(&x["raw"], wrapped);
        let mut up_is = Map::new();
        for (k, v) in is.as_object().unwrap() {
            up_is.insert(k.clone(), x["is"][k].clone());
            let _ = v;
        }
        let mut diff = Vec::new();
        if rust != up {
            diff.push(json!({"id": id, "kind": "status", "upstream": up, "rust": rust}));
        }
        if Value::Object(up_is.clone()) != is {
            diff.push(json!({"id": id, "kind": "is", "upstream": up_is, "rust": is}));
        }
        let up_delay = if x["hasDelay"].as_bool().unwrap() {
            json!(x["delay"].as_i64())
        } else {
            Value::Null
        };
        if up_delay != delay {
            diff.push(json!({"id": id, "kind": "delay", "upstream": up_delay, "rust": delay}));
        }
        for d in diff {
            let key = format!("{id}#{}", d["kind"].as_str().unwrap());
            if let Some(k) = known.get(&key) {
                assert_eq!(&d["rust"], &k["rust"], "known divergence {key} changed");
                seen.insert(key);
            } else {
                failures.push(d);
            }
        }
    }
    for k in known.keys().filter(|k| !k.starts_with("live/")) {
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

/// What the endpoint writes for each constructor: `IntoResponse` must produce
/// the HTTP code of the Status, the normalised body, and `Retry-After` from
/// `details.retryAfterSeconds` (`responsewriters/writers.go:385`).
#[tokio::test]
async fn responses_carry_the_upstream_status() {
    use axum::response::IntoResponse;
    let cases = read("cases.json");
    let expected = read("expected.json");
    let mut failures = Vec::new();
    for (c, x) in cases
        .as_array()
        .unwrap()
        .iter()
        .zip(expected.as_array().unwrap())
    {
        if matches!(s(c, "fn"), "wrapped") {
            continue;
        }
        let resp = rust_error(c).into_response();
        let code = resp.status().as_u16();
        let retry = resp
            .headers()
            .get("retry-after")
            .map(|v| v.to_str().unwrap().to_string());
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&body).unwrap();
        let up = &x["status"];
        let up_retry = up["details"]["retryAfterSeconds"]
            .as_i64()
            .filter(|n| *n > 0)
            .map(|n| n.to_string());
        if code as i64 != up["code"].as_i64().unwrap()
            || canon(&body) != canon(up)
            || retry != up_retry
        {
            failures.push(json!({"id": c["id"], "code": code, "retry": retry, "body": body}));
        }
    }
    assert!(
        failures.is_empty(),
        "{} wire mismatches; first: {}",
        failures.len(),
        failures[0]
    );
}

/// The helpers handlers and stores actually call today
/// (`registry::rest::{not_found, conflict, internal_error}` and the RBAC
/// `new_forbidden`), rendered through `IntoResponse`, against the upstream
/// constructor of the same name. They flatten the identity into a message
/// that `IntoResponse` re-parses, so the group is lost, names are not `%q`
/// quoted and `NewInternalError` has no cause. Each divergence is pinned in
/// `known-divergences.json` under `live/<id>` with the exact Rust body.
#[tokio::test]
async fn live_helpers_match_upstream() {
    use axum::response::IntoResponse;
    use kubernetes_rs_api_server::registry::rbac::policybased::new_forbidden;
    use kubernetes_rs_api_server::registry::rest::{conflict, internal_error, GroupResource};
    let cases = read("cases.json");
    let expected = read("expected.json");
    let known = read("known-divergences.json");
    let known = known.as_object().cloned().unwrap_or_default();
    let mut failures = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for (c, x) in cases
        .as_array()
        .unwrap()
        .iter()
        .zip(expected.as_array().unwrap())
    {
        let gr = GroupResource::new(s(c, "group"), s(c, "resource"));
        let (n, m) = (s(c, "name"), s(c, "msg"));
        let err = match s(c, "fn") {
            "NewNotFound" => kubernetes_rs_api_server::registry::rest::not_found(&gr, n),
            "NewConflict" => conflict(&gr, n, m),
            "NewInternalError" => internal_error(m),
            "NewForbidden" => new_forbidden(&gr, n, m),
            _ => continue,
        };
        let resp = err.into_response();
        let code = resp.status().as_u16();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&body).unwrap();
        let rust = json!({"code": code, "body": canon(&body)});
        let up = json!({"code": x["status"]["code"], "body": canon(&x["status"])});
        if rust == up {
            continue;
        }
        let key = format!("live/{}", c["id"].as_str().unwrap());
        if let Some(k) = known.get(&key) {
            assert_eq!(&rust, &k["rust"], "known divergence {key} changed");
            seen.insert(key);
        } else {
            failures.push(json!({"id": key, "upstream": up, "rust": rust}));
        }
    }
    for k in known.keys().filter(|k| k.starts_with("live/")) {
        assert!(seen.contains(k), "stale known divergence: {k}");
    }
    if let Ok(p) = std::env::var("ORACLE_DUMP_LIVE") {
        std::fs::write(p, serde_json::to_string_pretty(&failures).unwrap()).unwrap();
        return;
    }
    assert!(
        failures.is_empty(),
        "{} live divergences; first: {}",
        failures.len(),
        failures[0]
    );
}

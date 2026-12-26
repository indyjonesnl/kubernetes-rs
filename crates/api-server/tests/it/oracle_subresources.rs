//! Differential test of the subresources that validate without a registry
//! strategy (`pods/binding`, `*/scale`, `serviceaccounts/token`). Expected
//! output is produced by real Go
//! (`conformance/oracle/subresources/oracle.go`); here the same JSON goes
//! through the validator and the error constructor the REST layer uses.
//! See `conformance/oracle/subresources/ORACLE.md`.
//!
//! `ORACLE_DUMP=<path>` writes every mismatch instead of failing.

use axum::response::IntoResponse;
use kubernetes_rs_common::resources as res;
use kubernetes_rs_common::Error;
use kubernetes_rs_validation as validation;
use serde_json::{json, Value};
use std::path::PathBuf;

fn read(name: &str) -> Value {
    let dir =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/subresources");
    serde_json::from_str(&std::fs::read_to_string(dir.join(name)).unwrap()).unwrap()
}

fn validate(object: &Value) -> Result<(), Error> {
    match object["kind"].as_str().unwrap() {
        // `BindingREST.Create` (apiserver-registry-core pod.rs).
        "Binding" => {
            let binding: res::Binding = serde_json::from_value(object.clone()).unwrap();
            let errs = validation::pod_status::validate_pod_binding(&binding);
            if !errs.is_empty() {
                return Err(Error::aggregate(&errs));
            }
        }
        // The scale update (apiserver-registry scale.rs).
        "Scale" => {
            let scale: res::Scale = serde_json::from_value(object.clone()).unwrap();
            let errs = validation::hpa::validate_scale(&scale);
            if !errs.is_empty() {
                let name = &scale.metadata.name;
                return Err(Error::new_invalid("autoscaling", "Scale", name, errs));
            }
        }
        // The token handler (apiserver-handlers-auth authentication.rs),
        // which applies `SetDefaults_TokenRequestSpec` first.
        "TokenRequest" => {
            let seconds = object["spec"]["expirationSeconds"].as_i64().unwrap_or(3600);
            let errs = validation::token_request::validate_token_request(seconds);
            if !errs.is_empty() {
                let group = "authentication.k8s.io";
                return Err(Error::new_invalid(group, "TokenRequest", "", errs));
            }
        }
        kind => panic!("no validator for {kind}"),
    }
    Ok(())
}

/// Drop empty values, which Go omits from the Status.
fn canon(v: &Value) -> Value {
    match v {
        Value::Object(m) => m
            .iter()
            .map(|(k, x)| (k.clone(), canon(x)))
            .filter(|(_, x)| {
                !(x.is_null()
                    || x.as_str() == Some("")
                    || x.as_object().is_some_and(|o| o.is_empty()))
            })
            .collect::<serde_json::Map<_, _>>()
            .into(),
        Value::Array(a) => a.iter().map(canon).collect(),
        o => o.clone(),
    }
}

async fn status_of(result: Result<(), Error>) -> Value {
    let Err(error) = result else {
        return Value::Null;
    };
    let response = error.into_response();
    let code = response.status().as_u16();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let mut body = canon(&serde_json::from_slice(&body).unwrap());
    body["code"] = json!(code);
    body
}

#[tokio::test]
async fn subresource_validation_matches_upstream() {
    let cases = read("cases.json");
    let expected = read("expected.json");
    let cases = cases.as_array().unwrap();
    let expected = expected.as_array().unwrap();
    assert_eq!(cases.len(), expected.len(), "regenerate expected.json");
    let mut failures = Vec::new();
    for (case, upstream) in cases.iter().zip(expected) {
        assert_eq!(case["id"], upstream["id"]);
        assert!(upstream["error"].is_null(), "oracle error: {upstream}");
        let up = canon(&upstream["status"]);
        let rust = status_of(validate(&case["object"])).await;
        if up != rust {
            failures.push(json!({"id": case["id"], "upstream": up, "rust": rust}));
        }
    }
    if let Ok(path) = std::env::var("ORACLE_DUMP") {
        std::fs::write(path, serde_json::to_string_pretty(&failures).unwrap()).unwrap();
        return;
    }
    assert!(
        failures.is_empty(),
        "{} divergences: {}",
        failures.len(),
        serde_json::to_string_pretty(&failures).unwrap()
    );
}

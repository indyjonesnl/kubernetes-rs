//! The Kubernetes JSON log format (component-base/logs/json) and the RUST_LOG
//! precedence rule of the logging flags.
//!
//! Golden strings are the formats pinned by upstream's
//! staging/src/k8s.io/component-base/logs/json/json_test.go (release-1.35),
//! with the Go caller replaced by the Rust one.

use std::io;
use std::sync::{Arc, Mutex};

use kubernetes_rs_common::tracing::{
    base_directive, encode_kubernetes_json, JsonValue, KubernetesJsonFormat, SpanFieldsLayer,
};
use tracing_subscriber::layer::SubscriberExt;

fn s(k: &str, v: &str) -> (String, JsonValue) {
    (k.to_string(), JsonValue::Str(v.to_string()))
}

#[test]
fn info_record_matches_json_test_go() {
    // json_test.go: {"ts":%f,"caller":"json/json_test.go:%d","msg":"test","v":0,"ns":"default","podnum":2}
    let got = encode_kubernetes_json(
        1700000000000.5,
        Some(("staging/json/json_test.rs", 47)),
        "test",
        Some(0),
        &[s("ns", "default"), ("podnum".into(), JsonValue::Int(2))],
    );
    assert_eq!(
        got,
        "{\"ts\":1700000000000.5,\"caller\":\"json/json_test.rs:47\",\"msg\":\"test\",\"v\":0,\"ns\":\"default\",\"podnum\":2}\n"
    );
}

#[test]
fn error_record_has_no_v() {
    // json_test.go: {"ts":%f,"caller":...,"msg":"failed","err":"some error"}
    let got = encode_kubernetes_json(
        0.000123,
        Some(("a/b.rs", 1)),
        "failed",
        None,
        &[s("err", "some error")],
    );
    assert_eq!(
        got,
        "{\"ts\":0.000123,\"caller\":\"a/b.rs:1\",\"msg\":\"failed\",\"err\":\"some error\"}\n"
    );
}

#[test]
fn caller_is_the_leaf_directory_and_file() {
    let got = encode_kubernetes_json(1.0, Some(("crates/x/src/pod.rs", 9)), "m", Some(0), &[]);
    assert!(got.contains("\"caller\":\"src/pod.rs:9\""), "{got}");
    let got = encode_kubernetes_json(1.0, Some(("main.rs", 9)), "m", Some(0), &[]);
    assert!(got.contains("\"caller\":\"main.rs:9\""), "{got}");
    // No caller: the key is omitted.
    let got = encode_kubernetes_json(1.0, None, "m", Some(0), &[]);
    assert_eq!(got, "{\"ts\":1,\"msg\":\"m\",\"v\":0}\n");
}

#[test]
fn strings_are_escaped_like_zap() {
    let got = encode_kubernetes_json(1.0, None, "a\"b\\c\nd\re\tf\u{8}g\u{1}h<&>é", Some(0), &[]);
    assert_eq!(
        got,
        "{\"ts\":1,\"msg\":\"a\\\"b\\\\c\\nd\\re\\tf\\u0008g\\u0001h<&>é\",\"v\":0}\n"
    );
}

#[test]
fn value_types_are_typed_json() {
    let got = encode_kubernetes_json(
        1.0,
        None,
        "m",
        Some(0),
        &[
            ("i".into(), JsonValue::Int(-3)),
            ("u".into(), JsonValue::Uint(7)),
            ("b".into(), JsonValue::Bool(true)),
            ("f".into(), JsonValue::Float(1.5)),
            ("n".into(), JsonValue::Float(f64::NAN)),
            ("p".into(), JsonValue::Float(f64::INFINITY)),
        ],
    );
    assert!(
        got.ends_with(",\"i\":-3,\"u\":7,\"b\":true,\"f\":1.5,\"n\":\"NaN\",\"p\":\"+Inf\"}\n"),
        "{got}"
    );
}

#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<u8>>>);

impl io::Write for Capture {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn the_fmt_layer_emits_the_kubernetes_schema() {
    let cap = Capture::default();
    let c = cap.clone();
    let sub = tracing_subscriber::fmt()
        .event_format(KubernetesJsonFormat)
        .with_writer(move || c.clone())
        .finish();
    tracing::subscriber::with_default(sub, || {
        tracing::info!(ns = "default", podnum = 2, "test");
        tracing::error!("failed");
    });
    let out = String::from_utf8(cap.0.lock().unwrap().clone()).unwrap();
    let lines: Vec<&str> = out.lines().collect();
    assert_eq!(lines.len(), 2, "{out}");
    let v: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(v["msg"], "test");
    assert_eq!(v["v"], 0);
    assert_eq!(v["ns"], "default");
    assert_eq!(v["podnum"], 2);
    assert!(v["ts"].is_f64() || v["ts"].is_u64());
    assert!(v["caller"].as_str().unwrap().contains("k8s_json_log.rs:"));
    // Key order: ts, caller, msg, v, then the key/values.
    assert!(
        lines[0].starts_with("{\"ts\":") && lines[0].contains(",\"msg\":\"test\",\"v\":0,\"ns\""),
        "{}",
        lines[0]
    );
    let e: serde_json::Value = serde_json::from_str(lines[1]).unwrap();
    assert_eq!(e["msg"], "failed");
    assert!(e.get("v").is_none());
}

#[test]
fn rust_log_applies_unless_an_explicit_verbosity_flag_was_given() {
    // No explicit flag: RUST_LOG still wins over --log-level (legacy behaviour).
    assert_eq!(base_directive(Some("warn"), "info", false), "warn");
    // RUST_LOG=error with --v=5 must not silence the requested verbosity.
    assert_eq!(base_directive(Some("error"), "debug", true), "debug");
    // Unset or invalid RUST_LOG falls back to the flag-derived directive.
    assert_eq!(base_directive(None, "info", false), "info");
    assert_eq!(base_directive(Some("=="), "info", false), "info");
}

fn capture_with_spans(f: impl FnOnce()) -> Vec<serde_json::Value> {
    let cap = Capture::default();
    let c = cap.clone();
    let sub = tracing_subscriber::registry().with(SpanFieldsLayer).with(
        tracing_subscriber::fmt::layer()
            .event_format(KubernetesJsonFormat)
            .with_writer(move || c.clone()),
    );
    tracing::subscriber::with_default(sub, f);
    let out = String::from_utf8(cap.0.lock().unwrap().clone()).unwrap();
    out.lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

#[test]
fn span_fields_are_contextual_values_outermost_first() {
    let mut raw = String::new();
    let cap = Capture::default();
    let c = cap.clone();
    let sub = tracing_subscriber::registry().with(SpanFieldsLayer).with(
        tracing_subscriber::fmt::layer()
            .event_format(KubernetesJsonFormat)
            .with_writer(move || c.clone()),
    );
    tracing::subscriber::with_default(sub, || {
        let outer = tracing::info_span!("request", requestID = "abc123", namespace = "default");
        let _o = outer.enter();
        let inner = tracing::info_span!("step", attempt = 2);
        let _i = inner.enter();
        tracing::info!(k = 1, "inner");
    });
    raw.push_str(&String::from_utf8(cap.0.lock().unwrap().clone()).unwrap());
    // zap writes WithValues fields right after the message, then v, then the call's key/values.
    assert!(
        raw.contains(
            ",\"msg\":\"inner\",\"requestID\":\"abc123\",\"namespace\":\"default\",\"attempt\":2,\"v\":0,\"k\":1}"
        ),
        "{raw}"
    );
}

#[test]
fn span_fields_recorded_later_appear_and_leaving_the_span_drops_them() {
    let recs = capture_with_spans(|| {
        let span = tracing::info_span!("op", user = tracing::field::Empty);
        {
            let _e = span.enter();
            span.record("user", "bob");
            tracing::info!("inside");
        }
        tracing::info!("outside");
    });
    assert_eq!(recs[0]["user"], "bob");
    assert!(recs[1].get("user").is_none());
}

#[test]
fn error_records_carry_span_fields_too() {
    let recs = capture_with_spans(|| {
        let span = tracing::info_span!("op", id = 7);
        let _e = span.enter();
        tracing::error!("boom");
    });
    assert_eq!(recs[0]["id"], 7);
    assert!(recs[0].get("v").is_none());
}

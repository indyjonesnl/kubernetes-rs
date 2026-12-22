//! klog text format (`component-base/logs/api/v1/text.go` -> `klog/textlogger`).

use kubernetes_rs_common::tracing::{encode_klog_text, JsonValue, KlogTextFormat, SpanFieldsLayer};
use std::io;
use std::sync::{Arc, Mutex};
use tracing_subscriber::layer::SubscriberExt;

fn time() -> chrono::NaiveDateTime {
    chrono::NaiveDate::from_ymd_opt(2026, 1, 2)
        .unwrap()
        .and_hms_micro_opt(3, 4, 5, 6789)
        .unwrap()
}

fn kv(k: &str, v: JsonValue) -> (String, JsonValue) {
    (k.to_string(), v)
}

fn s(v: &str) -> JsonValue {
    JsonValue::Str(v.to_string())
}

#[test]
fn header_is_severity_date_time_pid_and_file_base_name() {
    let got = encode_klog_text(
        'I',
        time(),
        42,
        Some(("crates/kubelet/src/pod.rs", 7)),
        "Started \"pod\"",
        &[],
        &[
            kv("pod", s("ns/a")),
            kv("n", JsonValue::Int(3)),
            kv("ok", JsonValue::Bool(true)),
        ],
    );
    assert_eq!(
        got,
        "I0102 03:04:05.006789      42 pod.rs:7] \"Started \\\"pod\\\"\" pod=\"ns/a\" n=3 ok=true\n"
    );
}

#[test]
fn multi_line_strings_are_indented_blocks() {
    let got = |v: &str| encode_klog_text('I', time(), 1, None, "m", &[], &[kv("k", s(v))]);
    assert!(got("a\nb").ends_with("\"m\" k=<\n\ta\n\tb\n >\n"));
    assert!(got("a\n").ends_with("\"m\" k=<\n\ta\n >\n"));
    assert!(got("a").starts_with("I0102 03:04:05.006789       1 ???:1] "));
}

#[test]
fn err_comes_first_on_error_records_and_call_keys_override_context() {
    let got = encode_klog_text(
        'E',
        time(),
        1,
        None,
        "failed",
        &[kv("node", s("old")), kv("ctx", JsonValue::Uint(1))],
        &[kv("node", s("new")), kv("err", s("boom"))],
    );
    assert!(
        got.ends_with("\"failed\" err=\"boom\" ctx=1 node=\"new\"\n"),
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
fn events_are_formatted_with_severity_and_span_fields() {
    let out = Capture::default();
    let writer = out.clone();
    let subscriber = tracing_subscriber::registry().with(SpanFieldsLayer).with(
        tracing_subscriber::fmt::layer()
            .event_format(KlogTextFormat)
            .with_writer(move || writer.clone()),
    );
    tracing::subscriber::with_default(subscriber, || {
        let _span = tracing::info_span!("sync", pod = "a").entered();
        tracing::warn!(attempt = 2, "retrying");
        tracing::debug!(path = %"/x", "verbose");
    });
    let text = String::from_utf8(out.0.lock().unwrap().clone()).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert!(lines[0].starts_with('W'), "{text}");
    assert!(lines[0].contains(" klog_text_log.rs:"), "{text}");
    assert!(
        lines[0].ends_with("] \"retrying\" pod=\"a\" attempt=2"),
        "{text}"
    );
    assert!(lines[1].starts_with('I'), "{text}");
    assert!(
        lines[1].ends_with("] \"verbose\" pod=\"a\" path=\"/x\""),
        "{text}"
    );
}

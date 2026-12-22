//! The `ContextualLogging` gate (component-base/logs/api/v1/options.go:`apply`).
//!
//! Each test installs the process-wide subscriber, so they rely on nextest
//! running every test in its own process.

use std::io;
use std::sync::{Arc, Mutex};

use kubernetes_rs_common::feature_gates::set_from_str;
use kubernetes_rs_common::tracing::BoxedMakeWriter;
use kubernetes_rs_logging::apply::{apply_with_options, LoggingOptions};
use kubernetes_rs_logging::types::{LoggingConfiguration, DEFAULT_LOG_FORMAT, JSON_LOG_FORMAT};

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

/// The line logged inside a span carrying `pod="ns/a"`.
fn line(format: &str, gates: &str) -> String {
    set_from_str(gates).unwrap();
    let out = Capture::default();
    let writer = out.clone();
    let config = LoggingConfiguration {
        format: format.to_string(),
        ..LoggingConfiguration::default()
    };
    let streams = LoggingOptions {
        error_stream: Some(BoxedMakeWriter::new(move || writer.clone())),
        info_stream: None,
    };
    let _flush = apply_with_options("test", "info", &config, streams).unwrap();
    tracing::info_span!("sync", pod = "ns/a").in_scope(|| tracing::info!(attempt = 2, "retrying"));
    let text = String::from_utf8(out.0.lock().unwrap().clone()).unwrap();
    text.lines()
        .find(|l| l.contains("retrying"))
        .unwrap_or_else(|| panic!("no record in {text:?}"))
        .to_string()
}

#[test]
fn text_has_context_fields_when_enabled() {
    let got = line(DEFAULT_LOG_FORMAT, "ContextualLogging=true");
    assert!(
        got.ends_with("\"retrying\" pod=\"ns/a\" attempt=2"),
        "{got}"
    );
}

#[test]
fn text_has_no_context_fields_when_disabled() {
    let got = line(DEFAULT_LOG_FORMAT, "ContextualLogging=false");
    assert!(got.ends_with("\"retrying\" attempt=2"), "{got}");
}

#[test]
fn json_has_context_fields_when_enabled() {
    let got = line(JSON_LOG_FORMAT, "ContextualLogging=true");
    assert!(got.contains("\"pod\":\"ns/a\""), "{got}");
}

#[test]
fn json_has_no_context_fields_when_disabled() {
    let got = line(JSON_LOG_FORMAT, "ContextualLogging=false");
    assert!(!got.contains("ns/a"), "{got}");
    assert!(got.contains("\"attempt\":2"), "{got}");
}

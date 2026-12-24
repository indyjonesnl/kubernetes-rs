//! vmodule matching, output routing and flushing (klog / component-base logs).

use std::io;
use std::sync::{Arc, Mutex};

use kubernetes_rs_common::tracing::reload_directive;
use kubernetes_rs_common::tracing::{BoxedMakeWriter, KlogTextFormat, KubernetesJsonFormat};
use kubernetes_rs_logging::apply::{
    effective_vmodule, flush_logs, level_for_verbosity, output_writer, pattern_matches,
    vmodule_enabled, vmodule_file_name, vmodule_verbosity, LoggingOptions,
};
use kubernetes_rs_logging::flags::parse_vmodule;
use kubernetes_rs_logging::types::{OutputRoutingOptions, VModuleItem};
use tracing::Level;

#[test]
fn verbosity_maps_onto_tracing_levels() {
    assert_eq!(level_for_verbosity(0), None);
    assert_eq!(level_for_verbosity(2), Some(Level::INFO));
    assert_eq!(level_for_verbosity(4), Some(Level::DEBUG));
    assert_eq!(level_for_verbosity(9), Some(Level::TRACE));
}

#[test]
fn file_name_is_the_basename_without_extension() {
    // loggingT.setV: strip the source suffix, then everything up to the last '/'.
    assert_eq!(vmodule_file_name("crates/kubelet/src/pod.rs"), "pod");
    assert_eq!(vmodule_file_name("pod.rs"), "pod");
    assert_eq!(vmodule_file_name("src/a.b.rs"), "a.b");
}

#[test]
fn patterns_are_filepath_match_globs() {
    assert!(pattern_matches("pod", "pod"));
    assert!(pattern_matches("po*", "pod"));
    assert!(pattern_matches("p?d", "pod"));
    assert!(!pattern_matches("pod", "pods"));
    assert!(pattern_matches("pod[0-9]", "pod7"));
    assert!(!pattern_matches("pod[0-9]", "podx"));
    assert!(pattern_matches("pod[^0-9]", "podx"));
    assert!(pattern_matches("\\*pod", "*pod"));
    // A malformed pattern never matches (klog drops the error).
    assert!(!pattern_matches("pod[", "pod["));
}

#[test]
fn a_slash_in_the_pattern_is_not_path_matching() {
    // klog only ever sees the basename, so a pattern with a slash cannot match.
    let items = parse_vmodule("src/pod=3,kubelet/*=3").unwrap();
    assert_eq!(vmodule_verbosity(&items, "crates/kubelet/src/pod.rs"), None);
}

#[test]
fn zero_verbosity_entries_are_ignored_like_klog_module_spec_set() {
    let items = parse_vmodule("pod=0,pod*=5").unwrap();
    // The flag value keeps the zero item (VModuleConfigurationPflag) ...
    assert_eq!(items.len(), 2);
    // ... klog's moduleSpec.Set drops it, so the later pattern applies.
    assert_eq!(effective_vmodule(&items).len(), 1);
    let eff = effective_vmodule(&items);
    assert_eq!(vmodule_verbosity(&eff, "src/pod.rs"), Some(5));
}

#[test]
fn first_matching_pattern_wins() {
    let items = vec![
        VModuleItem {
            file_pattern: "pod*".into(),
            verbosity: 2,
        },
        VModuleItem {
            file_pattern: "pod".into(),
            verbosity: 9,
        },
    ];
    assert_eq!(vmodule_verbosity(&items, "a/pod.rs"), Some(2));
    assert_eq!(vmodule_verbosity(&items, "a/other.rs"), None);
}

// ---- output routing -------------------------------------------------------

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

impl Capture {
    fn writer(&self) -> BoxedMakeWriter {
        let c = self.clone();
        BoxedMakeWriter::new(move || c.clone())
    }
    fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

struct Streams {
    info: Capture,
    error: Capture,
}

fn streams() -> (Streams, LoggingOptions) {
    let s = Streams {
        info: Capture::default(),
        error: Capture::default(),
    };
    let o = LoggingOptions {
        error_stream: Some(s.error.writer()),
        info_stream: Some(s.info.writer()),
    };
    (s, o)
}

/// Emit an info, a warning and an error event through the routed writer.
fn emit(json: bool, w: BoxedMakeWriter) {
    let b = tracing_subscriber::fmt()
        .with_max_level(Level::TRACE)
        .with_ansi(false)
        .with_writer(w);
    if json {
        tracing::subscriber::with_default(b.event_format(KubernetesJsonFormat).finish(), || {
            tracing::info!("info-msg");
            tracing::warn!("warn-msg");
            tracing::error!("error-msg");
        });
    } else {
        tracing::subscriber::with_default(b.event_format(KlogTextFormat).finish(), || {
            tracing::info!("info-msg");
            tracing::warn!("warn-msg");
            tracing::error!("error-msg");
        });
    }
}

fn routing(split: bool, buffer: i64) -> OutputRoutingOptions {
    OutputRoutingOptions {
        split_stream: split,
        info_buffer_size: buffer.into(),
    }
}

#[test]
fn json_without_split_stream_writes_everything_to_stderr() {
    let (s, o) = streams();
    emit(true, output_writer(true, &routing(false, 0), o));
    assert_eq!(s.info.text(), "");
    let e = s.error.text();
    assert!(e.contains("info-msg") && e.contains("warn-msg") && e.contains("error-msg"));
}

#[test]
fn text_without_split_stream_writes_everything_to_stderr() {
    let (s, o) = streams();
    emit(false, output_writer(false, &routing(false, 0), o));
    assert_eq!(s.info.text(), "");
    let e = s.error.text();
    assert!(e.contains("info-msg") && e.contains("warn-msg") && e.contains("error-msg"));
}

#[test]
fn json_split_stream_sends_only_errors_to_stderr() {
    let (s, o) = streams();
    emit(true, output_writer(true, &routing(true, 0), o));
    let (i, e) = (s.info.text(), s.error.text());
    assert!(i.contains("info-msg") && i.contains("warn-msg") && !i.contains("error-msg"));
    assert!(e.contains("error-msg") && !e.contains("info-msg") && !e.contains("warn-msg"));
}

#[test]
fn text_split_stream_sends_warnings_and_errors_to_stderr() {
    // text.go klogMsgRouter: only the 'I' severity goes to the info stream.
    let (s, o) = streams();
    emit(false, output_writer(false, &routing(true, 0), o));
    let (i, e) = (s.info.text(), s.error.text());
    assert!(i.contains("info-msg") && !i.contains("warn-msg") && !i.contains("error-msg"));
    assert!(e.contains("warn-msg") && e.contains("error-msg") && !e.contains("info-msg"));
}

#[test]
fn buffer_size_without_split_stream_does_not_buffer() {
    // json.go Factory.Create buffers only inside the SplitStream branch.
    let (s, o) = streams();
    emit(true, output_writer(true, &routing(false, 4096), o));
    assert!(s.error.text().contains("info-msg"));
    assert_eq!(s.info.text(), "");
}

#[test]
fn split_stream_buffers_info_until_flushed_and_errors_are_immediate() {
    let (s, o) = streams();
    emit(true, output_writer(true, &routing(true, 1 << 20), o));
    assert_eq!(s.info.text(), "", "info stays buffered");
    assert!(
        s.error.text().contains("error-msg"),
        "errors are unbuffered"
    );
    flush_logs();
    let i = s.info.text();
    assert!(i.contains("info-msg") && i.contains("warn-msg"));
}

#[test]
fn a_record_larger_than_the_buffer_is_written_through() {
    // bufferedWriter.Write: it bypasses the (flushed) buffer when it cannot fit.
    let (s, o) = streams();
    emit(true, output_writer(true, &routing(true, 8), o));
    assert!(s.info.text().contains("info-msg"));
}

// ---- runtime verbosity (/debug/flags/v) -------------------------------------

#[test]
fn runtime_verbosity_applies_to_files_not_matched_by_vmodule() {
    // kubelet --v=0 --vmodule=pod=5, then /debug/flags/v sets 5.
    let items = parse_vmodule("pod=5").unwrap();
    let info = Some(Level::INFO);
    let enabled = |v, file, level| vmodule_enabled(&items, info, v, Some(file), level);
    assert!(!enabled(0, "src/other.rs", Level::DEBUG));
    assert!(enabled(0, "src/pod.rs", Level::DEBUG));
    assert!(
        enabled(5, "src/other.rs", Level::DEBUG),
        "the new -v reaches every file"
    );
    // Back to 0: only the matched file stays verbose.
    assert!(!enabled(0, "src/other.rs", Level::DEBUG));
    // klog V(): the file level never lowers the global one.
    let low = parse_vmodule("pod=1").unwrap();
    assert!(vmodule_enabled(
        &low,
        info,
        5,
        Some("src/pod.rs"),
        Level::DEBUG
    ));
}

#[test]
fn runtime_verbosity_zero_restores_the_configured_level() {
    // --v=5 started at "debug"; the reset directive is the original --log-level.
    assert_eq!(reload_directive(5, "info", None), "debug");
    assert_eq!(reload_directive(0, "info", None), "info");
}

#[test]
fn the_global_filter_never_drops_below_the_widest_vmodule_level() {
    // --vmodule=pod=5 needs debug reachable at every runtime verbosity.
    let m = Some(Level::DEBUG);
    assert_eq!(reload_directive(0, "info", m), "debug");
    assert_eq!(reload_directive(2, "info", m), "debug");
    assert_eq!(reload_directive(7, "info", m), "trace");
}

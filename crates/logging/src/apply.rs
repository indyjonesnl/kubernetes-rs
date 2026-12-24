//! Applying a validated [`LoggingConfiguration`] to the tracing subscriber.
//!
//! Port of `component-base/logs/api/v1/options.go:apply` (format selection,
//! verbosity, vmodule, output streams, flush frequency) onto tracing. Where
//! tracing has no counterpart the mapping is stated on the item.

use std::io::{self, BufWriter, Write};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use anyhow::{anyhow, Result};
use kubernetes_rs_common::feature_gates::LocalGates;
use kubernetes_rs_common::tracing::{
    init_tracing, register_flusher, runtime_verbosity, verbosity_directive, BoxedMakeWriter,
    EventFilter, LogFormat, TracingOptions,
};
use kubernetes_rs_validation_base::field::Path;
use tracing::Level;
use tracing_subscriber::fmt::writer::MakeWriterExt;
use tracing_subscriber::fmt::MakeWriter;

use crate::filepath_match::filepath_match;
use crate::flags::LoggingArgs;
use crate::types::{LoggingConfiguration, OutputRoutingOptions, VModuleItem, JSON_LOG_FORMAT};
use crate::validate::validate;

/// klog verbosity → tracing level. Rust-specific: klog `-v` has no tracing
/// counterpart. Same convention as `kubernetes_rs_common::tracing::
/// verbosity_directive` (which the `/debug/flags/v` handler uses): 0 keeps the
/// configured level, 1-3 info, 4-5 debug, 6+ trace.
pub fn level_for_verbosity(v: u32) -> Option<Level> {
    match v {
        0 => None,
        1..=3 => Some(Level::INFO),
        4..=5 => Some(Level::DEBUG),
        _ => Some(Level::TRACE),
    }
}

/// `LoggingOptions` (options.go): overrides for the output streams, meant for
/// tests. Unset streams default to stderr (`ErrorStream`) and stdout
/// (`InfoStream`).
#[derive(Default)]
pub struct LoggingOptions {
    pub error_stream: Option<BoxedMakeWriter>,
    pub info_stream: Option<BoxedMakeWriter>,
}

/// `ValidateAndApply` (options.go): validate against the feature gates, then
/// initialise tracing from the flags. `log_level` is the binary's legacy
/// `--log-level`; it stays the base level when `-v` is 0.
///
/// Like upstream's `defer logs.FlushLogs()` in `component-base/cli/run.go:run`,
/// the returned guard flushes buffered log output when it is dropped: hold it
/// for the life of `main`.
pub fn init_from_flags(service: &str, log_level: &str, args: &LoggingArgs) -> Result<LogFlush> {
    let gates = LocalGates::deep_copy();
    let config = args.to_config();
    let errs = validate(
        &config,
        &|name| gates.enabled_by_name(name),
        &Path::new("logging"),
    );
    if !errs.is_empty() {
        return Err(anyhow!(
            "{}",
            kubernetes_rs_common::error::Error::aggregate_message(&errs)
        ));
    }
    apply(service, log_level, &config)
}

/// `apply` (options.go) for an already validated configuration.
pub fn apply(service: &str, log_level: &str, c: &LoggingConfiguration) -> Result<LogFlush> {
    apply_with_options(service, log_level, c, LoggingOptions::default())
}

/// `ValidateAndApplyWithOptions`' apply step.
pub fn apply_with_options(
    service: &str,
    log_level: &str,
    c: &LoggingConfiguration,
    streams: LoggingOptions,
) -> Result<LogFlush> {
    let vmodule = effective_vmodule(&c.vmodule);
    let global = level_for_verbosity(c.verbosity).or_else(|| log_level.parse::<Level>().ok());
    let mut base = if c.verbosity > 0 {
        verbosity_directive(c.verbosity, log_level)
    } else {
        log_level.to_string()
    };
    let mut options = TracingOptions {
        format: if c.format == JSON_LOG_FORMAT {
            LogFormat::Json
        } else {
            LogFormat::Text
        },
        // An explicit Kubernetes verbosity flag must not be silently
        // overridden by the ambient RUST_LOG (Rust-specific variable with no
        // upstream counterpart): -v / --vmodule win, RUST_LOG still applies
        // when neither is given.
        ignore_rust_log: c.verbosity > 0 || !vmodule.is_empty(),
        verbosity: c.verbosity,
        // options.go:`apply`: `featureGate.Enabled(ContextualLogging)`.
        disable_contextual_logging: !LocalGates::deep_copy().enabled_by_name("ContextualLogging"),
        ..TracingOptions::default()
    };
    if options.ignore_rust_log {
        // Runtime verbosity 0 (/debug/flags/v) restores the configured level,
        // not the one an explicit -v derived at start-up.
        options.reset_directive = Some(log_level.to_string());
    }

    if !vmodule.is_empty() {
        // The global filter must let the most verbose vmodule level through;
        // the per-event filter then applies klog's V() rule to every file.
        let widest = vmodule
            .iter()
            .filter_map(|i| level_for_verbosity(i.verbosity))
            .chain(global)
            .max();
        if let Some(l) = widest {
            base = l.as_str().to_ascii_lowercase();
        }
        options.min_level = vmodule
            .iter()
            .filter_map(|i| level_for_verbosity(i.verbosity))
            .max();
        options.event_filter = Some(vmodule_filter(vmodule, log_level.parse::<Level>().ok()));
    }

    let routing = if c.format == JSON_LOG_FORMAT {
        &c.options.json
    } else {
        &c.options.text
    };
    let buffered = routing.split_stream && routing.info_buffer_size.value() > 0;
    options.writer = Some(output_writer(c.format == JSON_LOG_FORMAT, routing, streams));

    init_tracing(service, &base, options)?;
    if buffered {
        start_flush_daemon(Duration::from_nanos(c.flush_frequency.max(1) as u64));
    }
    Ok(LogFlush(()))
}

/// Drop guard: `logs.FlushLogs()` (logs.go) at the end of `main`.
#[must_use = "dropping the guard immediately flushes and then forgets it; hold it until main returns"]
pub struct LogFlush(());

impl Drop for LogFlush {
    fn drop(&mut self) {
        flush_logs();
    }
}

pub use kubernetes_rs_common::tracing::{flush_and_exit, EXIT_FLUSH_TIMEOUT};

/// `--vmodule` items as klog's `moduleSpec.Set` keeps them: entries with
/// verbosity 0 are dropped ("It's harmless but no point in paying the
/// overhead", klog.go `parseModuleSpec`), so a later matching pattern applies.
pub fn effective_vmodule(items: &[VModuleItem]) -> Vec<VModuleItem> {
    items.iter().filter(|i| i.verbosity != 0).cloned().collect()
}

/// `--vmodule`: per-file verbosity, klog's `V()` rule: a call is enabled when
/// the global verbosity OR the verbosity of the first matching pattern is at
/// least its level. `file` is the source path tracing records for the event.
///
/// The global verbosity is read per event ([`runtime_verbosity`]), so a
/// runtime change through `/debug/flags/v` applies to every file, like klog's
/// one process-wide `-v` (`SetVerbosityLevel` callbacks in options.go).
fn vmodule_filter(items: Vec<VModuleItem>, base_level: Option<Level>) -> EventFilter {
    Arc::new(move |meta| {
        vmodule_enabled(
            &items,
            base_level,
            runtime_verbosity(),
            meta.file(),
            *meta.level(),
        )
    })
}

/// The decision of [`vmodule_filter`] for one event. `base_level` is the
/// binary's `--log-level`, which applies while `verbosity` is 0.
pub fn vmodule_enabled(
    items: &[VModuleItem],
    base_level: Option<Level>,
    verbosity: u32,
    file: Option<&str>,
    level: Level,
) -> bool {
    let global = level_for_verbosity(verbosity).or(base_level);
    let file_level = file
        .and_then(|f| vmodule_verbosity(items, f))
        .and_then(level_for_verbosity);
    // tracing orders levels by verbosity: TRACE > DEBUG > INFO > WARN > ERROR.
    match global.max(file_level) {
        None => true,
        Some(l) => level <= l,
    }
}

/// The verbosity of the first item whose pattern matches `file`
/// (`loggingT.setV`, klog.go).
pub fn vmodule_verbosity(items: &[VModuleItem], file: &str) -> Option<u32> {
    let name = vmodule_file_name(file);
    items
        .iter()
        .find(|i| pattern_matches(&i.file_pattern, name))
        .map(|i| i.verbosity)
}

/// The text klog matches patterns against (`loggingT.setV`): the basename of
/// the source file without its extension (klog strips `.go`, here `.rs`).
pub fn vmodule_file_name(file: &str) -> &str {
    let file = file.strip_suffix(".rs").unwrap_or(file);
    file.rfind('/').map_or(file, |slash| &file[slash + 1..])
}

/// `modulePat.match`: `filepath.Match`, a malformed pattern never matches
/// (klog ignores the error). A literal pattern is a plain comparison, which
/// `filepath.Match` agrees with.
pub fn pattern_matches(pattern: &str, name: &str) -> bool {
    filepath_match(pattern, name).unwrap_or(false)
}

/// The output sink (json/json.go:`Factory.Create`, api/v1/text.go:
/// `textFactory.Create`):
///
/// * not split: everything goes to the error stream (stderr), "to prevent
///   mixing with normal program output";
/// * split: errors go to stderr, the rest to stdout. Text routes by the klog
///   severity letter (anything but `I`, so warnings too); JSON routes only
///   error level to stderr;
/// * the info side is buffered only when split *and* a buffer size is set.
pub fn output_writer(
    json: bool,
    routing: &OutputRoutingOptions,
    streams: LoggingOptions,
) -> BoxedMakeWriter {
    let error: BoxedMakeWriter = streams
        .error_stream
        .unwrap_or_else(|| BoxedMakeWriter::new(io::stderr));
    if !routing.split_stream {
        return error;
    }
    let info: BoxedMakeWriter = streams
        .info_stream
        .unwrap_or_else(|| BoxedMakeWriter::new(io::stdout));
    let info = if routing.info_buffer_size.value() > 0 {
        // "Prevent integer overflow."
        let size = routing.info_buffer_size.value().min(2 * 1024 * 1024 * 1024) as usize;
        buffered(info, size)
    } else {
        info
    };
    // tracing has no warning-less severity split: text 'W' is not 'I', so it
    // goes to the error stream; JSON only sends zap ErrorLevel and above.
    let error_max = if json { Level::ERROR } else { Level::WARN };
    BoxedMakeWriter::new(error.with_max_level(error_max).or_else(info))
}

/// Adapts a make-writer to `Write`, for use as the inner writer of a buffer.
struct Sink(BoxedMakeWriter);

impl Write for Sink {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.0.make_writer().write(data)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.0.make_writer().flush()
    }
}

type SharedBuf = Arc<Mutex<BufWriter<Sink>>>;

/// Every buffered info stream, flushed by [`flush_logs`] (upstream:
/// `RuntimeControl.Flush`, called by `klog.Flush`).
static BUFFERED: Mutex<Vec<SharedBuf>> = Mutex::new(Vec::new());
static FLUSH_DAEMON: OnceLock<()> = OnceLock::new();

/// A buffered info stream: `bufferedWriter` (text.go) /
/// `zapcore.BufferedWriteSyncer{Size}` (json.go). `BufWriter` has the same
/// no-partial-write behaviour: data that does not fit flushes the buffer
/// first, and data larger than the buffer is written straight through.
fn buffered(info: BoxedMakeWriter, size: usize) -> BoxedMakeWriter {
    register_flusher(flush_logs);
    let buf: SharedBuf = Arc::new(Mutex::new(BufWriter::with_capacity(size, Sink(info))));
    if let Ok(mut all) = BUFFERED.lock() {
        all.push(Arc::clone(&buf));
    }
    BoxedMakeWriter::new(move || BufferedGuard(Arc::clone(&buf)))
}

/// `klog.StartFlushDaemon(c.FlushFrequency)`: flush the buffered streams every
/// `--log-flush-frequency`. Rust-specific: only started when something is
/// buffered, as the unbuffered streams have nothing to flush.
fn start_flush_daemon(every: Duration) {
    FLUSH_DAEMON.get_or_init(|| {
        std::thread::spawn(move || loop {
            std::thread::sleep(every);
            flush_logs();
        });
    });
}

/// `klog.Flush` / `logs.FlushLogs`: flush every buffered stream.
pub fn flush_logs() {
    let all: Vec<SharedBuf> = BUFFERED.lock().map(|b| b.clone()).unwrap_or_default();
    for b in all {
        if let Ok(mut w) = b.lock() {
            let _ = w.flush();
        }
    }
}

struct BufferedGuard(SharedBuf);

impl Write for BufferedGuard {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.0
            .lock()
            .map_err(|_| io::Error::other("poisoned"))?
            .write(data)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.0
            .lock()
            .map_err(|_| io::Error::other("poisoned"))?
            .flush()
    }
}

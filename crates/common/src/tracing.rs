// Basic tracing initialization.
//
// Distributed tracing via OpenTelemetry (Jaeger/OTLP) was removed: it was unused
// by every binary, the `opentelemetry-*` crates pinned in `Cargo.toml` had drifted
// to incompatible major versions, and Kubernetes conformance does not require
// trace export.

use anyhow::Result;
use kubernetes_rs_validation_base::field::go_quote;
use std::fmt::Write as _;
use std::sync::OnceLock;
use tracing::field::{Field, Visit};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::filter::filter_fn;
use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::fmt::{FmtContext, FormatEvent, FormatFields};
use tracing_subscriber::layer::{Layer, SubscriberExt};
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{reload, EnvFilter, Registry};

/// The reloadable filter installed by [`init_basic_tracing`] plus the filter
/// directive it started from, so verbosity 0 can restore it.
struct FilterControl {
    handle: reload::Handle<EnvFilter, Registry>,
    base: String,
    /// The most verbose level a per-file (`--vmodule`) override can ask for;
    /// the global filter must never drop below it.
    min_level: Option<Level>,
}

/// The current klog-style verbosity (`-v`), shared by the global filter and any
/// per-event filter: set at start-up from the flags and changed at runtime by
/// [`set_verbosity`] (`/debug/flags/v`), as klog's `-v` is one process-wide value.
static RUNTIME_VERBOSITY: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

/// The verbosity currently in effect.
pub fn runtime_verbosity() -> u32 {
    RUNTIME_VERBOSITY.load(std::sync::atomic::Ordering::Relaxed)
}

/// Process-wide log flushing, the `klog.Flush` / `klog.FlushAndExit` pair
/// (klog exit.go): any crate can end the process through [`flush_and_exit`]
/// without knowing which output buffers the logging flags configured.
static FLUSHERS: std::sync::Mutex<Vec<fn()>> = std::sync::Mutex::new(Vec::new());

/// Register a function [`flush_all`] calls (a buffered log stream's flush).
pub fn register_flusher(f: fn()) {
    if let Ok(mut all) = FLUSHERS.lock() {
        if !all.contains(&f) {
            all.push(f);
        }
    }
}

/// `klog.Flush`: run every registered flusher.
pub fn flush_all() {
    let all: Vec<fn()> = FLUSHERS.lock().map(|f| f.clone()).unwrap_or_default();
    for f in all {
        f();
    }
}

/// `klog.ExitFlushTimeout` (klog exit.go).
pub const EXIT_FLUSH_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// `klog.FlushAndExit` (klog exit.go): flush for at most `timeout`, then exit.
/// Use it instead of `std::process::exit` on every fatal path that can run
/// after logging is set up, so buffered messages (usually the very error that
/// causes the exit) are not lost; `std::process::exit` skips destructors.
pub fn flush_and_exit(timeout: std::time::Duration, code: i32) -> ! {
    // timeoutFlush: the flush runs on its own thread because it takes locks
    // and may block; the exit must not wait longer than the timeout.
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        flush_all();
        let _ = tx.send(());
    });
    let _ = rx.recv_timeout(timeout);
    std::process::exit(code)
}

static FILTER_CONTROL: OnceLock<FilterControl> = OnceLock::new();

/// A per-event predicate evaluated by the fmt layer after the (reloadable)
/// global filter has accepted the event. Used by `kubernetes-rs-logging` to
/// implement klog's `--vmodule` (per-file verbosity).
pub type EventFilter = std::sync::Arc<dyn Fn(&tracing::Metadata<'_>) -> bool + Send + Sync>;

/// Where and how the fmt layer writes: the output format and sink chosen by
/// `--logging-format` / `--log-*-split-stream`.
pub type BoxedMakeWriter = tracing_subscriber::fmt::writer::BoxMakeWriter;

/// Output format of the fmt layer (`--logging-format`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum LogFormat {
    #[default]
    Text,
    Json,
}

/// Everything beyond the filter directive that shapes the subscriber.
#[derive(Default)]
pub struct TracingOptions {
    pub format: LogFormat,
    pub event_filter: Option<EventFilter>,
    pub writer: Option<BoxedMakeWriter>,
    /// Ignore `RUST_LOG` and use the directive passed to [`init_tracing`]:
    /// set when an explicit Kubernetes verbosity flag (`-v`, `--vmodule`) was
    /// given, which must not be silently overridden by the environment.
    pub ignore_rust_log: bool,
    /// The configured `-v` (0 when unset); becomes [`runtime_verbosity`].
    pub verbosity: u32,
    /// The directive verbosity 0 restores at runtime, when it is not the one
    /// the process starts with (an explicit `-v` starts at a derived level).
    pub reset_directive: Option<String>,
    /// See [`FilterControl::min_level`]: the widest per-file override.
    pub min_level: Option<Level>,
    /// The `ContextualLogging` gate is off: span fields, the counterpart of
    /// klog's contextual `WithValues`, are not collected (`klog.LoggerWithValues`
    /// and `klog.NewContext` return their input unchanged, klog
    /// contextual.go). Upstream enables it when there is no feature gate
    /// (component-base/logs/api/v1/options.go:`apply`).
    pub disable_contextual_logging: bool,
}

/// The filter directive for runtime verbosity `v`: [`verbosity_directive`],
/// raised to `min_level` so per-file overrides stay reachable.
pub fn reload_directive(v: u32, base: &str, min_level: Option<Level>) -> String {
    let d = verbosity_directive(v, base);
    match min_level {
        None => d,
        Some(m) => match d.parse::<Level>() {
            Ok(c) if c > m => c,
            _ => m,
        }
        .as_str()
        .to_ascii_lowercase(),
    }
}

/// The base filter directive: `RUST_LOG` when set and valid (unless
/// `ignore_rust_log`), otherwise `log_level`.
pub fn base_directive(rust_log: Option<&str>, log_level: &str, ignore_rust_log: bool) -> String {
    rust_log
        .filter(|_| !ignore_rust_log)
        .filter(|v| EnvFilter::try_new(v).is_ok())
        .unwrap_or(log_level)
        .to_string()
}

/// Initialize the global tracing subscriber with stdout fmt output.
///
/// `RUST_LOG` overrides `log_level` when set. The filter is reloadable so the
/// `/debug/flags/v` handler can change verbosity at runtime ([`set_verbosity`]).
pub fn init_basic_tracing(service_name: &str, log_level: &str) -> Result<()> {
    init_tracing(service_name, log_level, TracingOptions::default())
}

/// [`init_basic_tracing`] with the format, writer and per-event filter chosen by
/// the upstream logging flags.
pub fn init_tracing(service_name: &str, log_level: &str, options: TracingOptions) -> Result<()> {
    let rust_log = std::env::var("RUST_LOG").ok();
    let base = base_directive(rust_log.as_deref(), log_level, options.ignore_rust_log);
    let reset = options
        .reset_directive
        .clone()
        .unwrap_or_else(|| base.clone());
    RUNTIME_VERBOSITY.store(options.verbosity, std::sync::atomic::Ordering::Relaxed);
    let min_level = options.min_level;
    let env_filter = EnvFilter::try_new(&base).unwrap_or_else(|_| EnvFilter::new(log_level));
    let (filter, handle) = reload::Layer::new(env_filter);

    let writer: BoxedMakeWriter = options
        .writer
        .unwrap_or_else(|| BoxedMakeWriter::new(std::io::stdout));
    let event_filter = options.event_filter;
    let per_event = filter_fn(move |m| event_filter.as_ref().is_none_or(|f| f(m)));
    let fmt_layer = match options.format {
        LogFormat::Text => tracing_subscriber::fmt::layer()
            .event_format(KlogTextFormat)
            .with_writer(writer)
            .with_filter(per_event)
            .boxed(),
        LogFormat::Json => tracing_subscriber::fmt::layer()
            .event_format(KubernetesJsonFormat)
            .with_writer(writer)
            .with_filter(per_event)
            .boxed(),
    };

    let span_fields = (!options.disable_contextual_logging).then_some(SpanFieldsLayer);
    tracing_subscriber::registry()
        .with(filter)
        .with(span_fields)
        .with(fmt_layer)
        .try_init()?;
    let _ = FILTER_CONTROL.set(FilterControl {
        handle,
        base: reset,
        min_level,
    });

    tracing::info!("Initialized basic tracing for service '{}'", service_name);

    Ok(())
}

/// Map a klog-style verbosity (`/debug/flags/v`) onto the tracing filter.
///
/// Rust-specific: klog `-v` has no tracing counterpart. Convention used here:
/// 0 restores the configured filter, 1-3 `info`, 4-5 `debug`, 6+ `trace`
/// (klog's own convention is V(2) = useful steady-state info, V(4) = debug,
/// V(5)+ = trace-level).
pub fn verbosity_directive(v: u32, base: &str) -> String {
    match v {
        0 => base.to_string(),
        1..=3 => "info".to_string(),
        4..=5 => "debug".to_string(),
        _ => "trace".to_string(),
    }
}

/// Apply a klog-style verbosity to the live subscriber. Errors when tracing
/// was not initialised through [`init_basic_tracing`].
pub fn set_verbosity(v: u32) -> Result<()> {
    let control = FILTER_CONTROL
        .get()
        .ok_or_else(|| anyhow::anyhow!("logging is not initialised"))?;
    let filter = EnvFilter::try_new(reload_directive(v, &control.base, control.min_level))?;
    control.handle.reload(filter)?;
    RUNTIME_VERBOSITY.store(v, std::sync::atomic::Ordering::Relaxed);
    Ok(())
}

/// A value in a structured log record.
#[derive(Clone, Debug, PartialEq)]
pub enum JsonValue {
    Str(String),
    Int(i64),
    Uint(u64),
    Float(f64),
    Bool(bool),
}

/// Append `s` as a JSON string the way zap's `jsonEncoder.safeAddString` does
/// (`go.uber.org/zap/zapcore/json_encoder.go`): only backslash, double quote
/// and control characters are escaped (newline, carriage return and tab by
/// name, the rest as a four-digit hex escape); unlike serde_json, backspace
/// and form feed use the hex form too.
fn push_json_string(out: &mut String, s: &str) {
    out.push('"');
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

fn push_json_value(out: &mut String, v: &JsonValue) {
    match v {
        JsonValue::Str(s) => push_json_string(out, s),
        JsonValue::Int(i) => {
            let _ = write!(out, "{i}");
        }
        JsonValue::Uint(u) => {
            let _ = write!(out, "{u}");
        }
        JsonValue::Bool(b) => {
            let _ = write!(out, "{b}");
        }
        // zap `AppendFloat`: NaN and the infinities are strings.
        JsonValue::Float(f) if f.is_nan() => out.push_str("\"NaN\""),
        JsonValue::Float(f) if f.is_infinite() => {
            out.push_str(if *f > 0.0 { "\"+Inf\"" } else { "\"-Inf\"" })
        }
        JsonValue::Float(f) => {
            let _ = write!(out, "{f}");
        }
    }
}

/// `zapcore.EntryCaller.TrimmedPath` (`ShortCallerEncoder`): the leaf
/// directory and file name, `dir/file.rs:LINE`.
fn short_caller(file: &str, line: u32) -> String {
    let trimmed = match file.rfind('/').and_then(|i| file[..i].rfind('/')) {
        Some(i) => &file[i + 1..],
        None => file,
    };
    format!("{trimmed}:{line}")
}

/// One record in Kubernetes' JSON log format: `json.NewJSONLogger`'s default
/// `zapcore.EncoderConfig` (`component-base/logs/json/json.go`) as driven by
/// zapr: `{"ts":<epoch millis>,"caller":"dir/file:line","msg":...,"v":N,<key/values>}`.
/// Error records (`logr.Error`) carry no `v`. Encoder order is
/// `zapcore.jsonEncoder.EncodeEntry`: time, logger name, caller, message, fields.
pub fn encode_kubernetes_json(
    ts_millis: f64,
    caller: Option<(&str, u32)>,
    msg: &str,
    verbosity: Option<u32>,
    fields: &[(String, JsonValue)],
) -> String {
    encode_kubernetes_json_with_context(ts_millis, caller, msg, &[], verbosity, fields)
}

/// [`encode_kubernetes_json`] with contextual key/values (the logger's
/// `WithValues`), which zap writes between the message and the call's fields.
pub fn encode_kubernetes_json_with_context(
    ts_millis: f64,
    caller: Option<(&str, u32)>,
    msg: &str,
    context: &[(String, JsonValue)],
    verbosity: Option<u32>,
    fields: &[(String, JsonValue)],
) -> String {
    let mut out = String::with_capacity(128);
    out.push_str("{\"ts\":");
    push_json_value(&mut out, &JsonValue::Float(ts_millis));
    if let Some((file, line)) = caller {
        out.push_str(",\"caller\":");
        push_json_string(&mut out, &short_caller(file, line));
    }
    out.push_str(",\"msg\":");
    push_json_string(&mut out, msg);
    for (k, v) in context {
        out.push(',');
        push_json_string(&mut out, k);
        out.push(':');
        push_json_value(&mut out, v);
    }
    if let Some(v) = verbosity {
        let _ = write!(out, ",\"v\":{v}");
    }
    for (k, v) in fields {
        out.push(',');
        push_json_string(&mut out, k);
        out.push(':');
        push_json_value(&mut out, v);
    }
    out.push_str("}\n");
    out
}

/// zapr's "v" for a tracing level. Rust-specific: logr verbosity has no
/// tracing counterpart; this is the inverse of the `-v` mapping used for
/// filtering (warnings and info are always on, 4 = debug, 6 = trace).
/// Error records have no `v`.
fn json_verbosity(level: Level) -> Option<u32> {
    match level {
        Level::ERROR => None,
        Level::WARN | Level::INFO => Some(0),
        Level::DEBUG => Some(4),
        Level::TRACE => Some(6),
    }
}

#[derive(Default)]
struct JsonFields {
    msg: Option<String>,
    fields: Vec<(String, JsonValue)>,
    /// Span fields: a field named `message` is an ordinary key there.
    keep_message: bool,
}

impl JsonFields {
    fn push(&mut self, f: &Field, v: JsonValue) {
        if f.name() == "message" && !self.keep_message {
            self.msg = Some(match v {
                JsonValue::Str(s) => s,
                other => format!("{other:?}"),
            });
        } else {
            self.fields.push((f.name().to_string(), v));
        }
    }
}

impl Visit for JsonFields {
    fn record_str(&mut self, f: &Field, v: &str) {
        self.push(f, JsonValue::Str(v.to_string()));
    }
    fn record_i64(&mut self, f: &Field, v: i64) {
        self.push(f, JsonValue::Int(v));
    }
    fn record_u64(&mut self, f: &Field, v: u64) {
        self.push(f, JsonValue::Uint(v));
    }
    fn record_f64(&mut self, f: &Field, v: f64) {
        self.push(f, JsonValue::Float(v));
    }
    fn record_bool(&mut self, f: &Field, v: bool) {
        self.push(f, JsonValue::Bool(v));
    }
    fn record_debug(&mut self, f: &Field, v: &dyn std::fmt::Debug) {
        self.push(f, JsonValue::Str(format!("{v:?}")));
    }
}

/// The structured fields recorded on a span, kept as an extension so the JSON
/// formatter can emit them (see [`SpanFieldsLayer`]).
struct SpanJsonFields(Vec<(String, JsonValue)>);

/// Stores each span's fields as typed values. Upstream's contextual logging
/// (`klog.ContextualLogger`, enabled by default in `options.go:apply`) carries
/// the key/values of the logger in the context (`logr.WithValues`) into every
/// record written through it; the tracing counterpart of that context is the
/// active span scope, which [`KubernetesJsonFormat`] reads.
pub struct SpanFieldsLayer;

impl<S> Layer<S> for SpanFieldsLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(
        &self,
        attrs: &tracing::span::Attributes<'_>,
        id: &tracing::span::Id,
        ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let mut v = JsonFields {
            keep_message: true,
            ..JsonFields::default()
        };
        attrs.record(&mut v);
        if let Some(span) = ctx.span(id) {
            span.extensions_mut().insert(SpanJsonFields(v.fields));
        }
    }

    fn on_record(
        &self,
        id: &tracing::span::Id,
        values: &tracing::span::Record<'_>,
        ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let mut v = JsonFields {
            keep_message: true,
            ..JsonFields::default()
        };
        values.record(&mut v);
        if let Some(span) = ctx.span(id) {
            let mut ext = span.extensions_mut();
            match ext.get_mut::<SpanJsonFields>() {
                Some(existing) => {
                    for (k, val) in v.fields {
                        // Span::record sets a declared field: replace, not append.
                        match existing.0.iter_mut().find(|(ek, _)| *ek == k) {
                            Some(slot) => slot.1 = val,
                            None => existing.0.push((k, val)),
                        }
                    }
                }
                None => ext.insert(SpanJsonFields(v.fields)),
            }
        }
    }
}

/// The `textlogger` value syntax of one key/value pair, with its leading space
/// (`serialize.Formatter.KVFormat` and `writeStringValue`,
/// `k8s.io/klog/v2/internal/serialize/keyvalues.go`): strings are quoted, a
/// multi-line string is shown indented between `<` and `>`, everything else
/// is JSON.
fn push_klog_kv(out: &mut String, key: &str, value: &JsonValue) {
    out.push(' ');
    out.push_str(key);
    out.push('=');
    match value {
        JsonValue::Str(s) if s.contains('\n') => {
            out.push_str("<\n");
            let mut lines = s.split_inclusive('\n').peekable();
            while let Some(line) = lines.next() {
                out.push('\t');
                out.push_str(line);
                if lines.peek().is_none() && !line.ends_with('\n') {
                    out.push('\n');
                }
            }
            out.push_str(" >");
        }
        JsonValue::Str(s) => out.push_str(&go_quote(s)),
        // `json.Encoder` cannot encode these; `formatAsJSON` prints the error.
        JsonValue::Float(f) if !f.is_finite() => {
            let name = if f.is_nan() {
                "NaN"
            } else if *f > 0.0 {
                "+Inf"
            } else {
                "-Inf"
            };
            let _ = write!(out, "\"<internal error: json: unsupported value: {name}>\"");
        }
        other => push_json_value(out, other),
    }
}

/// One record in klog's text format, as `--logging-format=text` produces it
/// (`component-base/logs/api/v1/text.go` -> `klog/textlogger`):
/// `Lmmdd hh:mm:ss.uuuuuu pid file:line] "msg" key="value"`.
///
/// The header is `buffer.FormatHeader` (klog internal/buffer/buffer.go),
/// which writes the process id in the thread id column and only the file's
/// base name. `context` holds the logger's `WithValues` pairs; a key repeated
/// in the call's own `fields` is dropped from it (`MergeAndFormatKVs`). On
/// error records an `err` field comes first, as `Logger.Error` writes it.
pub fn encode_klog_text(
    severity: char,
    time: chrono::NaiveDateTime,
    pid: u32,
    caller: Option<(&str, u32)>,
    msg: &str,
    context: &[(String, JsonValue)],
    fields: &[(String, JsonValue)],
) -> String {
    let (file, line) = match caller {
        Some((file, line)) => (file.rsplit('/').next().unwrap_or(file), line),
        None => ("???", 1),
    };
    let mut out = String::with_capacity(128);
    let _ = write!(
        out,
        "{severity}{}.{:06} {pid:>7} {file}:{line}] ",
        time.format("%m%d %H:%M:%S"),
        time.and_utc().timestamp_subsec_micros(),
    );
    out.push_str(&go_quote(msg));
    let is_err = |k: &str| severity == 'E' && k == "err";
    for (k, v) in fields.iter().filter(|(k, _)| is_err(k)) {
        push_klog_kv(&mut out, k, v);
    }
    for (k, v) in context {
        if !fields.iter().any(|(fk, _)| fk == k) {
            push_klog_kv(&mut out, k, v);
        }
    }
    for (k, v) in fields.iter().filter(|(k, _)| !is_err(k)) {
        push_klog_kv(&mut out, k, v);
    }
    out.push('\n');
    out
}

/// The fields of the active span scope, outermost first.
fn context_fields<S, N>(ctx: &FmtContext<'_, S, N>) -> Vec<(String, JsonValue)>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    let mut context = Vec::new();
    if let Some(scope) = ctx.event_scope() {
        for span in scope.from_root() {
            if let Some(f) = span.extensions().get::<SpanJsonFields>() {
                context.extend(f.0.iter().cloned());
            }
        }
    }
    context
}

/// An event's message, fields and caller. Records bridged from the `log` crate
/// carry their real call site in `log.*` fields, which are not key/values.
fn event_parts(event: &Event<'_>) -> (JsonFields, Option<(String, u32)>) {
    let mut v = JsonFields::default();
    event.record(&mut v);
    let meta = event.metadata();
    let mut file = meta.file().map(str::to_string);
    let mut line = meta.line().unwrap_or(0);
    for (k, value) in &v.fields {
        match (k.as_str(), value) {
            ("log.file", JsonValue::Str(f)) => file = Some(f.clone()),
            ("log.line", JsonValue::Uint(l)) => line = u32::try_from(*l).unwrap_or(0),
            _ => {}
        }
    }
    v.fields.retain(|(k, _)| !k.starts_with("log."));
    (v, file.map(|f| (f, line)))
}

/// The fmt-layer event formatter for `--logging-format=text`; see
/// [`encode_klog_text`].
pub struct KlogTextFormat;

impl<S, N> FormatEvent<S, N> for KlogTextFormat
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> std::fmt::Result {
        let (v, caller) = event_parts(event);
        // klog's severities: debug and trace are verbose Info records.
        let severity = match *event.metadata().level() {
            Level::ERROR => 'E',
            Level::WARN => 'W',
            _ => 'I',
        };
        let line = encode_klog_text(
            severity,
            chrono::Local::now().naive_local(),
            std::process::id(),
            caller.as_ref().map(|(f, l)| (f.as_str(), *l)),
            v.msg.as_deref().unwrap_or(""),
            &context_fields(ctx),
            &v.fields,
        );
        writer.write_str(&line)
    }
}

/// The fmt-layer event formatter for `--logging-format=json`; see
/// [`encode_kubernetes_json`].
pub struct KubernetesJsonFormat;

impl<S, N> FormatEvent<S, N> for KubernetesJsonFormat
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> std::fmt::Result {
        let (v, caller) = event_parts(event);
        let meta = event.metadata();
        // epochMillisTimeEncoder: float64 milliseconds since the epoch.
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        // Contextual values come before the per-call ones: zap pre-encodes
        // `With` fields (zapr `WithValues`) right after the message, outermost
        // first, and the call's own key/values (and "v") follow.
        let context = context_fields(ctx);
        let line = encode_kubernetes_json_with_context(
            nanos as f64 / 1e6,
            caller.as_ref().map(|(f, l)| (f.as_str(), *l)),
            v.msg.as_deref().unwrap_or(""),
            &context,
            json_verbosity(*meta.level()),
            &v.fields,
        );
        writer.write_str(&line)
    }
}

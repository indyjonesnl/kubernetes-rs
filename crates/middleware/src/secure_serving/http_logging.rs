//! `WithHTTPLogging`: one V(3) log line per request.
//!
//! Port of `staging/src/k8s.io/apiserver/pkg/server/httplog/httplog.go`
//! (release-1.35, `WithLogging` / `withLogging` / `respLogger` / `Log` /
//! `recordStatus` / `DefaultStacktracePred` / `StatusIsNot` / `LogOf` /
//! `Unlogged`) and of `WithHTTPLogging` at
//! `staging/src/k8s.io/apiserver/pkg/server/filters/wrap.go:62-64`.
//!
//! The middleware sits in the secure-serving handler chain between panic
//! recovery and cache control (`build_handler_chain_with_timeout`), matching
//! `BuildHandlerChain` (`pkg/server/filters/wrap.go:30-75`): panic recovery is
//! outermost, HTTP logging next.
//!
//! Deliberate deviations from upstream, none of which is in the
//! controller-manager / scheduler chain today:
//!
//! * The log line is emitted with `tracing::trace!` (the V(3) verbosity
//!   level), not `klog.V(3)`; the rendering of the key/value line is a
//!   simplified, single-line analogue rather than klog's exact format.
//! * No `responsewriter.WrapForHTTP1Or2` capture: axum hands the middleware a
//!   fully-constructed `Response`, so the status is read from it directly.
//!   There is no `hijacked` flag (this chain has no upgrades), and the
//!   `captureErrorOutput` behaviour (logging error body text on error
//!   statuses) is dropped; the stack is the diagnostic value.
//! * Panic / abort path: upstream's `defer rl.Log()` runs while a panic
//!   unwinds, before `WithPanicRecovery` catches it, logging `resp=0` (no
//!   status was recorded, so no stack either). The same holds here:
//!   [`PanicLogGuard`] emits that record from `Drop` when the inner service
//!   panics, and the panic then continues to the outer recovery layer. A
//!   dropped (cancelled) request future logs the same way, as a Go handler's
//!   deferred `Log` runs whenever the handler terminates. On this path there
//!   is no `Response`, so the record is only emitted as the log line, not
//!   attached as an [`HttpLogRecord`] response extension.
//! * `audit-ID` is read from the [`AuditID`] request extension (host apps
//!   may insert it); the api-server carries the audit ID via a task-local
//!   context that this crate cannot see, so nothing inserts it and the key is
//!   emitted as an empty string — like upstream for an unaudited request.
//!   The `srcIP` key is read from the [`SrcIP`] request extension for the same
//!   reason and defaults to empty.
//! * The `addedInfo` / `addedKeyValuePairs` enrichment and the
//!   `LogOf`/`Unlogged`/`AddInfof`/`AddKeyValue`/`SetStacktracePredicate`
//!   helpers are not ported (no filter in this chain consumes them).
//! * `request.ReceivedTimestampFrom` is not plumbed; latency is measured
//!   from the middleware entry, as upstream does without a receipt timestamp.
//! * `statusStack` is captured where the logging layer first observes the
//!   status, i.e. when `next.run` returns the response. Upstream captures it in
//!   `recordStatus` (`WriteHeader`/first `Write`), deep inside the handler, so
//!   its stack shows the code that produced the status. axum builds the
//!   response inside the handler and hands the finished value up the chain,
//!   so there is no status-write hook to capture from, and this stack shows the
//!   logging layer's own poll chain, not the handler's. This is a known,
//!   Rust-specific loss of diagnostic detail (the predicate, the status and
//!   the rendering are ported); a handler-side capture would need every
//!   response producer to record its stack.
//! * `StatusIsNot` is ported as a predicate type but the middleware always
//!   uses `DefaultStacktracePred`; `SetStacktracePredicate` is not ported.

use axum::extract::Request;
use axum::http::{header, Method};
use axum::middleware::Next;
use axum::response::Response;
use std::collections::HashSet;
use std::time::{Duration, Instant};

/// The request context's audit ID (`audit.AuditIDFrom(ctx)`, 64 chars max).
/// Nothing inserts it today; the api-server carries the audit ID in a
/// task-local context that this crate cannot read.
#[derive(Clone, Debug)]
pub struct AuditID(pub String);

/// The client address (`rl.req.RemoteAddr`) as a request extension. Nothing
/// inserts it today.
#[derive(Clone, Debug)]
pub struct SrcIP(pub String);

/// The marker upstream stores in the request context; a request carrying it
/// must not be wrapped twice.
#[derive(Clone, Debug)]
struct LoggingMarker;

/// The log line, before it is emitted. Pure and cloneable so the middleware can
/// attach it to the response as [`HttpLogRecord`] and tests can assert on it
/// without a tracing subscriber.
#[derive(Clone, Debug)]
pub struct HttpLogRecord {
    /// `metrics.NormalizedVerb` (`APPLY`/`WATCH`/`GET` conventions).
    pub verb: String,
    /// `req.RequestURI`: path + query.
    pub uri: String,
    /// `time.Since(startTime)`.
    pub latency: Duration,
    /// `req.UserAgent()`, captured at middleware entry.
    pub user_agent: String,
    /// `audit.GetAuditIDTruncated`.
    pub audit_id: String,
    /// `req.RemoteAddr`.
    pub src_ip: String,
    /// The response status; `0` when no status was recorded (a panic or an
    /// aborted request), as upstream's zero-valued `rl.status`.
    pub status: u16,
    /// `"\n" + runtime.Stack(false)` — set when the stacktrace predicate fires
    /// and TRACE logging is enabled (capturing is skipped otherwise).
    pub status_stack: Option<String>,
}

impl HttpLogRecord {
    /// The single-line log message: `verb=.. URI=.. latency=.. userAgent=..
    /// audit-ID=.. srcIP=.. resp=.. [statusStack=..]`.
    ///
    /// Multi-line in the stack, but collapsed to one line here (the upstream
    /// klog output renders the stack with embedded newlines; this keeps the
    /// line single-line so a tracing reader can split it on newlines safely).
    pub fn render(&self) -> String {
        let mut line = format!(
            "verb={} URI={} latency={:?} userAgent={} audit-ID={} srcIP={} resp={}",
            self.verb,
            self.uri,
            self.latency,
            self.user_agent,
            self.audit_id,
            self.src_ip,
            self.status
        );
        if let Some(stack) = &self.status_stack {
            line.push_str(" statusStack=");
            line.push_str(&stack.replace('\n', "\\n"));
        }
        line
    }
}

/// `runtime.Stack(false)` — the `statusStack` logged on an error status.
pub fn capture_stack() -> String {
    format!("\n{}", std::backtrace::Backtrace::force_capture())
}

/// The `statusStack` for a response status: captured only when the stacktrace
/// predicate fires AND the line will be emitted. Upstream skips all logging
/// work unless V(3) is enabled (`shouldLogRequest`, httplog.go:111); the
/// backtrace is the costly part, so it is not taken when TRACE is off.
pub fn status_stack(status: u16, trace_enabled: bool) -> Option<String> {
    (trace_enabled && default_stacktrace_pred(status)).then(capture_stack)
}

/// `DefaultStacktracePred`: log a stacktrace for any status < 200 or >= 500,
/// except 101 (`httplog.go`).
pub fn default_stacktrace_pred(status: u16) -> bool {
    !(200..500).contains(&status) && status != 101
}

/// `StatusIsNot`: a predicate that logs a stacktrace for any status *not* in
/// the given list (`httplog.go`).
pub struct StatusIsNot(HashSet<u16>);

impl StatusIsNot {
    pub fn new(statuses: &[u16]) -> Self {
        Self(statuses.iter().copied().collect())
    }

    /// The predicate's call.
    pub fn should_log(&self, status: u16) -> bool {
        !self.0.contains(&status)
    }
}

/// `metrics.NormalizedVerb` (`metrics.go:669-681`) for a request with no
/// RequestInfo in context, which is what the secure-serving chain has.
///
/// Without RequestInfo upstream skips the `strings.ToUpper` + `CanonicalVerb`
/// step, so the verb is the request method *as sent* (`HEAD` stays `HEAD`, a
/// lowercase custom method stays lowercase). Only `CleanVerb`
/// (`metrics.go:734-752`) applies: `getVerbIfWatch` (`:793-803`) turns a
/// request whose upper-cased method is `GET`/`LIST` and whose first `watch`
/// query value is not `0`/`false` (case-insensitive) into `WATCH`; the legacy
/// `WATCHLIST` and a `PATCH` with `Content-Type: application/apply-patch+yaml`
/// become `WATCH` and `APPLY`. Those last two comparisons are exact,
/// case-sensitive string matches, as in Go (`verb == MethodWatchList`,
/// `request.Header.Get("Content-Type") == string(types.ApplyPatchType)`).
pub fn normalized_verb(method: &Method, query: &str, content_type: &str) -> String {
    let verb = method.as_str();
    let mut reported = verb.to_string();
    if get_verb_if_watch(method, query) {
        reported = "WATCH".to_string();
    }
    // normalize the legacy WATCHLIST to WATCH
    if verb == "WATCHLIST" {
        reported = "WATCH".to_string();
    }
    if verb == "PATCH" && content_type == "application/apply-patch+yaml" {
        reported = "APPLY".to_string();
    }
    reported
}

/// `getVerbIfWatch` (`metrics.go:793-803`): the upper-cased method is `GET` or
/// `LIST` and the first `watch` value is not `0`/`false` (case-insensitive).
fn get_verb_if_watch(method: &Method, query: &str) -> bool {
    let upper = method.as_str().to_uppercase();
    if upper != "GET" && upper != "LIST" {
        return false;
    }
    match watch_query_value(query) {
        Some(value) => !matches!(value.to_lowercase().as_str(), "0" | "false"),
        None => false,
    }
}

/// The raw `watch` value from a query string, using `url::form_urlencoded`
/// so it matches `req.URL.Query()` semantics: percent-decoding, `+` as space,
/// and a bare `watch` key treated as an empty value.
fn watch_query_value(query: &str) -> Option<String> {
    url::form_urlencoded::parse(query.as_bytes())
        .find(|(k, _)| k == "watch")
        .map(|(_, v)| v.into_owned())
}

/// `audit.GetAuditIDTruncated`: 64 chars max (`pkg/audit/context.go`).
pub fn truncate_audit_id(audit_id: &str) -> String {
    if audit_id.len() <= 64 {
        return audit_id.to_string();
    }
    // Match `GetAuditIDTruncated`'s 64-byte limit, but never split a
    // multi-byte character: truncate at the largest char boundary <= 64.
    let mut end = 64;
    while !audit_id.is_char_boundary(end) {
        end -= 1;
    }
    audit_id[..end].to_string()
}

/// The request-side fields of a log line, captured at middleware entry.
struct RequestLog {
    verb: String,
    uri: String,
    user_agent: String,
    audit_id: String,
    src_ip: String,
    start: Instant,
}

impl RequestLog {
    fn into_record(self, status: u16, status_stack: Option<String>) -> HttpLogRecord {
        HttpLogRecord {
            verb: self.verb,
            uri: self.uri,
            latency: self.start.elapsed(),
            user_agent: self.user_agent,
            audit_id: self.audit_id,
            src_ip: self.src_ip,
            status,
            status_stack,
        }
    }
}

/// `defer rl.Log()` of upstream's `withLogging` (`httplog.go:130-136`): if the
/// inner service panics (or the request future is dropped) before a response
/// exists, `Drop` still emits the log line, with `resp=0` because no status was
/// recorded, and without a stack (`statusStack` is only set by `recordStatus`).
/// The panic keeps unwinding to `WithPanicRecovery`.
struct PanicLogGuard(Option<RequestLog>);

impl PanicLogGuard {
    /// The inner service returned a response: disarm and hand the fields back.
    fn disarm(mut self) -> RequestLog {
        self.0.take().expect("guard disarmed twice")
    }
}

impl Drop for PanicLogGuard {
    fn drop(&mut self) {
        if let Some(info) = self.0.take() {
            emit(&info.into_record(0, None));
        }
    }
}

/// `klog.V(3).InfoS("HTTP", ...)`.
fn emit(record: &HttpLogRecord) {
    tracing::trace!("HTTP {}", record.render());
}

/// The middleware: run the rest of the chain and emit one `HTTP` line.
///
/// On success the chain's response is returned with the [`HttpLogRecord`]
/// attached as a response extension. If the chain panics, [`PanicLogGuard`]
/// still emits the line (`resp=0`). A request that already carries the marker
/// panics — upstream panics with `multiple WithLogging calls!`.
pub async fn http_logging_middleware(req: Request, next: Next) -> Response {
    if req.extensions().get::<LoggingMarker>().is_some() {
        panic!("multiple WithLogging calls!");
    }
    let start = Instant::now();
    let raw_method = req.method().clone();
    let uri_string = req.uri().to_string();
    // `Uri::to_string` omits the fragment, matching `RequestURI` for our
    // router (no `#fragment`) and `uri.query()` is the exact upstream
    // `req.URL.Query()` input.
    let query = req.uri().query().map(str::to_string).unwrap_or_default();
    let user_agent = req
        .headers()
        .get(header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let content_type = req
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let audit_id = req
        .extensions()
        .get::<AuditID>()
        .map(|a| truncate_audit_id(&a.0))
        .unwrap_or_default();
    let src_ip = req
        .extensions()
        .get::<SrcIP>()
        .map(|s| s.0.clone())
        .unwrap_or_default();

    let guard = PanicLogGuard(Some(RequestLog {
        verb: normalized_verb(&raw_method, &query, &content_type),
        uri: uri_string,
        user_agent,
        audit_id,
        src_ip,
        start,
    }));

    let mut req = req;
    req.extensions_mut().insert(LoggingMarker);
    let resp = next.run(req).await;

    let info = guard.disarm();
    let status = resp.status().as_u16();
    let status_stack = status_stack(status, tracing::enabled!(tracing::Level::TRACE));
    let record = info.into_record(status, status_stack);
    emit(&record);

    let mut resp = resp;
    resp.extensions_mut().insert(record);
    resp
}

// The `HttpLogRecord` attached to every non-panicking response is readable
// from the response extensions — the host (and tests) can read the log line
// without a tracing subscriber.

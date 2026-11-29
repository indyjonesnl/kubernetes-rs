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
//! * No `runtime.Stack` capture on the panic path: a panicking handler unwinds
//!   through this middleware (its post-processing is skipped, mirroring the
//!   `defer rl.Log()` in upstream's `withLogging`), so panic recovery logs
//!   `apiserver panic'd` and the request log line is not emitted for panics.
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
//! * `StatusIsNot` and the stacktrace capture are logic-ports; the log line is
//!   read off the final `Response`, not off a status-recording writer, so the
//!   stacktrace predicate fires on the completed status (same practical
//!   result for this chain, which never pre-records a status).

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
    /// The response status (default 200 if nothing wrote one).
    pub status: u16,
    /// `"\n" + runtime.Stack(false)` — set when the stacktrace predicate fires.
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

/// `metrics.NormalizedVerb` for a request with no RequestInfo in context
/// (the secure-serving chain has none): `CanonicalVerb` with empty scope
/// (`GET`/`HEAD` → `GET`), then `CleanVerb` with `requestInfo == nil`:
/// `GET`/`LIST` with an effective `watch` query param → `WATCH`, legacy
/// `WATCHLIST` → `WATCH`, `PATCH` with `Content-Type: application/apply-patch+yaml`
/// → `APPLY` (`metrics.go:684-750,793-803`). The apply-patch comparison is an
/// exact string match, like upstream (`request.Header.Get("Content-Type") ==
/// string(types.ApplyPatchType)`).
pub fn normalized_verb(method: &Method, query: &str, content_type: &str) -> String {
    let raw = method.as_str().to_uppercase();
    // `getVerbIfWatch`: raw method is `GET` or `LIST` and `watch=` is not
    // "0"/"false" (case-insensitive).
    if raw == "GET" || raw == "LIST" {
        if let Some(value) = watch_query_value(query) {
            if !matches!(value.to_lowercase().as_str(), "0" | "false") {
                return "WATCH".to_string();
            }
        }
    }
    // `CanonicalVerb`, empty scope: `GET`/`HEAD` both → `GET`.
    let verb = match raw.as_str() {
        "GET" | "HEAD" => "GET".to_string(),
        _ => raw.clone(),
    };
    // `CleanVerb`: legacy `WATCHLIST` → `WATCH`; apply-patch `PATCH` → `APPLY`.
    if verb == "WATCHLIST" {
        return "WATCH".to_string();
    }
    if verb == "PATCH" && content_type == "application/apply-patch+yaml" {
        return "APPLY".to_string();
    }
    verb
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

/// The middleware: run the rest of the chain and emit one `HTTP` line.
///
/// On success the chain's response is returned with the [`HttpLogRecord`]
/// attached as a response extension. A request that already carries the
/// marker panics — upstream panics with `multiple WithLogging calls!`.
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

    let mut req = req;
    req.extensions_mut().insert(LoggingMarker);
    let resp = next.run(req).await;

    let latency = start.elapsed();
    let status = resp.status().as_u16();
    let status_stack = if default_stacktrace_pred(status) {
        Some(capture_stack())
    } else {
        None
    };
    let record = HttpLogRecord {
        verb: normalized_verb(&raw_method, &query, &content_type),
        uri: uri_string,
        latency,
        user_agent,
        audit_id,
        src_ip,
        status,
        status_stack,
    };
    tracing::trace!("HTTP {}", record.render());

    let mut resp = resp;
    resp.extensions_mut().insert(record);
    resp
}

// The `HttpLogRecord` attached to every non-panicking response is readable
// from the response extensions — the host (and tests) can read the log line
// without a tracing subscriber.

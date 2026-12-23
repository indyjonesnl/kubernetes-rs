//! The CORS filter (`--cors-allowed-origins`).
//!
//! Ported from `staging/src/k8s.io/apiserver/pkg/server/filters/cors.go`
//! (`WithCORS` :36, `isOriginAllowed`, `allowedOriginRegexps`,
//! `compileRegexps`), release-1.35. Flag wiring comes with the api-server
//! flags batch.
//!
//! Install with `axum::middleware::from_fn_with_state(cors, with_cors)`.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::middleware::Next;
use axum::response::Response;
use regex::Regex;

/// The default `Access-Control-Allow-Methods`.
pub const DEFAULT_ALLOWED_METHODS: &[&str] = &["POST", "GET", "OPTIONS", "PUT", "DELETE", "PATCH"];
/// The default `Access-Control-Allow-Headers`.
pub const DEFAULT_ALLOWED_HEADERS: &[&str] = &[
    "Content-Type",
    "Content-Length",
    "Accept-Encoding",
    "X-CSRF-Token",
    "Authorization",
    "X-Requested-With",
    "If-Modified-Since",
];
/// The default `Access-Control-Expose-Headers`.
pub const DEFAULT_EXPOSED_HEADERS: &[&str] = &["Date"];

/// The configured filter state of `WithCORS`.
#[derive(Debug)]
pub struct Cors {
    allowed_origin_patterns: Vec<Regex>,
    allow_methods: String,
    allow_headers: String,
    expose_headers: String,
    allow_credentials: String,
}

impl Cors {
    /// `WithCORS`'s set-up: `None` when `allowed_origin_patterns` is empty
    /// ("no CORS support is installed"). Pass `None` for the methods,
    /// headers or exposed headers to use the defaults. An invalid pattern is
    /// upstream's `klog.Fatalf("Invalid CORS allowed origin,
    /// --cors-allowed-origins flag was set to %v - %v")`, returned as `Err`.
    pub fn new(
        allowed_origin_patterns: &[String],
        allowed_methods: Option<&[String]>,
        allowed_headers: Option<&[String]>,
        exposed_headers: Option<&[String]>,
        allow_credentials: &str,
    ) -> Result<Option<Self>, String> {
        if allowed_origin_patterns.is_empty() {
            return Ok(None);
        }
        let res = compile_regexps(allowed_origin_patterns).map_err(|e| {
            format!(
                "Invalid CORS allowed origin, --cors-allowed-origins flag was set to {} - {}",
                allowed_origin_patterns.join(","),
                e
            )
        })?;
        let join = |custom: Option<&[String]>, default: &[&str]| match custom {
            Some(v) => v.join(", "),
            None => default.join(", "),
        };
        Ok(Some(Self {
            allowed_origin_patterns: res,
            allow_methods: join(allowed_methods, DEFAULT_ALLOWED_METHODS),
            allow_headers: join(allowed_headers, DEFAULT_ALLOWED_HEADERS),
            expose_headers: join(exposed_headers, DEFAULT_EXPOSED_HEADERS),
            allow_credentials: allow_credentials.to_string(),
        }))
    }

    /// `isOriginAllowed`: any pattern matching (unanchored) the Origin header
    /// value. An origin-list header (RFC 6454 section 7.2) is matched as one
    /// string.
    pub fn is_origin_allowed(&self, origin_header: &str) -> bool {
        self.allowed_origin_patterns
            .iter()
            .any(|re| re.is_match(origin_header))
    }
}

/// `validateCorsAllowedOriginList`
/// (`pkg/server/options/server_run_options.go:277`): every pattern must be
/// non-empty, compile, and pin to the start (`^` or `//`) and end (`$` or `:`)
/// of the host (CVE-2022-1996). Errors are aggregated like
/// `errors.NewAggregate` (`[a, b]`).
pub fn validate_cors_allowed_origin_list(list: &[String]) -> Result<(), String> {
    const HELP: &str = "an origin regular expression that matches the entire host, e.g. ^https://example\\.com(:|$)";
    let mut errs: Vec<String> = Vec::new();
    for re in list {
        if re.is_empty() {
            errs.push(format!(
                "empty value in --cors-allowed-origins, help: {HELP}"
            ));
            continue;
        }
        let r: Result<(), String> = (|| {
            Regex::new(re).map_err(|e| e.to_string())?;
            let pin_start = re.contains('^') || re.contains("//");
            let pin_end = re.contains('$') || re.contains(':');
            if !pin_start || !pin_end {
                return Err(
                    "regular expression does not pin to start/end of host in the origin header"
                        .to_string(),
                );
            }
            Ok(())
        })();
        if let Err(e) = r {
            errs.push(format!(
                "--cors-allowed-origins has an invalid regular expression: {e}, help: {HELP}"
            ));
        }
    }
    match errs.len() {
        0 => Ok(()),
        1 => Err(errs.remove(0)),
        _ => Err(format!("[{}]", errs.join(", "))),
    }
}

/// `compileRegexps`.
pub fn compile_regexps(patterns: &[String]) -> Result<Vec<Regex>, regex::Error> {
    patterns.iter().map(|p| Regex::new(p)).collect()
}

/// The headers `WithCORS` has set on the response before the handler runs
/// (`w.Header().Set`, cors.go:69-73), as a request extension.
///
/// Upstream has one header map that the filter and the handler share. Here the
/// handler builds its own: a header it sets there replaces the filter's, and
/// to delete or add to a filter header (`w.Header().Del`, `Add`) it first
/// takes them into that map with [`Self::move_into`], so that its operations
/// apply in the order it makes them.
#[derive(Clone, Debug, Default)]
pub struct CorsResponseHeaders(Arc<Mutex<HeaderMap>>);

impl CorsResponseHeaders {
    pub fn get(&self, name: &str) -> Option<HeaderValue> {
        self.lock().get(name).cloned()
    }

    /// Hands the filter's headers over to the handler's own response headers,
    /// keeping any the handler has already set. Afterwards that map is the
    /// only one: the filter adds nothing more. Call it before deleting from or
    /// appending to these headers.
    pub fn move_into(&self, headers: &mut HeaderMap) {
        for (name, value) in std::mem::take(&mut *self.lock()).iter() {
            if !headers.contains_key(name) {
                headers.insert(name, value.clone());
            }
        }
    }

    fn lock(&self) -> MutexGuard<'_, HeaderMap> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The handler `WithCORS` returns, as axum middleware.
pub async fn with_cors(State(cors): State<Arc<Cors>>, mut req: Request, next: Next) -> Response {
    let origin = match req
        .headers()
        .get("origin")
        .and_then(|v| v.to_str().ok())
        .filter(|o| !o.is_empty())
    {
        Some(o) => o.to_string(),
        None => return next.run(req).await,
    };
    if !cors.is_origin_allowed(&origin) {
        return next.run(req).await;
    }

    let pending = CorsResponseHeaders::default();
    for (name, value) in [
        ("access-control-allow-origin", &origin),
        ("access-control-allow-methods", &cors.allow_methods),
        ("access-control-allow-headers", &cors.allow_headers),
        ("access-control-expose-headers", &cors.expose_headers),
        ("access-control-allow-credentials", &cors.allow_credentials),
    ] {
        if let Ok(v) = HeaderValue::from_str(value) {
            pending.lock().insert(HeaderName::from_static(name), v);
        }
    }

    let mut resp = if req.method() == axum::http::Method::OPTIONS {
        // Stop here if it's a preflight OPTIONS request.
        let mut r = Response::new(axum::body::Body::empty());
        *r.status_mut() = StatusCode::NO_CONTENT;
        r
    } else {
        // Dispatch to the next handler.
        req.extensions_mut().insert(pending.clone());
        next.run(req).await
    };
    // What the handler did not take over itself.
    pending.move_into(resp.headers_mut());
    resp
}

#[cfg(test)]
mod validate_tests {
    use super::*;
    fn v(s: &[&str]) -> Result<(), String> {
        validate_cors_allowed_origin_list(&s.iter().map(|x| x.to_string()).collect::<Vec<_>>())
    }
    #[test]
    fn pins_required() {
        assert!(v(&["^https://a\\.io$"]).is_ok());
        assert!(v(&["//a\\.io(:|$)"]).is_ok());
        assert!(v(&["a\\.io"]).unwrap_err().contains("does not pin"));
        assert!(v(&["^a\\.io"]).unwrap_err().contains("does not pin"));
        assert!(v(&["a\\.io$"]).unwrap_err().contains("does not pin"));
        assert!(v(&[""]).unwrap_err().contains("empty value"));
        assert!(v(&["(unclosed"]).unwrap_err().contains("invalid regular"));
        assert!(v(&["x", ""]).unwrap_err().starts_with('['));
    }
}

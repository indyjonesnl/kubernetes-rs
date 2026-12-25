//! Runtime profiling (`/debug/pprof/`) and debug flags (`/debug/flags/v`).
//!
//! Port of `routes.Profiling` and `routes.DebugFlags`
//! (`staging/src/k8s.io/apiserver/pkg/server/routes/profiling.go:25-37` and
//! `flags.go:43-98`), installed by a component when profiling is enabled:
//! `serveMetrics` (`cmd/kube-proxy/app/server.go:475-479`) and
//! `NewBaseHandler` (`staging/src/k8s.io/controller-manager/app/serve.go`),
//! the kube-apiserver's `installAPI` and `DebugSocket`
//! (`staging/src/k8s.io/apiserver/pkg/server/routes/debugsocket.go:46-68`),
//! `newEndpointsHandler` (`cmd/kube-scheduler/app/server.go:380-385`).
//! All routes are `UnlistedHandle`/`UnlistedHandlePrefix`, so they never appear
//! in the statusz `Paths` line.
//!
//! Deviations (no Go runtime), mirroring the kubelet port
//! (`kubelet/src/server_debug.rs`):
//! * `pprof.Index` only lists the profiles this build serves (`cmdline`,
//!   `symbol`).
//! * `profile`/`trace`/`heap`/`goroutine`/... are Go-runtime profiles with no
//!   Rust equivalent, so they stay 501/404.

use axum::body::Bytes;
use axum::http::{header, HeaderValue, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use axum::Router;
use kubernetes_rs_validation_base::field::go_quote_bytes;
use std::sync::Arc;

/// `/debug/pprof/` subtree base (profiling.go:30-38).
pub const PPROF_BASE_PATH: &str = "/debug/pprof/";
/// The one debug flag served (`routes.DebugFlags{}.Install(mux, "v", ...)`).
pub const DEBUG_FLAG_PATH: &str = "/debug/flags/v";

/// `StringFlagSetterFunc` (flags.go:109-135): setter for a string flag.
pub type StringFlagSetter = Arc<dyn Fn(&[u8]) -> Result<String, String> + Send + Sync>;

/// `strconv.ParseUint(val, 10, 32)` including its error message strings
/// (`logs.go:190-194`).
pub fn parse_uint32<V: AsRef<[u8]> + ?Sized>(val: &V) -> Result<u32, String> {
    let val = val.as_ref();
    let syntax = || {
        format!(
            "strconv.ParseUint: parsing {}: invalid syntax",
            go_quote_bytes(val)
        )
    };
    if val.is_empty() || !val.iter().all(u8::is_ascii_digit) {
        return Err(syntax());
    }
    // All ASCII digits, so the conversion cannot fail.
    let digits = std::str::from_utf8(val).map_err(|_| syntax())?;
    digits.parse::<u32>().map_err(|_| {
        format!(
            "strconv.ParseUint: parsing {}: value out of range",
            go_quote_bytes(val)
        )
    })
}

/// `logs.GlogSetter` (`component-base/logs/logs.go:187-208`): parse the body,
/// apply it to the tracing filter, and report the change.
pub fn glog_setter<V: AsRef<[u8]> + ?Sized>(val: &V) -> Result<String, String> {
    let v = parse_uint32(val)?;
    crate::tracing::set_verbosity(v).map_err(|e| e.to_string())?;
    Ok(format!(
        "successfully set klog.logging.verbosity to {}",
        String::from_utf8_lossy(val.as_ref())
    ))
}

/// `writePlainText` (flags.go:137-142): `Content-Type: text/plain` + nosniff,
/// `fmt.Fprintln` so the body ends with a newline.
fn write_plain_text(status: StatusCode, text: &str) -> Response {
    let mut resp = (status, format!("{text}\n")).into_response();
    let h = resp.headers_mut();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static("text/plain"));
    h.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    resp
}

/// `routes.StringFlagPutHandler` (flags.go:112-134): PUT sets the flag, other
/// methods are 406, and a setter failure is 400 with the error text.
async fn string_flag_put(setter: StringFlagSetter, method: Method, body: Bytes) -> Response {
    if method != Method::PUT {
        return write_plain_text(StatusCode::NOT_ACCEPTABLE, "unsupported http method");
    }
    // `string(body)` keeps the raw bytes (flags.go:120).
    match setter(&body) {
        Ok(response) => write_plain_text(StatusCode::OK, &response),
        Err(e) => write_plain_text(StatusCode::BAD_REQUEST, &e),
    }
}

/// The pprof index: only the profiles this build serves (profiling.go:26-37).
fn nosniff(mut resp: Response) -> Response {
    resp.headers_mut().insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    resp
}

/// `DebugFlags.Index` (flags.go:65-76): the registered-flags listing.
/// The single flag is "v" (flags.go:54), always registered by
/// `Install`, so the listing is a single `<tr>v<br>` row. The HTML shell is
/// byte-identical to flags.go:77-94; the row is `HTMLEscapeString` of the flag
/// name, which for "v" is unchanged.
async fn flags_index_response() -> Response {
    let body = "<html>\n<head>\n<title>/debug/flags/</title>\n</head>\n<body>\n/debug/flags/<br>\n<br>\nflags:<br>\n<table>\n<tr>v<br>\n</table>\n<br>\nfull flags configurable<br>\n</body>\n</html>\n";
    nosniff(([(header::CONTENT_TYPE, "text/html; charset=utf-8")], body).into_response())
}

/// `pprof.Index`-equivalent (profiling.go:26-37) for the single `cmdline`/
/// `symbol` pair this build can serve. The redirect to `/debug/pprof/` is
/// installed separately as the bare `/debug/pprof` route.
const PPROF_INDEX: &str = "<html>\n<head>\n<title>/debug/pprof/</title>\n</head>\n<body>\n\
/debug/pprof/<br>\n<br>\nTypes of profiles available:\n<table>\n\
<tr><td><a href=\"cmdline\">cmdline</a></td></tr>\n\
<tr><td><a href=\"symbol\">symbol</a></td></tr>\n\
</table>\n</body>\n</html>\n";

/// `pprof.Index` (and the `UnlistedHandlePrefix("/debug/pprof/", pprof.Index)`
/// catch-all): dispatch on the path under `PPROF_BASE_PATH`.
async fn handle_pprof_endpoint(uri: Uri) -> Response {
    let name = uri.path().strip_prefix(PPROF_BASE_PATH).unwrap_or("");
    match name {
        // `pprof.Cmdline`: NUL-joined os.Args.
        "cmdline" => nosniff(
            (
                [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
                std::env::args().collect::<Vec<_>>().join("\0"),
            )
                .into_response(),
        ),
        // `pprof.Symbol` (net/http/pprof/pprof.go:196-240): always answers
        // `num_symbols: 1` for any method, then one `0x<pc> <name>` line per
        // program counter `runtime.FuncForPC` resolves. A Rust binary has no
        // Go func table, so no program counter resolves and none are listed.
        "symbol" => nosniff(
            (
                [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
                "num_symbols: 1\n",
            )
                .into_response(),
        ),
        // `pprof.Profile`/`pprof.Trace`: the Go runtime is not available.
        "profile" | "trace" => nosniff(
            (
                StatusCode::NOT_IMPLEMENTED,
                format!("{name} profiling is not available in this build\n"),
            )
                .into_response(),
        ),
        // `pprof.Index`: the listing, or "Unknown profile" for any other name.
        "" => nosniff(
            (
                [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
                PPROF_INDEX,
            )
                .into_response(),
        ),
        _ => nosniff((StatusCode::NOT_FOUND, "Unknown profile\n").into_response()),
    }
}

/// `routes.Profiling{}.Install` + `routes.DebugFlags{}.Install(mux, "v", ...)`.
/// Callers install them only when `enableProfiling` is true; when
/// false, all `/debug/*` paths answer 404 like upstream.
pub fn install_debug_handlers<S>(router: Router<S>, setter: StringFlagSetter) -> Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    let sub_tree = format!("{PPROF_BASE_PATH}*subpath");
    router
        // profiling.go:30: 302 redirect "/debug/pprof" -> "/debug/pprof/".
        .route(
            "/debug/pprof",
            any(|method: Method| async move {
                // `http.Redirect` (net/http/server.go:2408-2425): GET and HEAD
                // carry `Content-Type: text/html; charset=utf-8`; only GET
                // carries the body `<a href="...">Found</a>.\n` + Fprintln's `\n`.
                let mut resp = if method == Method::GET {
                    (
                        StatusCode::FOUND,
                        "<a href=\"/debug/pprof/\">Found</a>.\n\n",
                    )
                        .into_response()
                } else {
                    StatusCode::FOUND.into_response()
                };
                let h = resp.headers_mut();
                h.insert(header::LOCATION, HeaderValue::from_static(PPROF_BASE_PATH));
                if method == Method::GET || method == Method::HEAD {
                    h.insert(
                        header::CONTENT_TYPE,
                        HeaderValue::from_static("text/html; charset=utf-8"),
                    );
                }
                resp
            }),
        )
        .route(PPROF_BASE_PATH, any(handle_pprof_endpoint))
        .route(&sub_tree, any(handle_pprof_endpoint))
        // flags.go:46-52: index on "/debug/flags" and everything under it.
        .route("/debug/flags", any(flags_index_response))
        .route("/debug/flags/", any(flags_index_response))
        .route("/debug/flags/*rest", any(flags_index_response))
        .route(
            DEBUG_FLAG_PATH,
            any(move |method: Method, body: Bytes| string_flag_put(setter.clone(), method, body)),
        )
}

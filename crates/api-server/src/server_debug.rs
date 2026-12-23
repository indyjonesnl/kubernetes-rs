//! `/debug/pprof/` and `/debug/flags/` for the kube-apiserver.
//!
//! Ported from:
//! * `staging/src/k8s.io/apiserver/pkg/server/routes/profiling.go` (`Profiling`) and
//!   `.../routes/flags.go` (`DebugFlags`), installed by `installAPI`
//!   (`staging/src/k8s.io/apiserver/pkg/server/config.go:1103-1112`) on
//!   `NonGoRestfulMux` whenever `c.EnableProfiling` is set -- behind the full
//!   authentication and authorization chain (config.go:995, :1025-1082).
//! * `staging/src/k8s.io/apiserver/pkg/server/config.go:440` -- `EnableProfiling`
//!   defaults to `true`; `EnableContentionProfiling` has no default (`false`).
//! * `component-base/logs/logs.go:189-208` (`logs.GlogSetter`) for the `v` flag.
//!
//! The routes are installed on the same router as `/statusz` and `/flagz`
//! (`zpages.rs`), i.e. before the auth layers, so they are authenticated and
//! authorized like every other non-resource path. When `--profiling=false`,
//! no routes are installed at all (upstream registers nothing), so the
//! requests fall through to the 404 fallback.
//!
//! Deviations (Go-runtime features with no Rust counterpart, flagged here):
//! * `net/http/pprof` serves CPU/heap/goroutine/... profiles. This module
//!   serves the parts that are process-level rather than runtime-level
//!   (`cmdline`, `symbol`, the index); `profile` and `trace` answer 501.
//! * `EnableContentionProfiling` calls `goruntime.SetBlockProfileRate(1)`
//!   (config.go:1108-1110); there is no block profile in Rust, so it is
//!   logged and otherwise inert.
//! * klog verbosity maps onto the `tracing` filter, see
//!   `kubernetes_rs_common::tracing::verbosity_directive`.

use axum::body::Bytes;
use axum::http::{header, HeaderValue, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use axum::Router;
use kubernetes_rs_validation::field::go_quote_bytes;
use std::sync::Arc;

/// `pprofBasePath` (routes/profiling.go:26).
pub const PPROF_BASE_PATH: &str = "/debug/pprof/";
/// `debugFlagPath` (routes/flags.go:33, `path.Join("/debug/flags", flag)`).
pub const DEBUG_FLAG_PATH: &str = "/debug/flags/v";

/// `StringFlagSetterFunc` (`routes/flags.go:114`): Ok(response) or Err(message).
pub type StringFlagSetter = Arc<dyn Fn(&[u8]) -> Result<String, String> + Send + Sync>;

/// `writePlainText` (`routes/flags.go:137-142`).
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

/// `logs.GlogSetter` (`component-base/logs/logs.go:189-208`): parse the body
/// with `strconv.ParseUint(val, 10, 32)`, apply it, report it.
pub fn glog_setter<V: AsRef<[u8]> + ?Sized>(val: &V) -> Result<String, String> {
    let v = parse_uint32(val)?;
    kubernetes_rs_common::tracing::set_verbosity(v).map_err(|e| e.to_string())?;
    Ok(format!(
        "successfully set klog.logging.verbosity to {}",
        String::from_utf8_lossy(val.as_ref())
    ))
}

/// `strconv.ParseUint(val, 10, 32)` including its error strings.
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

/// `StringFlagPutHandler` (`routes/flags.go:112-134`).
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

/// `DebugFlags.Index` (`routes/flags.go:43-67`): an HTML page listing the
/// registered flags, escaped per flag. Only the `v` flag exists here.
const FLAGS_INDEX: &str = "<html>\n<head>\n<title>/debug/flags/</title>\n</head>\n<body>\n/debug/flags/<br>\n<br>\nflags:<br>\n<table>\n<tr>v<br>\n</table>\n<br>\nfull flags configurable<br>\n</body>\n</html>\n";

async fn flags_index() -> Response {
    let mut resp = (
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        FLAGS_INDEX,
    )
        .into_response();
    resp.headers_mut().insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    resp
}

/// `routes.DebugFlags{}.Install` (`routes/flags.go:28-36`). Only the `v`
/// flag is registered upstream for the kube-apiserver; the index page lists
/// the registered flags.
pub fn install_flags_handler<S>(router: Router<S>, setter: StringFlagSetter) -> Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    router
        .route("/debug/flags", any(flags_index))
        .route("/debug/flags/", any(flags_index))
        .route(
            DEBUG_FLAG_PATH,
            any(move |method: Method, body: Bytes| string_flag_put(setter.clone(), method, body)),
        )
}

const PPROF_INDEX: &str = "<html>\n<head>\n<title>/debug/pprof/</title>\n</head>\n<body>\n\
/debug/pprof/<br>\n<br>\nTypes of profiles available:\n<table>\n\
<tr><td><a href=\"cmdline\">cmdline</a></td></tr>\n\
<tr><td><a href=\"symbol\">symbol</a></td></tr>\n\
</table>\n</body>\n</html>\n";

/// `handlePprofEndpoint` (server.go:712-726; routes/profiling.go:26-38):
/// dispatch on the path under `pprofBasePath`; anything else falls through
/// to the index.
async fn handle_pprof_endpoint(uri: Uri) -> Response {
    // Upstream registers these with `UnlistedHandleFunc` / `UnlistedHandlePrefix`
    // on the path-recorder mux (routes/profiling.go:28-33), which dispatches on
    // path alone: every HTTP method reaches the pprof handler (pprof.Symbol
    // reads its addresses from the POST body or the query).
    let name = uri.path().strip_prefix(PPROF_BASE_PATH).unwrap_or("");
    match name {
        // pprof.Cmdline: NUL-joined os.Args.
        "cmdline" => nosniff(
            (
                [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
                std::env::args().collect::<Vec<_>>().join("\0"),
            )
                .into_response(),
        ),
        // pprof.Symbol (net/http/pprof): `num_symbols: N` then one
        // `<pc> <name>` line per resolvable address from the query (GET) or
        // body (POST). No Go function table exists here, so N is 0 and no
        // address resolves; GET and POST both answer.
        "symbol" => nosniff(
            (
                [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
                "num_symbols: 0\n",
            )
                .into_response(),
        ),
        "profile" | "trace" => (
            StatusCode::NOT_IMPLEMENTED,
            format!("{name} profiling is not available in this build\n"),
        )
            .into_response(),
        // pprof.Index: the listing, or `Unknown profile` for any other name.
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

fn nosniff(mut resp: Response) -> Response {
    resp.headers_mut().insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    resp
}

/// `redirectTo` (routes/profiling.go:42-46): 302 to the trailing-slash form.
async fn redirect_to_slash() -> Response {
    (StatusCode::FOUND, [(header::LOCATION, PPROF_BASE_PATH)]).into_response()
}

/// `routes.Profiling{}.Install` (routes/profiling.go:26-38) plus the
/// `routes.DebugFlags{}.Install` (routes/flags.go:28-36) registration that
/// `installAPI` does together (config.go:1103-1112). When `enable_profiling`
/// is false, no routes are installed (upstream registers nothing; requests
/// fall through to the 404 handler).
pub fn install_profiling_handler<S>(
    router: Router<S>,
    enable_profiling_handler: bool,
    enable_contention_profiling: bool,
    setter: StringFlagSetter,
) -> Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    if !enable_profiling_handler {
        return router;
    }
    if enable_contention_profiling {
        // `goruntime.SetBlockProfileRate(1)` (config.go:1108-1110).
        tracing::warn!(
            "enableContentionProfiling is set but block/mutex profiling is not available in this build"
        );
    }
    let subtree = format!("{PPROF_BASE_PATH}*subpath");
    let router = router
        .route("/debug/pprof", any(redirect_to_slash))
        .route(PPROF_BASE_PATH, any(handle_pprof_endpoint))
        .route(&subtree, any(handle_pprof_endpoint));
    install_flags_handler(router, setter)
}

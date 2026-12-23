//! `--debug-socket-path`: an unprotected unix-domain socket serving the
//! `/debug/pprof` and `/debug/flags` routes.
//!
//! Ported from `routes/debugsocket.go` (`DebugSocket`):
//! * `NewDebugSocket` (debugsocket.go:38-44) — the mux and the path.
//! * `InstallProfiling` (debugsocket.go:46-54) — the same `/debug/pprof`
//!   routes as the main router (`routes.Profiling`), installed unconditionally:
//!   the socket ignores the `--profiling` flag (installAPI, config.go:1111-1116).
//! * `InstallDebugFlag` (debugsocket.go:56-68) — `/debug/flags` and
//!   `/debug/flags/v` (the `v` flag, `logs.GlogSetter`).
//! * `RunWithContext` (debugsocket.go:75-92) — removes the stale path (ignoring
//!   not-exist), binds a unix listener, serves until the context is cancelled,
//!   then closes the server and removes the socket.
//!
//! There is no authentication or authorization on the socket. Upstream serves
//! it over `net/http`; the Rust equivalent is a `tokio::net::UnixListener` and
//! an `axum` router served per accepted stream.
//!
//! The routes duplicate (rather than share) the `/debug/pprof` and
//! `/debug/flags` logic of `server_debug.rs` (PR #4761, merged); upstream shares
//! one implementation. Deduplication is tracked in issue #5348, together with
//! the Go-runtime pprof profiles (#5306), which `server_debug.rs` also lacks.

use anyhow::{Context, Result};
use axum::body::Bytes;
use axum::http::{header, HeaderValue, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use axum::Router;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use hyper_util::service::TowerToHyperService;
use kubernetes_rs_middleware::lifecycle::LifecycleSignal;
use kubernetes_rs_validation_base::field::go_quote_bytes;
use std::sync::Arc;

/// `pprofBasePath` (routes/profiling.go:26).
pub const PPROF_BASE_PATH: &str = "/debug/pprof/";
/// `debugFlagPath` (routes/flags.go:33, `path.Join("/debug/flags", flag)`).
pub const DEBUG_FLAG_PATH: &str = "/debug/flags/v";

/// `StringFlagSetterFunc` (routes/flags.go:114): Ok(response) or Err(message).
pub type StringFlagSetter = Arc<dyn Fn(&[u8]) -> Result<String, String> + Send + Sync>;

/// `writePlainText` (routes/flags.go:137-142).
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

/// `strconv.ParseUint(val, 10, 32)` including its error strings. Go's
/// `ParseUint` takes no sign (`$GOROOT/src/strconv/atoi.go:70-72`: "A sign
/// prefix is not permitted."), so `+4` is `invalid syntax`, exactly as here.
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

/// `StringFlagPutHandler` (routes/flags.go:112-134).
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

/// `DebugFlags.Index` (routes/flags.go:43-67): an HTML page listing the
/// registered flags, escaped per flag. Only the `v` flag exists here. The
/// upstream literals are multi-line raw strings, i.e. real newlines
/// (`indexTmpl`, flags.go:67-93), which is what this const holds.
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

const PPROF_INDEX: &str = "<html>\n<head>\n<title>/debug/pprof/</title>\n</head>\n<body>\n\
/debug/pprof/<br>\n<br>\nTypes of profiles available:\n<table>\n\
<tr><td><a href=\"cmdline\">cmdline</a></td></tr>\n\
<tr><td><a href=\"symbol\">symbol</a></td></tr>\n\
</table>\n</body>\n</html>\n";

fn nosniff(mut resp: Response) -> Response {
    resp.headers_mut().insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    resp
}

/// `handlePprofEndpoint` (server.go:712-726): dispatch on the path under
/// `PPROF_BASE_PATH`; anything else falls through to the index.
async fn handle_pprof_endpoint(uri: Uri) -> Response {
    // No method gate: upstream mounts `pprof.Index/Cmdline/Profile/Symbol/
    // Trace` with `http.HandlerFunc` on a ServeMux (debugsocket.go /
    // profiling.go), which dispatches every method; `Symbol` explicitly serves
    // GET (PCs in the query) and POST (PCs in the body).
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
        // pprof.Symbol: `num_symbols: 0` -- no symbol table is exposed.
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

/// `redirectTo` (routes/profiling.go:42-46): 302 to the trailing-slash form.
async fn redirect_to_slash() -> Response {
    (StatusCode::FOUND, [(header::LOCATION, PPROF_BASE_PATH)]).into_response()
}

/// The router served on the socket: the same `/debug/pprof` and `/debug/flags`
/// routes as the main router, installed unconditionally -- the socket ignores
/// the `--profiling` flag (installAPI, config.go:1111-1116).
///
/// `contention_profiling` mirrors `goruntime.SetBlockProfileRate(1)`
/// (config.go:1108-1110): logged and otherwise inert (no block profile in Rust).
///
/// Tests can install the same routes with a different flag setter via
/// [`install_routes`] (production always uses [`glog_setter`]).
pub fn build_debug_socket_router(contention_profiling: bool) -> Router {
    install_routes(
        Router::new(),
        std::sync::Arc::new(glog_setter),
        contention_profiling,
    )
}

/// Register the socket routes on `router`, replacing the flag setter.
pub fn install_routes(
    router: Router,
    setter: StringFlagSetter,
    contention_profiling: bool,
) -> Router {
    if contention_profiling {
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
    router
        .route("/debug/flags", any(flags_index))
        .route("/debug/flags/", any(flags_index))
        // `c.UnlistedHandlePrefix("/debug/flags/", f.Index)` (flags.go:43-44):
        // every path below `/debug/flags/` that is not a registered flag
        // (`/debug/flags/v`, matched first) serves the index.
        .route("/debug/flags/*rest", any(flags_index))
        .route(
            DEBUG_FLAG_PATH,
            any(move |method: Method, body: Bytes| string_flag_put(setter.clone(), method, body)),
        )
}

/// Go's `os.Remove` (`/usr/local/go/src/os/file_unix.go` `Remove`): `unlink`,
/// then `rmdir`, so an empty directory at the path is removed too. When both
/// fail the `rmdir` error is the real one unless it is `ENOTDIR` (the path is a
/// file or a bad path), in which case the `unlink` error is reported.
fn os_remove(path: &str) -> std::io::Result<()> {
    const ENOTDIR: i32 = 20;
    let unlink_err = match std::fs::remove_file(path) {
        Ok(()) => return Ok(()),
        Err(e) => e,
    };
    match std::fs::remove_dir(path) {
        Ok(()) => Ok(()),
        Err(rmdir_err) => {
            // `if e1 != syscall.ENOTDIR { e = e1 }`, e1 being the rmdir error.
            if rmdir_err.raw_os_error() != Some(ENOTDIR) {
                Err(rmdir_err)
            } else {
                Err(unlink_err)
            }
        }
    }
}

/// `DebugSocket::RunWithContext` (debugsocket.go:75-92). Serves until `stop`
/// (the `ctx`) is signaled, then closes the server as `srv.Close()` does: the
/// listener and every connection, and the socket file with the listener
/// (`net.UnixListener.Close` unlinks what `net.Listen` created). An
/// unrecoverable setup error (removing a stale path that is not a socket, or
/// failing to bind) is returned.
pub async fn run_debug_socket(path: &str, app: Router, stop: LifecycleSignal) -> Result<()> {
    if let Err(e) = os_remove(path) {
        if e.kind() != std::io::ErrorKind::NotFound {
            return Err(anyhow::anyhow!("failed to remove ({path}): {e}"));
        }
    }
    let listener =
        tokio::net::UnixListener::bind(path).with_context(|| format!("listen error ({path})"))?;
    // Dropping the set aborts the connections still open.
    let mut connections = tokio::task::JoinSet::new();
    loop {
        let accepted = tokio::select! {
            () = stop.signaled() => break,
            Some(_) = connections.join_next() => continue,
            accepted = listener.accept() => accepted,
        };
        let (stream, _) = match accepted {
            Ok(conn) => conn,
            Err(e) => {
                tracing::warn!("debug socket accept failed: {e}");
                // A transient accept failure (e.g. too many clients) should not
                // kill the socket; keep serving.
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                continue;
            }
        };
        let app = app.clone();
        connections.spawn(async move {
            let service = TowerToHyperService::new(app);
            let io = TokioIo::new(stream);
            let builder = auto::Builder::new(TokioExecutor::new());
            if let Err(e) = builder.serve_connection(io, service).await {
                // The client connected and went away without a request -- as
                // with axum's own serve loop, this is not a server fault.
                tracing::debug!("debug socket connection closed: {e}");
            }
        });
    }
    drop(listener);
    if let Err(e) = os_remove(path) {
        if e.kind() != std::io::ErrorKind::NotFound {
            tracing::warn!("debug socket: failed to remove ({path}): {e}");
        }
    }
    Ok(())
}

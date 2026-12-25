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
//! The routes are `kubernetes_rs_common::debug_routes`, shared with the main
//! router, as upstream shares `routes.Profiling` / `routes.DebugFlags`.

use anyhow::{Context, Result};
use axum::Router;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use hyper_util::service::TowerToHyperService;
use kubernetes_rs_common::debug_routes::install_debug_handlers;
pub use kubernetes_rs_common::debug_routes::{
    glog_setter, parse_uint32, StringFlagSetter, DEBUG_FLAG_PATH, PPROF_BASE_PATH,
};
use kubernetes_rs_middleware::lifecycle::LifecycleSignal;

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
    install_debug_handlers(router, setter)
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

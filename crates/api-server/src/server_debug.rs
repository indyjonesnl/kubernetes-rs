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

use axum::Router;
use kubernetes_rs_common::debug_routes::install_debug_handlers;
pub use kubernetes_rs_common::debug_routes::{
    glog_setter, parse_uint32, StringFlagSetter, DEBUG_FLAG_PATH, PPROF_BASE_PATH,
};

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
    install_debug_handlers(router, setter)
}

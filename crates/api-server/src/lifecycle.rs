//! The graceful-termination filters of `DefaultBuildHandlerChain`
//! (`staging/src/k8s.io/apiserver/pkg/server/config.go:1072-1077`,
//! release-1.35) wired to the process-wide lifecycle state:
//!
//! * `WithWaitGroup(handler, c.LongRunningFunc, c.NonLongRunningRequestWaitGroup)`
//! * `if c.ShutdownWatchTerminationGracePeriod > 0 { WithWatchTerminationDuringShutdown(handler, c.lifecycleSignals, c.WatchRequestWaitGroup) }`
//! * `if c.ShutdownSendRetryAfter { WithRetryAfter(handler, c.lifecycleSignals.NotAcceptingNewRequest.Signaled()) }`
//!
//! The two conditional filters are gated by [`configure`] (defaults are the
//! upstream ones: `ShutdownSendRetryAfter=false`,
//! `ShutdownWatchTerminationGracePeriod=0`, config.go:473); a disabled filter
//! is a pure pass-through, i.e. absent from the chain.
//!
//! The filters themselves are ported in `kubernetes_rs_middleware`
//! (`secure_serving::server_filters`). `c.lifecycleSignals`,
//! `NonLongRunningRequestWaitGroup` (a `SafeWaitGroup`) and `WatchRequestWaitGroup`
//! (a `RateLimitedSafeWaitGroup`, config.go:194,431) are created in
//! `NewConfig` upstream; here they live in one [`ApiServerLifecycle`] value
//! ([`lifecycle`]) shared by the router and the shutdown sequence.
//! Until the shutdown sequence signals them the filters pass every request
//! through (only the wait-group count is maintained).
//!
//! DEVIATION: `RequestInfo` comes from [`request_meta`] (same source the
//! request-timeout filter uses), not from the request context.

use crate::apiserver_request_metrics::request_meta;
use crate::flow_control_filter::is_long_running;
use axum::extract::Request;
use axum::middleware::Next;
use axum::response::Response;
use kubernetes_rs_middleware::lifecycle::{
    http_server_shutdown_timeout, LifecycleSignal, LifecycleSignals, ShutdownHooks,
    ShutdownSequence,
};
use kubernetes_rs_middleware::ratelimited_waitgroup::{
    watch_drain_limiter_factory, RateLimitedSafeWaitGroup,
};
use kubernetes_rs_middleware::secure_serving::server_filters::{
    with_retry_after, with_wait_group, with_watch_termination_during_shutdown, LongRunningCheck,
    RequestInfoFn, RequestInfoView, RetryAfterState, SafeWaitGroup, ServerShutdownSignal,
    WaitGroupState, WatchTerminationState,
};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

/// `lifecycleSignals` plus the two request wait groups of `Config`.
pub struct ApiServerLifecycle {
    pub signals: LifecycleSignals,
    /// `NonLongRunningRequestWaitGroup`.
    pub non_long_running_requests: Arc<SafeWaitGroup>,
    /// `WatchRequestWaitGroup`.
    pub watch_requests: Arc<RateLimitedSafeWaitGroup>,
    /// `Config.ShutdownSendRetryAfter` (default false).
    shutdown_send_retry_after: AtomicBool,
    /// `Config.ShutdownWatchTerminationGracePeriod` in ns, as Go's Duration (default 0).
    watch_termination_grace_period_ns: AtomicU64,
    /// Whether any `MuxAndDiscoveryCompleteSignals` are registered (see
    /// [`track_mux_and_discovery`]).
    mux_and_discovery_tracked: AtomicBool,
}

/// `apirequest.ServerShutdownSignal` over `lifecycleSignals.ShuttingDown()`.
struct ShuttingDown(LifecycleSignal);

impl ServerShutdownSignal for ShuttingDown {
    fn shutting_down(&self) -> Option<LifecycleSignal> {
        Some(self.0.clone())
    }
}

static LIFECYCLE: OnceLock<ApiServerLifecycle> = OnceLock::new();

/// The process-wide lifecycle state (created on first use, as `NewConfig`).
pub fn lifecycle() -> &'static ApiServerLifecycle {
    LIFECYCLE.get_or_init(ApiServerLifecycle::new)
}

fn request_info_fn() -> RequestInfoFn {
    Arc::new(|req: &Request| {
        let m = request_meta(req);
        Some(RequestInfoView {
            verb: m.verb,
            is_resource_request: m.is_resource_request,
            subresource: m.subresource,
            path: m.path,
        })
    })
}

/// `c.LongRunningFunc` (see [`is_long_running`]).
fn long_running_fn() -> LongRunningCheck {
    Arc::new(|_req: &Request, info: &RequestInfoView| {
        is_long_running(
            &info.verb,
            info.is_resource_request,
            &info.subresource,
            &info.path,
        )
    })
}

impl ApiServerLifecycle {
    fn new() -> Self {
        Self {
            signals: LifecycleSignals::new(),
            non_long_running_requests: Arc::new(SafeWaitGroup::new()),
            watch_requests: Arc::new(RateLimitedSafeWaitGroup::new()),
            shutdown_send_retry_after: AtomicBool::new(false),
            watch_termination_grace_period_ns: AtomicU64::new(0),
            mux_and_discovery_tracked: AtomicBool::new(false),
        }
    }

    /// `Config.ShutdownSendRetryAfter`.
    pub fn send_retry_after(&self) -> bool {
        self.shutdown_send_retry_after.load(Ordering::Relaxed)
    }

    /// `Config.ShutdownWatchTerminationGracePeriod > 0`
    /// (`DefaultBuildHandlerChain`, config.go:1072).
    pub fn watch_termination_enabled(&self) -> bool {
        self.watch_termination_grace_period_ns
            .load(Ordering::Relaxed)
            > 0
    }

    fn configure(&self, send_retry_after: bool, watch_termination_grace_period: Duration) {
        self.shutdown_send_retry_after
            .store(send_retry_after, Ordering::Relaxed);
        self.watch_termination_grace_period_ns.store(
            watch_termination_grace_period
                .as_nanos()
                .min(u64::MAX as u128) as u64,
            Ordering::Relaxed,
        );
    }

    /// `WithRetryAfter(handler, c.lifecycleSignals.NotAcceptingNewRequest.Signaled())`
    /// (config.go:1081): fires only once the shutdown delay has elapsed AND
    /// the pre-shutdown hooks finished (lifecycle_signals.go; see
    /// `ShutdownSequence::run`).
    fn retry_after_state(&self) -> RetryAfterState {
        RetryAfterState {
            shutdown_delay_duration_elapsed: Some(self.signals.not_accepting_new_request.clone()),
        }
    }

    fn watch_termination_state(&self) -> WatchTerminationState {
        WatchTerminationState {
            request_info: request_info_fn(),
            termination: Arc::new(ShuttingDown(self.signals.shutting_down().clone())),
            wg: self.watch_requests.clone(),
        }
    }

    fn wait_group_state(&self) -> WaitGroupState {
        WaitGroupState {
            request_info: request_info_fn(),
            long_running: long_running_fn(),
            wg: self.non_long_running_requests.clone(),
        }
    }
}

/// Set `Config.ShutdownSendRetryAfter` and
/// `Config.ShutdownWatchTerminationGracePeriod`; call before `build_router`.
/// Defaults (never called) are upstream's: `false` / `0`.
pub fn configure(send_retry_after: bool, watch_termination_grace_period: Duration) {
    lifecycle().configure(send_retry_after, watch_termination_grace_period);
}

/// The request-context value `WithMuxAndDiscoveryComplete` stores under
/// `muxAndDiscoveryIncompleteKey`: the request arrived before all known HTTP
/// paths were installed.
#[derive(Clone, Copy, Debug)]
pub struct MuxAndDiscoveryIncomplete;

/// `NoMuxAndDiscoveryIncompleteKey`.
pub fn no_mux_and_discovery_incomplete_key(req: &Request) -> bool {
    req.extensions()
        .get::<MuxAndDiscoveryIncomplete>()
        .is_none()
}

/// `WithMuxAndDiscoveryComplete` (endpoints/filters/mux_discovery_complete.go:
/// 47-55): mark a request made before `MuxAndDiscoveryComplete` was signaled,
/// so the not-found handler answers 503 rather than 404. Upstream skips the
/// marking when the signal channel is nil; here that is "no signals registered"
/// (a router that is not run by [`watch_mux_and_discovery_complete`], i.e.
/// every router built by tests).
pub async fn mux_and_discovery_complete_middleware(mut req: Request, next: Next) -> Response {
    let l = lifecycle();
    if l.mux_and_discovery_tracked.load(Ordering::SeqCst)
        && !l.signals.mux_and_discovery_complete.is_signaled()
    {
        req.extensions_mut().insert(MuxAndDiscoveryIncomplete);
    }
    next.run(req).await
}

/// `notfoundhandler.Handler.ServeHTTP` (util/notfoundhandler/not_found_handler.go:
/// 47-69): for a request that no handler served and that was made before the
/// paths were installed, a 503 `ServiceUnavailable` Status with
/// `retryAfterSeconds: 5` (and the `Retry-After` header `ErrorNegotiated`
/// derives from it); `None` means "answer the 404 as usual".
pub fn not_found_handler_unavailable(incomplete: bool) -> Option<Response> {
    if !incomplete {
        return None;
    }
    let body = serde_json::json!({
        "kind": "Status", "apiVersion": "v1", "metadata": {},
        "status": "Failure",
        "message": "the request has been made before all known HTTP paths have been installed, please try again",
        "reason": "ServiceUnavailable",
        "details": {"retryAfterSeconds": 5},
        "code": 503
    });
    let mut resp = Response::new(axum::body::Body::from(body.to_string()));
    *resp.status_mut() = axum::http::StatusCode::SERVICE_UNAVAILABLE;
    let h = resp.headers_mut();
    h.insert(
        axum::http::header::CONTENT_TYPE,
        axum::http::HeaderValue::from_static("application/json"),
    );
    h.insert(
        axum::http::header::RETRY_AFTER,
        axum::http::HeaderValue::from_static("5"),
    );
    Some(resp)
}

/// The signals `RegisterMuxAndDiscoveryCompleteSignal` is called with:
/// `CRDInformerHasNotSynced` (apiextensions-apiserver/pkg/apiserver/
/// apiserver.go:136, closed by the `crd-informer-synced` post-start hook) and
/// `APIServiceRegistrationControllerInitiated` (kube-aggregator apiserver.go:231,
/// closed once `apiservice-registration-controller` has installed all known
/// APIServices). A signal whose hook is not registered is not waited for.
pub const MUX_AND_DISCOVERY_SIGNAL_HOOKS: [&str; 2] = [
    crate::bootstrap::CRD_INFORMER_SYNCED_HOOK,
    crate::apiservice_registration::APISERVICE_REGISTRATION_HOOK,
];

/// Whether every registered signal in `hooks` has fired (`registry.check`
/// is `Ok` once the hook finished).
fn mux_signals_complete(registry: &crate::post_start_hooks::PostStartHooks) -> bool {
    MUX_AND_DISCOVERY_SIGNAL_HOOKS
        .iter()
        .all(|h| registry.check(h).is_none_or(|r| r.is_ok()))
}

/// The goroutine of `RunWithContext` (genericapiserver.go:541-556): once every
/// registered signal has fired, signal `MuxAndDiscoveryComplete`; give up when
/// `stop` fires. Also starts the protection: requests are marked as
/// incomplete until then.
pub fn watch_mux_and_discovery_complete(stop: LifecycleSignal) {
    let l = lifecycle();
    l.mux_and_discovery_tracked.store(true, Ordering::SeqCst);
    tokio::spawn(async move {
        let complete = &lifecycle().signals.mux_and_discovery_complete;
        loop {
            if mux_signals_complete(crate::post_start_hooks::global()) {
                complete.signal();
                tracing::debug!(
                    "{} has all endpoints registered and discovery information is complete",
                    complete.name()
                );
                return;
            }
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_millis(100)) => {}
                _ = stop.signaled() => return,
            }
        }
    });
}

/// The shutdown-related `Config` fields consumed by `RunWithContext`.
#[derive(Clone, Debug)]
pub struct ShutdownConfig {
    /// `ShutdownDelayDuration`.
    pub delay_duration: Duration,
    /// `ShutdownSendRetryAfter`.
    pub send_retry_after: bool,
    /// `ShutdownWatchTerminationGracePeriod`.
    pub watch_termination_grace_period: Duration,
    /// `ShutdownTimeout` (= `RequestTimeout`, config.go:823).
    pub timeout: Duration,
}

impl ShutdownConfig {
    /// From the `--shutdown-*` flags (nanosecond Go durations; negative values
    /// are rejected by validation, and clamp to zero here).
    pub fn from_flags(
        delay_ns: i64,
        send_retry_after: bool,
        watch_grace_ns: i64,
        timeout: Duration,
    ) -> Self {
        let d = |ns: i64| Duration::from_nanos(u64::try_from(ns).unwrap_or(0));
        Self {
            delay_duration: d(delay_ns),
            send_retry_after,
            watch_termination_grace_period: d(watch_grace_ns),
            timeout,
        }
    }

    /// The timeout handed to the HTTP server's graceful shutdown
    /// (genericapiserver.go:582-590).
    pub fn http_server_shutdown_timeout(&self) -> Duration {
        http_server_shutdown_timeout(self.send_retry_after, self.timeout)
    }
}

impl ApiServerLifecycle {
    /// The `[graceful-termination]` goroutines of `RunWithContext`
    /// (genericapiserver.go:525-700), run once `stop` is signaled; resolves
    /// when `InFlightRequestsDrained` is signaled.
    ///
    /// Returns the `stopHTTPServer` signal (to stop the HTTP server on) and
    /// the future of the sequence. `listener_stopped` must be signaled by the
    /// caller once the HTTP server stopped listening.
    ///
    /// There are no pre-shutdown hooks in this server, so
    /// `PreShutdownHooksStopped` is signaled as soon as `stop` is.
    pub fn graceful_termination(
        &self,
        cfg: &ShutdownConfig,
        stop: LifecycleSignal,
        listener_stopped: LifecycleSignal,
    ) -> (
        LifecycleSignal,
        impl std::future::Future<Output = ()> + Send + 'static,
    ) {
        let seq = ShutdownSequence::new(
            self.signals.clone(),
            cfg.delay_duration,
            cfg.send_retry_after,
        );
        let stop_http = seq.stop_http_server.clone();
        let requests = self.non_long_running_requests.clone();
        let watches = self.watch_requests.clone();
        let grace = cfg.watch_termination_grace_period;
        let hooks = ShutdownHooks::<()> {
            run_pre_shutdown_hooks: Box::pin(async { Ok(()) }),
            non_long_running_requests_drained: Box::pin(async move { requests.wait().await }),
            active_watches_drained: Box::pin(async move {
                if grace.is_zero() {
                    tracing::debug!(
                        "[graceful-termination] not going to wait for active watch request(s) to drain"
                    );
                    return;
                }
                // genericapiserver.go:677-694
                let out = watches.wait(watch_drain_limiter_factory(grace)).await;
                tracing::debug!(
                    "[graceful-termination] active watch request(s) have drained: duration={:?} activeWatchesBefore={} activeWatchesAfter={} error={:?}",
                    grace, out.active_before, out.active_after, out.err
                );
            }),
            listener_stopped: Box::pin(async move { listener_stopped.signaled().await }),
        };
        let fut = async move {
            let _ = seq.run(stop, hooks).await;
        };
        (stop_http, fut)
    }
}

/// Run `fut` until `signal` fires; `None` when the signal ended it.
pub async fn until_signaled<F: std::future::Future>(
    signal: LifecycleSignal,
    fut: F,
) -> Option<F::Output> {
    tokio::select! {
        _ = signal.signaled() => None,
        out = fut => Some(out),
    }
}

/// The `case <-s.ServerShuttingDownCh: return` of `WatchServer.HandleHTTP`
/// (endpoints/handlers/watch.go:278-288, the channel is
/// `ServerShutdownSignalFrom(ctx).ShuttingDown()` set up at watch.go:155-158):
/// once the server stops accepting requests (`NotAcceptingNewRequest`) every
/// active watch ends immediately, without a final bookmark. The
/// `WithWatchTerminationDuringShutdown` filter keeps the watch wait group
/// counted until the response body is dropped.
///
/// Only active when `WithWatchTerminationDuringShutdown` is installed
/// (`ShutdownWatchTerminationGracePeriod > 0`, config.go:1072-1074): that
/// filter is what attaches `ServerShutdownSignal` to a watch request
/// (filters/watch_termination.go:53-56), so with the default grace period 0
/// `ServerShuttingDownCh` is nil upstream and nothing ends the watch here.
///
/// DEVIATION: the process-wide signal is read directly instead of through the
/// request context's `ServerShutdownSignalExt` (they are the same signal).
pub async fn until_server_shutting_down<F: std::future::Future>(fut: F) -> Option<F::Output> {
    until_server_shutting_down_in(lifecycle(), fut).await
}

async fn until_server_shutting_down_in<F: std::future::Future>(
    l: &ApiServerLifecycle,
    fut: F,
) -> Option<F::Output> {
    if !l.watch_termination_enabled() {
        return Some(fut.await);
    }
    until_signaled(l.signals.shutting_down().clone(), fut).await
}

/// `WithRetryAfter`, installed only when `ShutdownSendRetryAfter`.
pub async fn retry_after_middleware(req: Request, next: Next) -> Response {
    retry_after_with(lifecycle(), req, next).await
}

async fn retry_after_with(l: &ApiServerLifecycle, req: Request, next: Next) -> Response {
    if !l.send_retry_after() {
        return next.run(req).await;
    }
    with_retry_after(l.retry_after_state(), req, next).await
}

/// `WithWatchTerminationDuringShutdown`, installed only when
/// `ShutdownWatchTerminationGracePeriod > 0`.
pub async fn watch_termination_middleware(req: Request, next: Next) -> Response {
    watch_termination_with(lifecycle(), req, next).await
}

async fn watch_termination_with(l: &ApiServerLifecycle, req: Request, next: Next) -> Response {
    if !l.watch_termination_enabled() {
        return next.run(req).await;
    }
    with_watch_termination_during_shutdown(l.watch_termination_state(), req, next).await
}

/// `WithWaitGroup`.
pub async fn wait_group_middleware(req: Request, next: Next) -> Response {
    with_wait_group(lifecycle().wait_group_state(), req, next).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::StatusCode;
    use axum::middleware::from_fn;
    use axum::routing::get;
    use axum::Router;
    use kubernetes_rs_middleware::ratelimited_waitgroup::watch_drain_limiter_factory;
    use tower::ServiceExt;

    /// The three filters in `DefaultBuildHandlerChain` order over a private
    /// lifecycle (the process-wide one must not be signaled by a test).
    fn app(l: &'static ApiServerLifecycle) -> Router {
        Router::new()
            .route("/api/v1/pods", get(|| async { "ok" }))
            .route("/readyz", get(|| async { "ready" }))
            .layer(from_fn(move |r, n| {
                with_wait_group(l.wait_group_state(), r, n)
            }))
            .layer(from_fn(move |r, n| watch_termination_with(l, r, n)))
            .layer(from_fn(move |r, n| retry_after_with(l, r, n)))
    }

    /// A private lifecycle with the two gates set.
    fn leaked(retry_after: bool, grace: Duration) -> &'static ApiServerLifecycle {
        let l: &'static ApiServerLifecycle = Box::leak(Box::new(ApiServerLifecycle::new()));
        l.configure(retry_after, grace);
        l
    }

    fn req(uri: &str) -> axum::http::Request<Body> {
        axum::http::Request::builder()
            .uri(uri)
            .body(Body::empty())
            .unwrap()
    }

    /// `TestWithRetryAfter` / `TestWaitGroup`: nothing changes until the
    /// signals fire; then 429 + `Retry-After: 5` + `Connection: close`, and
    /// the health paths stay exempt.
    #[tokio::test]
    async fn filters_are_inert_until_signaled_then_reject() {
        let l = leaked(true, Duration::from_secs(1));
        let resp = app(l).oneshot(req("/api/v1/pods")).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        l.signals.not_accepting_new_request.signal();
        let resp = app(l).oneshot(req("/api/v1/pods")).await.unwrap();
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(resp.headers()["retry-after"], "5");
        assert_eq!(resp.headers()["connection"], "close");
        let resp = app(l).oneshot(req("/readyz")).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    /// Once the non-long-running wait group is waiting a new request is a 503
    /// with `Retry-After: 1` (waitgroup.go:92-99); a watch is not counted
    /// in it but in the watch group.
    #[tokio::test]
    async fn wait_group_rejects_after_wait_and_counts_watches_separately() {
        let l = leaked(true, Duration::from_secs(1));
        let resp = app(l)
            .oneshot(req("/api/v1/pods?watch=true"))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        // Drain: the body is dropped, so the watch is done.
        drop(resp);
        l.non_long_running_requests.wait().await;
        let resp = app(l).oneshot(req("/api/v1/pods")).await.unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(resp.headers()["retry-after"], "1");
        // Exempt path still served.
        let resp = app(l).oneshot(req("/readyz")).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    /// A watch is refused once the watch group waits, with the same 503.
    #[tokio::test]
    async fn watch_termination_refuses_watches_after_wait() {
        let l = leaked(true, Duration::from_secs(1));
        l.watch_requests
            .wait(watch_drain_limiter_factory(Duration::from_secs(1)))
            .await;
        let resp = app(l)
            .oneshot(req("/api/v1/pods?watch=true"))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    /// Upstream arms WithRetryAfter on `NotAcceptingNewRequest` (config.go:1081):
    /// the shutdown delay elapsing alone (pre-shutdown hooks still running)
    /// must not produce a 429.
    #[tokio::test]
    async fn retry_after_waits_for_not_accepting_new_request() {
        let l = leaked(true, Duration::from_secs(1));
        l.signals.shutdown_initiated.signal();
        l.signals.after_shutdown_delay_duration.signal();
        let resp = app(l).oneshot(req("/api/v1/pods")).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        l.signals.not_accepting_new_request.signal();
        let resp = app(l).oneshot(req("/api/v1/pods")).await.unwrap();
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
    }

    /// Defaults match upstream (config.go:473, ShutdownSendRetryAfter false);
    /// `configure` flips the gates, and a positive grace period is required.
    #[test]
    fn gates_default_off_and_follow_configure() {
        let l = ApiServerLifecycle::new();
        assert!(!l.send_retry_after());
        assert!(!l.watch_termination_enabled());
        l.configure(true, Duration::ZERO);
        assert!(l.send_retry_after());
        assert!(!l.watch_termination_enabled());
        l.configure(false, Duration::from_secs(1));
        assert!(!l.send_retry_after());
        assert!(l.watch_termination_enabled());
    }

    /// `ShutdownWatchTerminationGracePeriod > 0` has nanosecond precision
    /// (Go `time.Duration`): 1ns and 500us enable the filter, 0 does not.
    #[test]
    fn sub_millisecond_grace_period_enables_watch_termination() {
        let l = ApiServerLifecycle::new();
        l.configure(false, Duration::from_nanos(1));
        assert!(l.watch_termination_enabled());
        l.configure(false, Duration::from_micros(500));
        assert!(l.watch_termination_enabled());
        l.configure(false, Duration::ZERO);
        assert!(!l.watch_termination_enabled());
    }

    /// Upstream installs WithRetryAfter only with `ShutdownSendRetryAfter`:
    /// without it a signaled NotAcceptingNewRequest does not produce a 429.
    #[tokio::test]
    async fn retry_after_absent_without_shutdown_send_retry_after() {
        let l = leaked(false, Duration::from_secs(1));
        l.signals.not_accepting_new_request.signal();
        let resp = app(l).oneshot(req("/api/v1/pods")).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    /// Upstream installs WithWatchTerminationDuringShutdown only with a
    /// positive grace period: with 0 a watch is neither refused after the
    /// watch group waits nor tracked in it; with a positive one it is.
    #[tokio::test]
    async fn watch_termination_absent_with_zero_grace_period() {
        let l = leaked(true, Duration::ZERO);
        l.watch_requests
            .wait(watch_drain_limiter_factory(Duration::from_secs(1)))
            .await;
        let resp = app(l)
            .oneshot(req("/api/v1/pods?watch=true"))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let l = leaked(true, Duration::from_secs(1));
        l.watch_requests
            .wait(watch_drain_limiter_factory(Duration::from_secs(1)))
            .await;
        let resp = app(l)
            .oneshot(req("/api/v1/pods?watch=true"))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    /// `RunWithContext` ordering with the real wait groups: after the stop
    /// signal the delay elapses, the HTTP server is told to stop at
    /// `NotAcceptingNewRequest`, and `InFlightRequestsDrained` waits for the
    /// in-flight request; afterwards the wait group refuses new requests.
    #[tokio::test]
    async fn graceful_termination_drains_in_flight_requests() {
        let l: &'static ApiServerLifecycle = Box::leak(Box::new(ApiServerLifecycle::new()));
        let cfg = ShutdownConfig::from_flags(10_000_000, false, 0, Duration::from_secs(60));
        assert_eq!(cfg.http_server_shutdown_timeout(), Duration::from_secs(60));
        let stop = LifecycleSignal::new("stop");
        let listener = LifecycleSignal::new("listener");
        let (stop_http, run) = l.graceful_termination(&cfg, stop.clone(), listener.clone());
        let task = tokio::spawn(run);

        // An in-flight request, held open.
        let guard_resp = app(l).oneshot(req("/api/v1/pods")).await.unwrap();
        stop.signal();
        stop_http.signaled().await;
        assert!(l.signals.shutdown_initiated.is_signaled());
        assert!(l.signals.after_shutdown_delay_duration.is_signaled());
        assert!(l.signals.not_accepting_new_request.is_signaled());
        assert!(!l.signals.in_flight_requests_drained.is_signaled());

        drop(guard_resp);
        listener.signal();
        task.await.unwrap();
        assert!(l.signals.in_flight_requests_drained.is_signaled());
        assert!(l.signals.http_server_stopped_listening.is_signaled());
        // `ShutdownSendRetryAfter` is off (no 429 filter): the wait group
        // refuses with 503 (waitgroup.go:92-99).
        let resp = app(l).oneshot(req("/api/v1/pods")).await.unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    /// `ShutdownSendRetryAfter` keeps the listener until drained and uses a 2s timeout.
    #[test]
    fn send_retry_after_uses_two_second_http_timeout() {
        let cfg = ShutdownConfig::from_flags(0, true, 0, Duration::from_secs(60));
        assert_eq!(cfg.http_server_shutdown_timeout(), Duration::from_secs(2));
    }

    /// A watch loop is ended by the shutting-down signal, and runs to its end otherwise.
    #[tokio::test]
    async fn watch_loop_ends_when_the_server_is_shutting_down() {
        let signal = LifecycleSignal::new("ShuttingDown");
        assert_eq!(until_signaled(signal.clone(), async { 7 }).await, Some(7));
        let s2 = signal.clone();
        let ended =
            tokio::spawn(async move { until_signaled(s2, std::future::pending::<()>()).await });
        tokio::task::yield_now().await;
        assert!(!ended.is_finished());
        signal.signal();
        assert_eq!(ended.await.unwrap(), None);
    }

    /// grace > 0: an active watch ends on shutdown; grace == 0: it is not ended.
    #[tokio::test]
    async fn watch_ends_on_shutdown_only_with_a_grace_period() {
        let l = leaked(false, Duration::ZERO);
        l.signals.shutting_down().signal();
        let r = tokio::time::timeout(
            Duration::from_millis(50),
            until_server_shutting_down_in(l, std::future::pending::<()>()),
        )
        .await;
        assert!(r.is_err(), "watch must not be ended with grace period 0");
        assert_eq!(until_server_shutting_down_in(l, async { 3 }).await, Some(3));

        let l = leaked(false, Duration::from_secs(1));
        l.signals.shutting_down().signal();
        assert_eq!(
            until_server_shutting_down_in(l, std::future::pending::<()>()).await,
            None
        );
    }

    /// `TestWithMuxAndDiscoveryCompleteProtection` (mux_discovery_complete_test.go):
    /// no marker when untracked or complete, marker when tracked and not yet complete.
    #[tokio::test]
    async fn mux_and_discovery_complete_marks_early_requests() {
        use std::sync::atomic::AtomicBool;
        // The global state is shared by every test in this binary, so the
        // marker logic is exercised through the same predicate on a local value.
        let tracked = AtomicBool::new(false);
        let signal = LifecycleSignal::new("MuxAndDiscoveryComplete");
        let marks = |tracked: &AtomicBool, signal: &LifecycleSignal| {
            tracked.load(Ordering::SeqCst) && !signal.is_signaled()
        };
        assert!(!marks(&tracked, &signal), "no signals registered: no key");
        tracked.store(true, Ordering::SeqCst);
        assert!(marks(&tracked, &signal), "signal not ready: key set");
        signal.signal();
        assert!(!marks(&tracked, &signal), "signal ready: no key");

        let plain = Request::new(Body::empty());
        assert!(no_mux_and_discovery_incomplete_key(&plain));
        let mut marked = Request::new(Body::empty());
        marked.extensions_mut().insert(MuxAndDiscoveryIncomplete);
        assert!(!no_mux_and_discovery_incomplete_key(&marked));
    }

    /// `notfoundhandler` 503 vs 404.
    #[tokio::test]
    async fn not_found_handler_is_503_only_before_installation() {
        assert!(not_found_handler_unavailable(false).is_none());
        let resp = not_found_handler_unavailable(true).unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(resp.headers()["retry-after"], "5");
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["reason"], "ServiceUnavailable");
        assert_eq!(v["details"]["retryAfterSeconds"], 5);
    }

    /// `MuxAndDiscoveryComplete` waits for every registered hook signal.
    #[test]
    fn mux_signals_complete_waits_for_registered_hooks() {
        use crate::post_start_hooks::PostStartHooks;
        let r = PostStartHooks::new();
        assert!(
            mux_signals_complete(&r),
            "nothing registered: nothing to wait for"
        );
        let crd = r.register(crate::bootstrap::CRD_INFORMER_SYNCED_HOOK);
        let agg = r.register(crate::apiservice_registration::APISERVICE_REGISTRATION_HOOK);
        assert!(!mux_signals_complete(&r));
        crd.store(true, Ordering::SeqCst);
        assert!(!mux_signals_complete(&r));
        agg.store(true, Ordering::SeqCst);
        assert!(mux_signals_complete(&r));
    }
}

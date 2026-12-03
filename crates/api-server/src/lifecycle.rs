//! The graceful-termination filters of `DefaultBuildHandlerChain`
//! (`staging/src/k8s.io/apiserver/pkg/server/config.go:1072-1077`,
//! release-1.35) wired to the process-wide lifecycle state:
//!
//! * `WithRetryAfter(handler, c.lifecycleSignals.AfterShutdownDelayDuration.Signaled())`
//! * `WithWatchTerminationDuringShutdown(handler, c.lifecycleSignals, c.WatchRequestWaitGroup)`
//! * `WithWaitGroup(handler, c.LongRunningFunc, c.NonLongRunningRequestWaitGroup)`
//!
//! The filters themselves are ported in `kubernetes_rs_middleware`
//! (`secure_serving::server_filters`). `c.lifecycleSignals`,
//! `NonLongRunningRequestWaitGroup` and `WatchRequestWaitGroup` are created in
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
use kubernetes_rs_middleware::secure_serving::server_filters::{
    with_retry_after, with_wait_group, with_watch_termination_during_shutdown, LongRunningCheck,
    RequestInfoFn, RequestInfoView, RetryAfterState, SafeWaitGroup, ServerShutdownSignal,
    WaitGroupState, WatchTerminationState,
};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

/// `lifecycleSignals` plus the two request wait groups of `Config`.
pub struct ApiServerLifecycle {
    pub signals: LifecycleSignals,
    /// `NonLongRunningRequestWaitGroup`.
    pub non_long_running_requests: Arc<SafeWaitGroup>,
    /// `WatchRequestWaitGroup`.
    pub watch_requests: Arc<SafeWaitGroup>,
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
            watch_requests: Arc::new(SafeWaitGroup::new()),
        }
    }

    fn retry_after_state(&self) -> RetryAfterState {
        RetryAfterState {
            shutdown_delay_duration_elapsed: Some(
                self.signals.after_shutdown_delay_duration.clone(),
            ),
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
    ///
    /// DEVIATION: the active-watch drain waits for `WatchRequestWaitGroup`
    /// for at most the grace period, without upstream's rate-limited wait
    /// and its before/after counts in the log.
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
                let _ = tokio::time::timeout(grace, watches.wait()).await;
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
/// DEVIATION: the process-wide signal is read directly instead of through the
/// request context's `ServerShutdownSignalExt` (they are the same signal).
pub async fn until_server_shutting_down<F: std::future::Future>(fut: F) -> Option<F::Output> {
    until_signaled(lifecycle().signals.shutting_down().clone(), fut).await
}

/// `WithRetryAfter`.
pub async fn retry_after_middleware(req: Request, next: Next) -> Response {
    with_retry_after(lifecycle().retry_after_state(), req, next).await
}

/// `WithWatchTerminationDuringShutdown`.
pub async fn watch_termination_middleware(req: Request, next: Next) -> Response {
    with_watch_termination_during_shutdown(lifecycle().watch_termination_state(), req, next).await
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
            .layer(from_fn(move |r, n| {
                with_watch_termination_during_shutdown(l.watch_termination_state(), r, n)
            }))
            .layer(from_fn(move |r, n| {
                with_retry_after(l.retry_after_state(), r, n)
            }))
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
        let l: &'static ApiServerLifecycle = Box::leak(Box::new(ApiServerLifecycle::new()));
        let resp = app(l).oneshot(req("/api/v1/pods")).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        l.signals.after_shutdown_delay_duration.signal();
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
        let l: &'static ApiServerLifecycle = Box::leak(Box::new(ApiServerLifecycle::new()));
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
        let l: &'static ApiServerLifecycle = Box::leak(Box::new(ApiServerLifecycle::new()));
        l.watch_requests.wait().await;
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
        let resp = app(l).oneshot(req("/api/v1/pods")).await.unwrap();
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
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
}

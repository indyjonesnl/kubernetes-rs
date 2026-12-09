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
use kubernetes_rs_middleware::lifecycle::{LifecycleSignal, LifecycleSignals};
use kubernetes_rs_middleware::ratelimited_waitgroup::RateLimitedSafeWaitGroup;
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
}

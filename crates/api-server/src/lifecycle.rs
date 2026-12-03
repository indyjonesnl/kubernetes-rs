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
use kubernetes_rs_middleware::lifecycle::{LifecycleSignal, LifecycleSignals};
use kubernetes_rs_middleware::secure_serving::server_filters::{
    with_retry_after, with_wait_group, with_watch_termination_during_shutdown, LongRunningCheck,
    RequestInfoFn, RequestInfoView, RetryAfterState, SafeWaitGroup, ServerShutdownSignal,
    WaitGroupState, WatchTerminationState,
};
use std::sync::{Arc, OnceLock};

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
}

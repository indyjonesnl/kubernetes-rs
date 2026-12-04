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
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

/// `lifecycleSignals` plus the two request wait groups of `Config`.
pub struct ApiServerLifecycle {
    pub signals: LifecycleSignals,
    /// `NonLongRunningRequestWaitGroup`.
    pub non_long_running_requests: Arc<SafeWaitGroup>,
    /// `WatchRequestWaitGroup`.
    pub watch_requests: Arc<SafeWaitGroup>,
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
            watch_requests: Arc::new(SafeWaitGroup::new()),
            mux_and_discovery_tracked: AtomicBool::new(false),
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

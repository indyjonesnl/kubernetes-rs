//! `WithRequestDeadline` and `WithTimeoutForNonLongRunningRequests` for the
//! component handler chain.
//!
//! Ported from `staging/src/k8s.io/apiserver/pkg` (release-1.35):
//! `endpoints/filters/request_deadline.go` (`WithRequestDeadline`,
//! `parseTimeout`) and `server/filters/timeout.go`
//! (`WithTimeoutForNonLongRunningRequests`, `timeoutHandler.ServeHTTP`),
//! placed where `DefaultBuildHandlerChain` puts them (`server/config.go:
//! 1065-1071`): inside request-info and the waitgroup, outside the warning
//! recorder, CORS and authentication.
//!
//! As upstream the rest of the chain runs detached (`tokio::spawn`,
//! timeout.go:101-116): it outlives the 504, and its request context
//! (`kubernetes_rs_common::cancellation`, the task-local counterpart of
//! `req.Context()`) is done once the deadline passes or the client goes away.
//! The kube-apiserver flavour of this filter (`crates/api-server/src/
//! request_timeout.rs`) additionally records `apiserver_request_*`
//! termination/abort/post-timeout metrics and audits a failed request; those
//! live in the api-server crate and are not part of the component chain.
//!
//! DEVIATIONS: the request's `RequestInfo` is supplied by a [`RequestInfoFn`]
//! (the middleware crate has no `RequestInfo` of its own). A handler that has
//! returned its `Response` has "started the response", so only its body can
//! run past the deadline: the body is failed at the deadline, the analogue of
//! `panic(http.ErrAbortHandler)` (timeout.go:255-275). Task-locals set outside
//! this filter do not cross `tokio::spawn`; the warning recorder's is not
//! re-scoped here (tracked in the backlog).

use crate::secure_serving::filters::{http_error, internal_error_response};
use crate::secure_serving::server_filters::{LongRunningCheck, RequestInfoFn};
use axum::body::Body;
use axum::extract::Request;
use axum::http::{header, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use futures::StreamExt;
use kubernetes_rs_common::cancellation::{
    request_cancellation_with_deadline, with_request_cancellation, RequestCanceller,
};
use kubernetes_rs_common::types::{Status, StatusDetails};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use tracing::Instrument;

/// `invalidTimeoutInURL` (request_deadline.go:41).
pub const INVALID_TIMEOUT_IN_URL: &str = "invalid timeout specified in the request URL";

/// `ServerRunOptions.RequestTimeout` default (`config.go:445`), 60s.
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

/// The request context's deadline and received timestamp, as
/// `withRequestDeadline` leaves them in `req.Context()`
/// (request_deadline.go:91-96). Absent on long-running requests.
#[derive(Clone, Copy, Debug)]
pub struct RequestDeadline {
    pub received_at: std::time::Instant,
    pub deadline: std::time::Instant,
}

/// What `WithRequestDeadline` and `WithTimeoutForNonLongRunningRequests` are
/// built from: `LongRunningFunc`, `RequestTimeout` and the request-info lookup.
#[derive(Clone)]
pub struct RequestTimeoutConfig {
    pub request_info: RequestInfoFn,
    pub long_running: LongRunningCheck,
    /// `requestTimeoutMaximum`.
    pub request_timeout: Duration,
}

impl RequestTimeoutConfig {
    /// What a component server (kube-controller-manager, kube-scheduler) builds
    /// its filters from: `genericapiserver.NewConfig` defaults
    /// (`RequestTimeout` 60s, config.go:445; `LongRunningFunc` =
    /// `BasicLongRunningRequestCheck(sets.NewString("watch"), sets.NewString())`,
    /// config.go:470).
    ///
    /// DEVIATION: a component serves only non-resource paths (`/metrics`,
    /// `/healthz`, ...), so `RequestInfo` is the one an empty
    /// `RequestInfoFactory` yields (verb = lower-cased method, not a resource
    /// request), as `authorizer_attributes` already assumes; the middleware
    /// crate has no `RequestInfoFactory`.
    pub fn for_component() -> Self {
        Self {
            request_info: Arc::new(|req: &Request| {
                Some(crate::secure_serving::server_filters::RequestInfoView {
                    verb: req.method().as_str().to_lowercase(),
                    is_resource_request: false,
                    subresource: String::new(),
                    path: req.uri().path().to_string(),
                })
            }),
            long_running: Arc::new(|_, info| {
                // BasicLongRunningRequestCheck (server/filters/longrunning.go:30-41)
                info.verb == "watch"
                    || (!info.is_resource_request && info.path.starts_with("/debug/pprof/"))
            }),
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
        }
    }
}

/// `parseTimeout` (request_deadline.go:155-167): the user's `?timeout=`;
/// `Ok(None)` when absent.
pub fn parse_timeout(query: Option<&str>) -> Result<Option<Duration>, String> {
    let value = query
        .and_then(|q| {
            url::form_urlencoded::parse(q.as_bytes())
                .find(|(k, _)| k == "timeout")
                .map(|(_, v)| v.into_owned())
        })
        .unwrap_or_default();
    if value.is_empty() {
        return Ok(None);
    }
    let ns = kubernetes_rs_common::go_duration::parse_go_duration(&value)
        .map_err(|e| format!("{INVALID_TIMEOUT_IN_URL} - {e}"))?;
    // A negative timeout selects the default exactly as upstream
    // (`userSpecifiedTimeout > 0`).
    Ok(Some(Duration::from_nanos(u64::try_from(ns).unwrap_or(0))))
}

/// The deadline `withRequestDeadline` sets (request_deadline.go:81-89): the
/// user's timeout when it is positive and below the maximum, else the maximum.
pub fn request_deadline(query: Option<&str>, max: Duration) -> Result<Duration, String> {
    Ok(match parse_timeout(query)? {
        Some(user) if user > Duration::ZERO && user < max => user,
        _ => max,
    })
}

fn status_response(code: StatusCode, status: &Status) -> Response {
    (
        code,
        [(header::CONTENT_TYPE, "application/json")],
        serde_json::to_vec(status).unwrap_or_default(),
    )
        .into_response()
}

/// `apierrors.NewTimeoutError("request did not complete within the allotted
/// timeout", 0)` (errors.go:401-411).
fn timeout_error() -> Response {
    let details = StatusDetails {
        name: None,
        group: None,
        kind: None,
        uid: None,
        causes: None,
        retry_after_seconds: Some(0),
    };
    status_response(
        StatusCode::GATEWAY_TIMEOUT,
        &Status::failure_with_details(
            "Timeout: request did not complete within the allotted timeout",
            "Timeout",
            504,
            details,
        ),
    )
}

/// `WithRequestDeadline` (request_deadline.go:54-102) followed by
/// `WithTimeoutForNonLongRunningRequests` / `timeoutHandler.ServeHTTP`
/// (timeout.go:36-150).
pub async fn request_timeout_middleware(
    cfg: Arc<RequestTimeoutConfig>,
    mut req: Request,
    next: Next,
) -> Response {
    let started = tokio::time::Instant::now();
    let uri = req.uri().to_string();
    let method = req.method().clone();
    let Some(info) = (cfg.request_info)(&req) else {
        // request_deadline.go:62-65 `handleError(.., "no RequestInfo found in
        // context, handler chain must be wrong")`.
        return internal_error_response(
            &uri,
            "no RequestInfo found in context, handler chain must be wrong",
        );
    };
    if (cfg.long_running)(&req, &info) {
        return next.run(req).await;
    }
    let timeout = match request_deadline(req.uri().query(), cfg.request_timeout) {
        Ok(t) => t,
        Err(msg) => {
            // `failedErrorHandler(.., apierrors.NewBadRequest(err))`
            // (request_deadline.go:72-77); the failed-request audit is the
            // api-server's.
            tracing::error!("Error - {msg}: {uri:?}");
            let status = Status::failure(msg, "BadRequest", 400);
            return status_response(StatusCode::BAD_REQUEST, &status);
        }
    };
    let deadline = started + timeout;
    // `context.WithDeadline(ctx, started.Add(timeout))` (request_deadline.go:91-96).
    req.extensions_mut().insert(RequestDeadline {
        received_at: started.into_std(),
        deadline: deadline.into_std(),
    });

    // `r.Context()` of the handler: the deadline, cancelled when the client
    // goes away (see [`DetachedHandler`]).
    let (canceller, ctx) = request_cancellation_with_deadline(Some(deadline));
    // `rCopy := r.Clone(r.Context()); go func() { t.handler.ServeHTTP(w, rCopy) }()`
    // (timeout.go:98-116).
    let handler = Box::pin(next.run(req)) as Pin<Box<dyn Future<Output = Response> + Send>>;
    let handler = with_request_cancellation(ctx, handler).instrument(tracing::Span::current());
    let mut detached = DetachedHandler {
        handle: Some(tokio::spawn(handler)),
        canceller,
        method: method.to_string(),
        path: uri,
    };

    // `select { case err := <-resultCh: ...; case <-timeoutCh: ... }`
    // (timeout.go:117-148).
    let result = {
        let handle = detached.handle.as_mut().expect("handle is set");
        tokio::select! {
            biased;
            res = handle => Some(res),
            _ = tokio::time::sleep_until(deadline) => None,
        }
    };
    match result {
        Some(res) => {
            detached.handle = None;
            match res {
                Ok(resp) => abort_body_at(resp, deadline),
                // "panic if error occurs" (timeout.go:119-122): the handler's
                // panic continues on this task, to `WithPanicRecovery`.
                Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
                Err(e) => {
                    tracing::error!("request handler task failed: {e}");
                    http_error(StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error")
                }
            }
        }
        None => {
            // `tw.timeout(err)` (timeout.go:146) then the deferred post-timeout
            // goroutine (:125-142).
            let resp = timeout_error();
            detached.finish_in_background();
            resp
        }
    }
}

/// The handler goroutine of `timeoutHandler.ServeHTTP`: it outlives the 504, so
/// it runs as its own task, and its context is cancelled when this guard is
/// dropped. net/http cancels `r.Context()` when the client's connection goes
/// away; axum drops the middleware future instead, and that drop is the signal.
struct DetachedHandler {
    handle: Option<tokio::task::JoinHandle<Response>>,
    canceller: RequestCanceller,
    method: String,
    path: String,
}

impl DetachedHandler {
    /// timeout.go:125-142: wait for the handler after the request timed out and
    /// log "Post-timeout activity".
    fn finish_in_background(&mut self) {
        let Some(handle) = self.handle.take() else {
            return;
        };
        let (method, path) = (self.method.clone(), self.path.clone());
        tokio::spawn(async move {
            let timed_out_at = tokio::time::Instant::now();
            let res = handle.await;
            tracing::error!(
                time_elapsed = ?timed_out_at.elapsed(),
                method = %method,
                path = %path,
                // "a non nil res indicates that there was a panic."
                result = if res.is_ok() { "ok" } else { "panic" },
                "Post-timeout activity"
            );
        });
    }
}

impl Drop for DetachedHandler {
    fn drop(&mut self) {
        if self.handle.is_some() {
            // The client went away before the handler finished.
            self.canceller.cancel();
            self.finish_in_background();
        }
    }
}

/// The handler already started its response, so a 504 can no longer be sent:
/// fail the body at the deadline (`panic(http.ErrAbortHandler)`,
/// timeout.go:255-275).
fn abort_body_at(resp: Response, deadline: tokio::time::Instant) -> Response {
    let (parts, body) = resp.into_parts();
    let state = (
        Box::pin(body.into_data_stream()),
        Box::pin(tokio::time::sleep_until(deadline)),
        false,
    );
    let stream = futures::stream::unfold(state, |(mut data, mut sleep, done)| async move {
        if done {
            return None;
        }
        // Ready data wins over an expired deadline: a handler that has already
        // written is not timed out until its next blocked write.
        tokio::select! {
            biased;
            item = data.next() => {
                let item = item?.map_err(std::io::Error::other);
                Some((item, (data, sleep, false)))
            }
            _ = &mut sleep => {
                let err = std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "request did not complete within the allotted timeout",
                );
                Some((Err(err), (data, sleep, true)))
            }
        }
    });
    Response::from_parts(parts, Body::from_stream(stream))
}

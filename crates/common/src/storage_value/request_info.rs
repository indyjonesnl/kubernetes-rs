//! The part of `request.RequestInfo` that `transformer.go` reads from its
//! `ctx` (`getRequestInfoFromContext`). Rust has no ambient `context.Context`,
//! so the api-server's `WithRequestInfo` installs it for the request's task.

use std::future::Future;

/// The fields `logTransformErr` and `getResourceFromContext` use.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RequestInfo {
    pub api_group: String,
    pub api_version: String,
    pub resource: String,
    pub subresource: String,
    pub verb: String,
    pub namespace: String,
    pub name: String,
}

tokio::task_local! {
    static REQUEST_INFO: RequestInfo;
}

/// `request.WithRequestInfo`: serve `fut` with `info` as its `RequestInfo`.
pub async fn with_request_info<F: Future>(info: RequestInfo, fut: F) -> F::Output {
    REQUEST_INFO.scope(info, fut).await
}

/// `getRequestInfoFromContext`: an empty `RequestInfo` outside a request.
pub(super) fn current() -> RequestInfo {
    REQUEST_INFO.try_with(Clone::clone).unwrap_or_else(|_| {
        tracing::debug!("no request info on context");
        RequestInfo::default()
    })
}

//! `AdmissionRequest.options`: the operation's options object.
//!
//! Upstream carries it in the admission attributes
//! (`admission.NewAttributesRecord(..., operationOptions, ...)`,
//! staging/src/k8s.io/apiserver/pkg/admission/attributes.go:57-65, :98-99) and
//! the dispatcher sends `Options: runtime.RawExtension{Object:
//! attr.GetOperationOptions()}` (webhook/request/admissionreview.go:213,279).
//! The handlers hand their decoded options (`CreateOptions`, `UpdateOptions`,
//! `DeleteOptions`; none for CONNECT) to the chain. The dispatch entry points
//! here take no attributes record, so, like [`crate::side_effects`], the
//! caller scopes the options around the dispatch with [`scope`]; outside a
//! scope there are none, which is CONNECT's `nil`.
//!
//! Task-locals do not cross `tokio::spawn`: the request is built before the
//! dispatcher spawns its calls.

use serde_json::Value;
use std::future::Future;

tokio::task_local! {
    static OPTIONS: Option<Value>;
}

/// Runs `fut` with `options` as the attributes' `GetOperationOptions()`.
pub async fn scope<F: Future>(options: Option<Value>, fut: F) -> F::Output {
    OPTIONS.scope(options, fut).await
}

/// `attr.GetOperationOptions()` of the current dispatch, if any.
pub(crate) fn current() -> Option<Value> {
    OPTIONS.try_with(|o| o.clone()).ok().flatten()
}

//! Defaulting of an object right after a mutating plugin patched it.
//!
//! Upstream runs `GetObjectDefaulter().Default(VersionedObject)` on the patched
//! object before the next plugin sees it: the mutating webhook dispatcher at
//! staging/src/k8s.io/apiserver/pkg/admission/plugin/webhook/mutating/
//! dispatcher.go:388-390 and the MutatingAdmissionPolicy dispatcher at
//! plugin/policy/mutating/dispatcher.go:274. That object is typed, so
//! `SetDefaults_Job`'s labels alias (pkg/apis/batch/v1/defaults.go:51-54)
//! survives it. Our dispatchers pass the object as JSON, which cannot carry
//! the alias, so a defaulter that makes the decision [records](record) it for
//! the request, and the handler that owns the typed object reads it back with
//! [`track`] once the chain is done.
//!
//! The record is the decision of the LAST defaulting pass: a later patch
//! decodes into fresh maps and `Default` then finds the labels set, so it
//! replaces an earlier "aliased" with "not aliased".
//!
//! Task-locals do not cross `tokio::spawn`; both dispatchers default inline.

use std::cell::Cell;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use kubernetes_rs_common::admission::GroupVersionResource;
use serde_json::Value;

tokio::task_local! {
    static LABELS_ALIAS: Cell<Option<bool>>;
}

/// Runs `fut` and returns what it recorded: `Some(aliased)` from the last
/// defaulting pass of a patched object, `None` when no patch was defaulted.
pub async fn track<F: Future>(fut: F) -> (F::Output, Option<bool>) {
    LABELS_ALIAS
        .scope(Cell::new(None), async {
            let out = fut.await;
            (out, LABELS_ALIAS.with(Cell::get))
        })
        .await
}

/// A defaulting pass over a patched Job decided whether `SetDefaults_Job`
/// aliased its labels to the template labels.
pub fn record(aliased: bool) {
    let _ = LABELS_ALIAS.try_with(|c| c.set(Some(aliased)));
}

/// `o.GetObjectDefaulter().Default(attr.VersionedObject)` for a built-in
/// kind, run by the webhook dispatcher after each applied patch (a custom
/// resource is defaulted from its CRD by the dispatcher itself).
pub trait PostPatchDefaulter: Send + Sync {
    fn default_object<'a>(
        &'a self,
        resource: &'a GroupVersionResource,
        object: &'a mut Value,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
}

pub type SharedPostPatchDefaulter = Arc<dyn PostPatchDefaulter>;

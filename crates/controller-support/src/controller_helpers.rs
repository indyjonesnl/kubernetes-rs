//! Small helpers shared by many controllers: ServiceAccount image-pull-secret propagation and the
//! `IsAlreadyExists` check on create errors. Moved out of `controllers/mod.rs` (#5473) so the controller
//! group crates can use them.

/// Propagate the pod's ServiceAccount `imagePullSecrets` onto a
/// controller-created pod spec (#1084). Controllers write pods straight to
/// storage and bypass the api-server admission path, so without this the SA's
/// pull secrets never reach DaemonSet/ReplicaSet/StatefulSet/Job pods.
///
/// Resolves the SA named by the spec (default `"default"`) and applies the
/// same semantics as admission (PR #1083): copy only when the pod declares no
/// secrets of its own, regardless of automount. A missing SA is a no-op.
pub async fn propagate_sa_image_pull_secrets<S: kubernetes_rs_storage::Storage>(
    storage: &S,
    namespace: &str,
    spec: &mut kubernetes_rs_common::resources::PodSpec,
) {
    let sa_name = spec.service_account_name.as_deref().unwrap_or("default");
    let sa_key = format!("/registry/serviceaccounts/{}/{}", namespace, sa_name);
    if let Ok(sa) = storage
        .get::<kubernetes_rs_common::resources::ServiceAccount>(&sa_key)
        .await
    {
        kubernetes_rs_common::serviceaccount::propagate_image_pull_secrets(
            spec,
            sa.image_pull_secrets.as_deref(),
        );
    }
}

/// `apierrors.IsAlreadyExists(err)` for a storage create error
/// (staging/src/k8s.io/apimachinery/pkg/api/errors/errors.go:542-544,
/// `ReasonForError(err) == metav1.StatusReasonAlreadyExists`): the decision
/// is the typed reason, never the message text. Storage backends map their
/// create-conflict to `Error::AlreadyExists` (memory.rs, etcd.rs, rhino.rs
/// `KeyExists`, api_storage.rs `map_write_err`).
pub fn is_already_exists(e: &kubernetes_rs_common::Error) -> bool {
    matches!(e, kubernetes_rs_common::Error::AlreadyExists(_))
}

/// [`is_already_exists`] for an `anyhow::Error` carrying a storage error
/// (`create_pod` helpers return `anyhow::Result`).
/// Like `errors.As`, `downcast_ref` sees through `.context(..)` wrappers.
pub fn is_already_exists_anyhow(e: &anyhow::Error) -> bool {
    e.downcast_ref::<kubernetes_rs_common::Error>()
        .is_some_and(is_already_exists)
}

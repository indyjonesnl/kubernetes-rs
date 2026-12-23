//! The LimitRanger plugin through the real admission chain
//! (`Admission::admit` / `Admission::validate`): which requests are limit-ranged
//! follows `DefaultLimitRangerActions.SupportsAttributes`
//! (plugin/pkg/admission/limitranger/admission.go:418-440), kind read without
//! regard to the subresource.

use std::collections::HashMap;
use std::sync::Arc;

use kubernetes_rs_apiserver_endpoints::endpoints::handlers::admission::{
    Admission, AdmissionObject,
};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_apiserver_registry::rest::Object;
use kubernetes_rs_apiserver_registry::rest::RequestContext;
use kubernetes_rs_common::admission::{GroupVersionKind, GroupVersionResource, Operation};
use kubernetes_rs_common::auth::{TokenManager, UserInfo};
use kubernetes_rs_common::authz::AlwaysAllowAuthorizer;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_common::resources::{PersistentVolumeClaim, Pod};
use kubernetes_rs_storage::{MemoryStorage, Storage, StorageBackend};
use serde_json::json;

async fn state() -> ApiServerState {
    let storage = Arc::new(StorageBackend::Memory(Arc::new(MemoryStorage::new())));
    storage
        .create(
            "/registry/namespaces/default",
            &json!({"apiVersion": "v1", "kind": "Namespace",
                    "metadata": {"name": "default"}, "status": {"phase": "Active"}}),
        )
        .await
        .unwrap();
    storage
        .create(
            "/registry/serviceaccounts/default/default",
            &json!({"apiVersion": "v1", "kind": "ServiceAccount",
                    "metadata": {"name": "default", "namespace": "default"}}),
        )
        .await
        .unwrap();
    storage
        .create(
            "/registry/limitranges/default/lr",
            &json!({"apiVersion": "v1", "kind": "LimitRange",
            "metadata": {"name": "lr", "namespace": "default"},
            "spec": {"limits": [
                {"type": "Container", "max": {"cpu": "1"}},
                {"type": "PersistentVolumeClaim", "min": {"storage": "10Gi"}}
            ]}}),
        )
        .await
        .unwrap();
    ApiServerState::new(
        storage,
        Arc::new(TokenManager::new(b"secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
        true,
    )
}

fn user() -> UserInfo {
    UserInfo {
        username: "u".into(),
        uid: String::new(),
        groups: vec![],
        extra: HashMap::new(),
    }
}

fn pod(cpu: &str) -> Pod {
    serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p", "namespace": "default"},
        "spec": {"containers": [{"name": "c", "image": "i",
            "resources": {"requests": {"cpu": cpu}, "limits": {"cpu": cpu}}}]}
    }))
    .unwrap()
}

fn pvc(storage: &str) -> PersistentVolumeClaim {
    serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "PersistentVolumeClaim",
        "metadata": {"name": "c", "namespace": "default"},
        "spec": {"accessModes": ["ReadWriteOnce"],
                 "resources": {"requests": {"storage": storage}}}
    }))
    .unwrap()
}

/// Run the chain's Admit then Validate for `obj`; the error of the first to fail.
async fn run<T: Object>(
    resource: &str,
    kind: &str,
    subresource: Option<&str>,
    op: Operation,
    obj: T,
    old: Option<&T>,
) -> Result<(), String> {
    let state = state().await;
    let (kind, resource, user) = (
        GroupVersionKind {
            group: String::new(),
            version: "v1".into(),
            kind: kind.into(),
        },
        GroupVersionResource {
            group: String::new(),
            version: "v1".into(),
            resource: resource.into(),
        },
        user(),
    );
    let url_name = old.map(|o| o.meta().name.clone()).unwrap_or_default();
    let admission = Admission {
        state: &state,
        kind: &kind,
        resource: &resource,
        subresource,
        namespace: Some("default"),
        name: &url_name,
        user: &user,
        dry_run: false,
        forbid_create: false,
        options: Default::default(),
    };
    let obj = admission
        .admit(op.clone(), obj, old)
        .await
        .map_err(|e| e.to_string())?;
    let ctx = RequestContext::new(Some("default")).with_user(&user);
    admission
        .validate(&ctx, op, Some(&obj), old)
        .await
        .map_err(|e| e.to_string())
}

const MAX: &str = "maximum cpu usage per Container is 1, but limit is 2";
const MIN: &str = "minimum storage usage per PersistentVolumeClaim is 10Gi";

#[tokio::test]
async fn pod_create_is_limit_ranged() {
    let e = run("pods", "Pod", None, Operation::Create, pod("2"), None)
        .await
        .unwrap_err();
    assert!(e.contains(MAX), "{e}");
}

#[tokio::test]
async fn pod_resize_update_is_limit_ranged() {
    let old = pod("1");
    let e = run(
        "pods",
        "Pod",
        Some("resize"),
        Operation::Update,
        pod("2"),
        Some(&old),
    )
    .await
    .unwrap_err();
    assert!(e.contains(MAX), "{e}");
}

#[tokio::test]
async fn pod_status_and_plain_updates_are_not_limit_ranged() {
    for sub in [Some("status"), None] {
        let old = pod("2");
        let r = run("pods", "Pod", sub, Operation::Update, pod("2"), Some(&old)).await;
        assert!(
            !r.as_ref().err().is_some_and(|e| e.contains("maximum cpu")),
            "{sub:?}: {r:?}"
        );
    }
}

#[tokio::test]
async fn pvc_status_update_is_not_limit_ranged() {
    let old = pvc("1Gi");
    let r = run(
        "persistentvolumeclaims",
        "PersistentVolumeClaim",
        Some("status"),
        Operation::Update,
        pvc("1Gi"),
        Some(&old),
    )
    .await;
    assert!(!r.as_ref().err().is_some_and(|e| e.contains(MIN)), "{r:?}");
}

#[tokio::test]
async fn pvc_create_and_update_are_limit_ranged() {
    let e = run(
        "persistentvolumeclaims",
        "PersistentVolumeClaim",
        None,
        Operation::Create,
        pvc("1Gi"),
        None,
    )
    .await
    .unwrap_err();
    assert!(e.contains(MIN), "{e}");
    let old = pvc("1Gi");
    let e = run(
        "persistentvolumeclaims",
        "PersistentVolumeClaim",
        None,
        Operation::Update,
        pvc("1Gi"),
        Some(&old),
    )
    .await
    .unwrap_err();
    assert!(e.contains(MIN), "{e}");
}

/// A LimitRange with `default` and `defaultRequest`, then the chain's Admit on
/// a pod that sets no resources.
async fn admit_unset_pod(subresource: Option<&str>, op: Operation) -> Pod {
    let state = state().await;
    state
        .storage
        .create(
            "/registry/limitranges/default/defaults",
            &json!({"apiVersion": "v1", "kind": "LimitRange",
            "metadata": {"name": "defaults", "namespace": "default"},
            "spec": {"limits": [{"type": "Container",
                "default": {"cpu": "500m"}, "defaultRequest": {"cpu": "100m"}}]}}),
        )
        .await
        .unwrap();
    let kind = GroupVersionKind {
        group: String::new(),
        version: "v1".into(),
        kind: "Pod".into(),
    };
    let resource = GroupVersionResource {
        group: String::new(),
        version: "v1".into(),
        resource: "pods".into(),
    };
    let user = user();
    let admission = Admission {
        state: &state,
        kind: &kind,
        resource: &resource,
        subresource,
        namespace: Some("default"),
        name: "p",
        user: &user,
        dry_run: false,
        forbid_create: false,
        options: Default::default(),
    };
    let unset: Pod = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p", "namespace": "default"},
        "spec": {"containers": [{"name": "c", "image": "i"}]}
    }))
    .unwrap();
    let old = (op == Operation::Update).then(|| unset.clone());
    admission.admit(op, unset, old.as_ref()).await.unwrap()
}

/// `PodMutateLimitFunc` (limitranger/admission.go:476-481) runs for the
/// `resize` subresource as for a create (`SupportsAttributes`, :418-440): the
/// defaults are applied and `kubernetes.io/limit-ranger` records them.
#[tokio::test]
async fn pod_resize_update_is_defaulted_and_annotated() {
    for (sub, op) in [
        (None, Operation::Create),
        (Some("resize"), Operation::Update),
    ] {
        let pod = serde_json::to_value(admit_unset_pod(sub, op).await).unwrap();
        let resources = &pod["spec"]["containers"][0]["resources"];
        assert_eq!(resources["limits"], json!({"cpu": "500m"}), "{sub:?}");
        assert_eq!(resources["requests"], json!({"cpu": "100m"}), "{sub:?}");
        assert_eq!(
            pod["metadata"]["annotations"]["kubernetes.io/limit-ranger"],
            "LimitRanger plugin set: cpu request for container c; cpu limit for container c",
            "{sub:?}"
        );
    }
}

#[tokio::test]
async fn pod_status_and_plain_updates_are_not_defaulted() {
    for sub in [Some("status"), None] {
        let pod = serde_json::to_value(admit_unset_pod(sub, Operation::Update).await).unwrap();
        assert!(
            pod["spec"]["containers"][0]["resources"]["limits"].is_null(),
            "{sub:?}: {pod}"
        );
        assert!(
            pod["metadata"]["annotations"]["kubernetes.io/limit-ranger"].is_null(),
            "{sub:?}: {pod}"
        );
    }
}

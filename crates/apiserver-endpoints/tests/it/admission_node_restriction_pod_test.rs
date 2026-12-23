//! NodeRestriction on pods/status, pods/eviction and PVCs, through the
//! admission chain. Cases from `plugin/pkg/admission/noderestriction/
//! admission_test.go`.

use std::collections::HashMap;
use std::sync::Arc;

use kubernetes_rs_apiserver_admission::plugins::EnabledForTest;
use kubernetes_rs_apiserver_endpoints::endpoints::handlers::admission::Admission;
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_common::admission::{GroupVersionKind, GroupVersionResource, Operation};
use kubernetes_rs_common::auth::{TokenManager, UserInfo};
use kubernetes_rs_common::authz::AlwaysAllowAuthorizer;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_common::resources::{Eviction, PersistentVolumeClaim, Pod};
use kubernetes_rs_storage::{build_key, MemoryStorage, Storage, StorageBackend};
use serde_json::{json, Value};

async fn state() -> ApiServerState {
    let storage = Arc::new(StorageBackend::Memory(Arc::new(MemoryStorage::new())));
    for (name, node) in [("own", "mine"), ("foreign", "other")] {
        let pod: Pod = serde_json::from_value(pod(name, node, json!({}), json!({}))).unwrap();
        storage
            .create(&build_key("pods", Some("ns"), name), &pod)
            .await
            .unwrap();
    }
    ApiServerState::new(
        storage,
        Arc::new(TokenManager::new(b"secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
        true,
    )
}

fn pod(name: &str, node: &str, labels: Value, status: Value) -> Value {
    json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": name, "namespace": "ns", "labels": labels},
        "spec": {"containers": [{"name": "c", "image": "i"}], "nodeName": node},
        "status": status,
    })
}

async fn run<T>(
    resource: &str,
    subresource: Option<&str>,
    op: Operation,
    obj: Value,
    old: Option<Value>,
) -> Result<(), String>
where
    T: kubernetes_rs_apiserver_registry::rest::Object + serde::de::DeserializeOwned,
{
    // The name in the URL: none on a create of a whole object.
    let url_name = match (&op, subresource) {
        (Operation::Create, None) => String::new(),
        _ => obj["metadata"]["name"].as_str().unwrap_or("").to_string(),
    };
    run_named::<T>(resource, subresource, &url_name, op, obj, old).await
}

async fn run_named<T>(
    resource: &str,
    subresource: Option<&str>,
    url_name: &str,
    op: Operation,
    obj: Value,
    old: Option<Value>,
) -> Result<(), String>
where
    T: kubernetes_rs_apiserver_registry::rest::Object + serde::de::DeserializeOwned,
{
    let _g = EnabledForTest::new(&["NodeRestriction"]);
    let state = state().await;
    let kind = GroupVersionKind {
        group: String::new(),
        version: "v1".into(),
        kind: String::new(),
    };
    let resource = GroupVersionResource {
        group: String::new(),
        version: "v1".into(),
        resource: resource.into(),
    };
    let user = UserInfo {
        username: "system:node:mine".into(),
        uid: String::new(),
        groups: vec!["system:nodes".into()],
        extra: HashMap::new(),
    };
    let admission = Admission {
        state: &state,
        kind: &kind,
        resource: &resource,
        subresource,
        namespace: Some("ns"),
        name: url_name,
        user: &user,
        dry_run: false,
        forbid_create: false,
        options: Default::default(),
    };
    let obj: T = serde_json::from_value(obj).unwrap();
    let old: Option<T> = old.map(|o| serde_json::from_value(o).unwrap());
    match op {
        Operation::Delete => admission.admit_delete(&obj).await,
        op => admission.admit(op, obj, old.as_ref()).await.map(|_| ()),
    }
    .map_err(|e| e.to_string())
}

fn assert_denied(result: Result<(), String>, message: &str) {
    let err = result.expect_err(message);
    assert!(err.contains(message), "{err}");
}

async fn status(old: Value, new: Value) -> Result<(), String> {
    run::<Pod>("pods", Some("status"), Operation::Update, new, Some(old)).await
}

#[tokio::test]
async fn pod_status_is_limited_to_the_nodes_own_pods() {
    let own = pod("own", "mine", json!({}), json!({}));
    let ready = pod("own", "mine", json!({}), json!({"phase": "Running"}));
    status(own.clone(), ready).await.unwrap();

    let foreign = pod("foreign", "other", json!({}), json!({}));
    assert_denied(
        status(foreign.clone(), foreign).await,
        "can only update pod status for pods with spec.nodeName set to itself",
    );
    assert_denied(
        status(
            own.clone(),
            pod("own", "mine", json!({"a": "b"}), json!({})),
        )
        .await,
        "cannot update labels through pod status",
    );
    let claims = json!({"resourceClaimStatuses": [{"name": "c", "resourceClaimName": "x"}]});
    assert_denied(
        status(own.clone(), pod("own", "mine", json!({}), claims)).await,
        "cannot update resource claim statues",
    );
    let extended =
        json!({"extendedResourceClaimStatus": {"requestMappings": [], "resourceClaimName": "x"}});
    assert_denied(
        status(own, pod("own", "mine", json!({}), extended)).await,
        "cannot update extended resource claim status",
    );
}

#[tokio::test]
async fn other_pod_writes_are_refused() {
    let own = pod("own", "mine", json!({}), json!({}));
    assert_denied(
        run::<Pod>(
            "pods",
            None,
            Operation::Update,
            own.clone(),
            Some(own.clone()),
        )
        .await,
        "can only create and delete mirror pods",
    );
    assert_denied(
        run::<Pod>(
            "pods",
            Some("resize"),
            Operation::Update,
            own.clone(),
            Some(own),
        )
        .await,
        r#"unexpected pod subresource "resize", only 'status' and 'eviction' are allowed"#,
    );
}

async fn evict(name: &str) -> Result<(), String> {
    let body = json!({"apiVersion": "policy/v1", "kind": "Eviction",
                      "metadata": {"name": name, "namespace": "ns"}});
    run::<Eviction>("pods", Some("eviction"), Operation::Create, body, None).await
}

#[tokio::test]
async fn a_node_may_only_evict_its_own_pods() {
    evict("own").await.unwrap();
    assert_denied(
        evict("foreign").await,
        "can only evict pods with spec.nodeName set to itself",
    );
    assert_denied(evict("missing").await, "not found");
}

/// `admitPodEviction` takes the pod from the URL over the body's name
/// (admission.go:420-427).
#[tokio::test]
async fn the_evicted_pod_is_the_one_the_url_names() {
    let evict = |url: &'static str, body: &'static str| {
        let body = json!({"apiVersion": "policy/v1", "kind": "Eviction",
                          "metadata": {"name": body, "namespace": "ns"}});
        run_named::<Eviction>("pods", Some("eviction"), url, Operation::Create, body, None)
    };
    assert_denied(
        evict("foreign", "own").await,
        "can only evict pods with spec.nodeName set to itself",
    );
    assert_denied(
        evict("foreign", "").await,
        r#"pods "foreign" is forbidden: node mine can only evict pods"#,
    );
    evict("own", "").await.unwrap();
}

/// `admitPod` looks a deleted pod up by the request name
/// (admission.go:256-261), which DELETECOLLECTION does not have.
#[tokio::test]
async fn a_node_may_not_delete_a_collection_of_pods() {
    let own = pod("own", "mine", json!({}), json!({}));
    run::<Pod>("pods", None, Operation::Delete, own.clone(), None)
        .await
        .unwrap();
    assert_denied(
        run_named::<Pod>("pods", None, "", Operation::Delete, own, None).await,
        r#"pods "" not found"#,
    );
}

fn pvc(labels: Value, request: &str, status: Value) -> Value {
    json!({
        "apiVersion": "v1", "kind": "PersistentVolumeClaim",
        "metadata": {"name": "claim", "namespace": "ns", "labels": labels},
        "spec": {"accessModes": ["ReadWriteOnce"],
                 "resources": {"requests": {"storage": request}}},
        "status": status,
    })
}

async fn claim(
    subresource: Option<&str>,
    op: Operation,
    new: Value,
    old: Option<Value>,
) -> Result<(), String> {
    run::<PersistentVolumeClaim>("persistentvolumeclaims", subresource, op, new, old).await
}

#[tokio::test]
async fn a_node_may_only_write_the_resize_fields_of_a_pvc_status() {
    let old = pvc(json!({}), "1Gi", json!({"phase": "Bound"}));
    let resized = pvc(
        json!({}),
        "1Gi",
        json!({"phase": "Bound", "capacity": {"storage": "2Gi"},
               "allocatedResources": {"storage": "2Gi"},
               "allocatedResourceStatuses": {"storage": "NodeResizeInProgress"},
               "conditions": [{"type": "Resizing", "status": "True"}]}),
    );
    let status = Some("status");
    claim(status, Operation::Update, resized, Some(old.clone()))
        .await
        .unwrap();
    for bad in [
        pvc(json!({}), "1Gi", json!({"phase": "Lost"})),
        pvc(json!({"a": "b"}), "1Gi", json!({"phase": "Bound"})),
        pvc(json!({}), "2Gi", json!({"phase": "Bound"})),
    ] {
        assert_denied(
            claim(status, Operation::Update, bad, Some(old.clone())).await,
            "is not allowed to update fields other than status.quantity and status.conditions",
        );
    }
}

#[tokio::test]
async fn a_node_may_not_write_a_pvc_itself() {
    let obj = pvc(json!({}), "1Gi", json!({}));
    for (op, old) in [
        (Operation::Create, None),
        (Operation::Update, Some(obj.clone())),
        (Operation::Delete, None),
    ] {
        assert_denied(
            claim(None, op, obj.clone(), old).await,
            "may only update PVC status",
        );
    }
}

/// Status handles UPDATE only and eviction CREATE only (`admission.go:367-368`,
/// `:442-443`, `:496-497`).
#[tokio::test]
async fn other_operations_on_the_subresources_are_refused() {
    let own = pod("own", "mine", json!({}), json!({}));
    assert_denied(
        run::<Pod>("pods", Some("status"), Operation::Create, own, None).await,
        r#"unexpected operation "CREATE""#,
    );
    let body = json!({"apiVersion": "policy/v1", "kind": "Eviction",
                      "metadata": {"name": "own", "namespace": "ns"}});
    assert_denied(
        run::<Eviction>(
            "pods",
            Some("eviction"),
            Operation::Update,
            body.clone(),
            Some(body),
        )
        .await,
        "unexpected operation UPDATE",
    );
    let obj = pvc(json!({}), "1Gi", json!({}));
    assert_denied(
        claim(Some("status"), Operation::Create, obj, None).await,
        r#"unexpected operation "CREATE""#,
    );
}

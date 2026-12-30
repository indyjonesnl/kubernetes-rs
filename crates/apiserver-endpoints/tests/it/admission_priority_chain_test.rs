//! `Priority.Admit` of a Pod through the real admission chain: `admitPod`
//! (plugin/pkg/admission/priority/admission.go), cases of its `TestPodAdmission`.

use std::collections::HashMap;
use std::sync::Arc;

use kubernetes_rs_apiserver_endpoints::endpoints::handlers::admission::Admission;
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_common::admission::{GroupVersionKind, GroupVersionResource, Operation};
use kubernetes_rs_common::auth::{TokenManager, UserInfo};
use kubernetes_rs_common::authz::AlwaysAllowAuthorizer;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_storage::{MemoryStorage, Storage, StorageBackend};
use serde_json::{json, Value};

async fn state(classes: &[Value]) -> ApiServerState {
    let storage = Arc::new(StorageBackend::Memory(Arc::new(MemoryStorage::new())));
    storage
        .create(
            "/registry/serviceaccounts/default/default",
            &json!({"apiVersion": "v1", "kind": "ServiceAccount",
                    "metadata": {"name": "default", "namespace": "default"}}),
        )
        .await
        .unwrap();
    for pc in classes {
        let name = pc["metadata"]["name"].as_str().unwrap();
        storage
            .create(&format!("/registry/priorityclasses/{name}"), pc)
            .await
            .unwrap();
    }
    ApiServerState::new(
        storage,
        Arc::new(TokenManager::new(b"secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
    )
}

fn class(name: &str, value: i32, policy: &str) -> Value {
    json!({"apiVersion": "scheduling.k8s.io/v1", "kind": "PriorityClass",
           "metadata": {"name": name}, "value": value, "preemptionPolicy": policy})
}

fn pod(extra: Value) -> Pod {
    let mut spec = json!({"containers": [{"name": "c", "image": "i"}]});
    spec.as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p", "namespace": "default"},
        "spec": spec
    }))
    .unwrap()
}

async fn admit(
    classes: &[Value],
    op: Operation,
    obj: Pod,
    old: Option<&Pod>,
) -> Result<Pod, String> {
    let state = state(classes).await;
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
    let user = UserInfo {
        username: "u".into(),
        uid: String::new(),
        groups: vec![],
        extra: HashMap::new(),
    };
    let admission = Admission {
        state: &state,
        kind: &kind,
        resource: &resource,
        subresource: None,
        namespace: Some("default"),
        name: if old.is_some() { "p" } else { "" },
        user: &user,
        dry_run: false,
        forbid_create: false,
        options: Default::default(),
    };
    admission
        .admit(op, obj, old)
        .await
        .map_err(|e| e.to_string())
}

#[tokio::test]
async fn an_update_keeps_the_admitted_priority_and_preemption_policy() {
    let old = pod(json!({"priority": 1000, "preemptionPolicy": "Never"}));
    let new = admit(&[], Operation::Update, pod(json!({})), Some(&old))
        .await
        .unwrap();
    let spec = new.spec.unwrap();
    assert_eq!(spec.priority, Some(1000));
    assert_eq!(spec.preemption_policy.as_deref(), Some("Never"));
}

#[tokio::test]
async fn a_contradicting_preemption_policy_is_forbidden() {
    let classes = [class("high", 1000, "PreemptLowerPriority")];
    let e = admit(
        &classes,
        Operation::Create,
        pod(json!({"priorityClassName": "high", "preemptionPolicy": "Never"})),
        None,
    )
    .await
    .unwrap_err();
    assert!(
        e.contains(
            "the string value of PreemptionPolicy (Never) must not be provided in pod spec; \
             priority admission controller computed PreemptLowerPriority from the given \
             PriorityClass name"
        ),
        "{e}"
    );
}

#[tokio::test]
async fn without_a_default_class_the_pod_preempts_lower_priority() {
    let pod = admit(&[], Operation::Create, pod(json!({})), None)
        .await
        .unwrap();
    let spec = pod.spec.unwrap();
    assert_eq!(spec.priority, Some(0));
    assert_eq!(
        spec.preemption_policy.as_deref(),
        Some("PreemptLowerPriority")
    );
}

#[tokio::test]
async fn an_empty_priority_class_name_gets_the_default_class() {
    let mut default = class("dflt", 10, "Never");
    default["globalDefault"] = json!(true);
    let pod = admit(
        &[default],
        Operation::Create,
        pod(json!({"priorityClassName": ""})),
        None,
    )
    .await
    .unwrap();
    let spec = pod.spec.unwrap();
    assert_eq!(spec.priority_class_name.as_deref(), Some("dflt"));
    assert_eq!(spec.priority, Some(10));
    assert_eq!(spec.preemption_policy.as_deref(), Some("Never"));
}

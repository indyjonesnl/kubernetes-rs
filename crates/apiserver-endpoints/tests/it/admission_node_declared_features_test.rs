//! The NodeDeclaredFeatureValidator plugin through the real validating chain
//! (plugin/pkg/admission/nodedeclaredfeatures/admission.go).

use std::collections::HashMap;
use std::sync::Arc;

use kubernetes_rs_apiserver_endpoints::endpoints::handlers::admission::Admission;
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_apiserver_registry::rest::RequestContext;
use kubernetes_rs_common::admission::{GroupVersionKind, GroupVersionResource, Operation};
use kubernetes_rs_common::auth::{TokenManager, UserInfo};
use kubernetes_rs_common::authz::AlwaysAllowAuthorizer;
use kubernetes_rs_common::feature_gates::{with_feature, Feature};
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_storage::{MemoryStorage, Storage, StorageBackend};
use serde_json::{json, Value};

fn pod(node: &str, generation: i64, cpu: &str, pod_level_cpu: Option<&str>) -> Pod {
    let mut pod = json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p", "namespace": "default", "generation": generation},
        "spec": {"nodeName": node, "containers": [{"name": "c", "image": "i",
            "resources": {"requests": {"cpu": cpu}, "limits": {"cpu": cpu}}}]},
        "status": {"qosClass": "Guaranteed"}
    });
    if let Some(cpu) = pod_level_cpu {
        pod["spec"]["resources"] = json!({"requests": {"cpu": cpu}});
    }
    serde_json::from_value::<Pod>(pod).unwrap()
}

async fn validate(subresource: Option<&str>, old: &Pod, new: &Pod) -> Result<(), String> {
    let storage = Arc::new(StorageBackend::Memory(Arc::new(MemoryStorage::new())));
    for (key, value) in [
        (
            "/registry/namespaces/default",
            json!({"apiVersion": "v1", "kind": "Namespace",
                   "metadata": {"name": "default"}, "status": {"phase": "Active"}}),
        ),
        (
            "/registry/nodes/n",
            json!({"apiVersion": "v1", "kind": "Node", "metadata": {"name": "n"},
                   "status": {"declaredFeatures": ["SomethingElse"]}}),
        ),
        (
            "/registry/nodes/able",
            json!({"apiVersion": "v1", "kind": "Node", "metadata": {"name": "able"},
                   "status": {"declaredFeatures": ["GuaranteedQoSPodCPUResize"]}}),
        ),
    ] {
        storage.create::<Value>(key, &value).await.unwrap();
    }
    let state = ApiServerState::new(
        storage,
        Arc::new(TokenManager::new(b"secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
    );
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
        subresource,
        namespace: Some("default"),
        name: "p",
        user: &user,
        dry_run: false,
        forbid_create: false,
        options: Default::default(),
    };
    let ctx = RequestContext::new(Some("default")).with_user(&user);
    admission
        .validate(&ctx, Operation::Update, Some(new), Some(old))
        .await
        .map_err(|e| e.to_string())
}

#[tokio::test]
async fn an_update_needs_the_features_of_the_node() {
    let _gate = with_feature(Feature::NodeDeclaredFeatures, true);
    let old = pod("n", 1, "1", None);
    let missing = |features: &str, node: &str| {
        format!(
            "pod update requires features {features} which are not available on node \"{node}\""
        )
    };

    for subresource in [Some("resize"), None] {
        let err = validate(subresource, &old, &pod("n", 2, "2", None))
            .await
            .unwrap_err();
        assert!(err.contains("pods \"p\" is forbidden"), "{err}");
        assert!(
            err.contains(&missing("GuaranteedQoSPodCPUResize", "n")),
            "{err}"
        );
    }
    let err = validate(Some("resize"), &old, &pod("n", 2, "1", Some("1")))
        .await
        .unwrap_err();
    assert!(
        err.contains(&missing("InPlacePodLevelResourcesVerticalScaling", "n")),
        "{err}"
    );
    let err = validate(
        Some("resize"),
        &pod("gone", 1, "1", None),
        &pod("gone", 2, "2", None),
    )
    .await
    .unwrap_err();
    assert!(err.contains("node \"gone\" not found"), "{err}");

    // Same generation, same quantity spelled differently, unbound pod.
    validate(None, &old, &pod("n", 1, "2", None)).await.unwrap();
    validate(None, &old, &pod("n", 2, "1000m", None))
        .await
        .unwrap();
    validate(None, &pod("", 1, "1", None), &pod("", 2, "2", None))
        .await
        .unwrap();
    // `pods/status` is not handled.
    validate(Some("status"), &old, &pod("n", 2, "2", None))
        .await
        .unwrap();
    // Only CPU requests are compared, not limits.
    let mut limit = pod("n", 2, "1", None);
    limit.spec.as_mut().unwrap().containers[0]
        .resources
        .as_mut()
        .unwrap()
        .limits = Some(HashMap::from([("cpu".to_string(), "2".to_string())]));
    validate(Some("resize"), &old, &limit).await.unwrap();
    // A node declaring the feature takes the resize.
    validate(
        Some("resize"),
        &pod("able", 1, "1", None),
        &pod("able", 2, "2", None),
    )
    .await
    .unwrap();

    let _off = with_feature(Feature::NodeDeclaredFeatures, false);
    validate(Some("resize"), &old, &pod("n", 2, "2", None))
        .await
        .unwrap();
}

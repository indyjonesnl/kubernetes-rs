//! NodeRestriction on Node objects, through the admission chain
//! (`plugin/pkg/admission/noderestriction/admission.go`: `Admit` dispatches
//! `nodes` to `admitNode`, :195-196, :501-566, for CREATE, UPDATE and DELETE).

use std::collections::HashMap;
use std::sync::Arc;

use kubernetes_rs_apiserver_admission::plugins::EnabledForTest;
use kubernetes_rs_apiserver_endpoints::endpoints::handlers::admission::Admission;
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_common::admission::{GroupVersionKind, GroupVersionResource, Operation};
use kubernetes_rs_common::auth::{TokenManager, UserInfo};
use kubernetes_rs_common::authz::AlwaysAllowAuthorizer;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_common::resources::Node;
use kubernetes_rs_storage::{MemoryStorage, StorageBackend};
use serde_json::json;

fn node(name: &str, labels: serde_json::Value) -> Node {
    serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Node",
        "metadata": {"name": name, "labels": labels},
    }))
    .unwrap()
}

async fn write(
    username: &str,
    op: Operation,
    obj: Node,
    old: Option<&Node>,
) -> kubernetes_rs_common::Result<()> {
    let url_name = match op {
        Operation::Create => String::new(),
        _ => obj.metadata.name.clone(),
    };
    write_named(username, &url_name, op, obj, old).await
}

async fn write_named(
    username: &str,
    url_name: &str,
    op: Operation,
    obj: Node,
    old: Option<&Node>,
) -> kubernetes_rs_common::Result<()> {
    let state = ApiServerState::new(
        Arc::new(StorageBackend::Memory(Arc::new(MemoryStorage::new()))),
        Arc::new(TokenManager::new(b"secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
        true,
    );
    let kind = GroupVersionKind {
        group: String::new(),
        version: "v1".into(),
        kind: "Node".into(),
    };
    let resource = GroupVersionResource {
        group: String::new(),
        version: "v1".into(),
        resource: "nodes".into(),
    };
    let user = UserInfo {
        username: username.into(),
        uid: String::new(),
        groups: vec!["system:nodes".into()],
        extra: HashMap::new(),
    };
    let admission = Admission {
        state: &state,
        kind: &kind,
        resource: &resource,
        subresource: None,
        namespace: None,
        name: url_name,
        user: &user,
        dry_run: false,
        forbid_create: false,
        options: Default::default(),
    };
    match op {
        Operation::Delete => admission.admit_delete(&obj).await,
        op => admission.admit(op, obj, old).await.map(|_| ()),
    }
}

#[tokio::test]
async fn a_node_is_restricted_to_its_own_node_object() {
    let _g = EnabledForTest::new(&["NodeRestriction"]);
    let other = node("other", json!({}));
    for (op, old) in [
        (Operation::Create, None),
        (Operation::Update, Some(&other)),
        (Operation::Delete, None),
    ] {
        let err = write("system:node:mine", op, other.clone(), old)
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains(r#"node "mine" is not allowed to modify node "other""#),
            "{err}"
        );
    }
}

#[tokio::test]
async fn a_node_may_not_label_itself_into_restricted_namespaces() {
    let _g = EnabledForTest::new(&["NodeRestriction"]);
    let old = node("mine", json!({}));
    let new = node("mine", json!({"node-restriction.kubernetes.io/a": "b"}));
    let err = write("system:node:mine", Operation::Update, new, Some(&old))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("modify labels"), "{err}");
    write("system:node:mine", Operation::Create, old, None)
        .await
        .unwrap();
}

#[tokio::test]
async fn an_unnamed_node_user_is_refused() {
    let _g = EnabledForTest::new(&["NodeRestriction"]);
    let err = write(
        "system:node:",
        Operation::Create,
        node("mine", json!({})),
        None,
    )
    .await
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("could not determine node from user"),
        "{err}"
    );
}

/// DELETECOLLECTION has no request name (delete.go:327), so `admitNode`
/// refuses it even for the node's own object (admission.go:501-504).
#[tokio::test]
async fn a_node_may_not_delete_a_collection_of_nodes() {
    let _g = EnabledForTest::new(&["NodeRestriction"]);
    let err = write_named(
        "system:node:mine",
        "",
        Operation::Delete,
        node("mine", json!({})),
        None,
    )
    .await
    .unwrap_err();
    assert!(
        err.to_string()
            .contains(r#"node "mine" is not allowed to modify node """#),
        "{err}"
    );
}

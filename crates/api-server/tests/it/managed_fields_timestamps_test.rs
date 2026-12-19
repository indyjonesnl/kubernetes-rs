//! A write that changes only `managedFields[].time` is reverted to the stored
//! object, so it is no write at all
//! (`fieldmanager.IgnoreManagedFieldsTimestampsTransformer`, equality.go:112-197,
//! called from `Store.Update`, store.go:757-761).
//!
//! Wire ports of `TestNoopChangeCreationTime` and `TestNoOpUpdateSameResourceVersion`
//! (`test/integration/apiserver/apply/apply_test.go:162,499`).

use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::{json, Value};
use std::time::Duration;

const CM: &str = "/api/v1/namespaces/default/configmaps";

fn config_map() -> Value {
    json!({
        "apiVersion": "v1", "kind": "ConfigMap",
        "metadata": {"name": "myconfig"},
        "data": {"key": "value"},
    })
}

async fn apply(s: &TestApiServer, body: &Value) -> Value {
    let (st, v) = s
        .send(
            "PATCH",
            &format!("{CM}/myconfig?fieldManager=apply_test"),
            Some("application/apply-patch+yaml"),
            Some(body),
        )
        .await;
    assert!(st.is_success(), "{st}: {v}");
    v
}

/// Managed-fields times are second-precision, so wait until the clock moves on.
async fn next_second() {
    tokio::time::sleep(Duration::from_millis(1200)).await;
}

/// Applying the same configuration again changes nothing but the entry's
/// time; the object, its `managedFields` time and its resourceVersion are
/// unchanged.
#[tokio::test]
async fn a_no_op_apply_keeps_the_stored_object() {
    let s = TestApiServer::new();
    let first = apply(&s, &config_map()).await;
    assert!(first["metadata"]["managedFields"][0]["time"].is_string());
    next_second().await;
    let second = apply(&s, &config_map()).await;
    assert_eq!(first, second);
}

/// PUT of the object just read is no change either.
#[tokio::test]
async fn putting_back_the_object_just_read_keeps_the_resource_version() {
    let s = TestApiServer::new();
    apply(&s, &config_map()).await;
    next_second().await;
    let (_, read) = s.get(&format!("{CM}/myconfig")).await;
    let (st, put) = s.put(&format!("{CM}/myconfig"), &read).await;
    assert!(st.is_success(), "{st}: {put}");
    assert_eq!(
        put["metadata"]["resourceVersion"],
        read["metadata"]["resourceVersion"]
    );
    assert_eq!(
        put["metadata"]["managedFields"],
        read["metadata"]["managedFields"]
    );
}

/// A real change still moves the time forward: the transformer only reverts
/// timestamps when the rest of the object is equal.
#[tokio::test]
async fn a_real_change_keeps_the_new_timestamp() {
    let s = TestApiServer::new();
    let first = apply(&s, &config_map()).await;
    next_second().await;
    let mut changed = config_map();
    changed["data"]["key"] = json!("other");
    let second = apply(&s, &changed).await;
    assert_ne!(
        first["metadata"]["resourceVersion"],
        second["metadata"]["resourceVersion"]
    );
    assert_ne!(
        first["metadata"]["managedFields"][0]["time"],
        second["metadata"]["managedFields"][0]["time"]
    );
}

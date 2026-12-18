//! `spec.serviceAccount` (`DeprecatedServiceAccount`) is an alias of
//! `spec.serviceAccountName`
//! (`pkg/apis/core/v1/conversion.go:303-304` encode, `:349-372` decode).

use kubernetes_rs_storage::{build_key, Storage};
use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::{json, Value};

async fn server() -> TestApiServer {
    let s = TestApiServer::new();
    for name in ["foo", "bar"] {
        s.storage
            .create(
                &build_key("serviceaccounts", Some("ns"), name),
                &json!({"apiVersion": "v1", "kind": "ServiceAccount",
                        "metadata": {"name": name, "namespace": "ns", "uid": format!("{name}-uid")}}),
            )
            .await
            .unwrap();
    }
    s
}

async fn create_pod(s: &TestApiServer, name: &str, sa: Value) -> Value {
    let mut spec = json!({"containers": [{"name": "c", "image": "busybox"}]});
    for (k, v) in sa.as_object().unwrap() {
        spec[k] = v.clone();
    }
    let (st, v) = s
        .post(
            "/api/v1/namespaces/ns/pods",
            &json!({"apiVersion": "v1", "kind": "Pod",
                    "metadata": {"name": name, "namespace": "ns"}, "spec": spec}),
        )
        .await;
    assert_eq!(st.as_u16(), 201, "{v}");
    v
}

/// A pod created with only the alias runs as that account, and both fields
/// are echoed and stored.
#[tokio::test]
async fn the_alias_alone_sets_the_service_account() {
    let s = server().await;
    let v = create_pod(&s, "p1", json!({"serviceAccount": "foo"})).await;
    assert_eq!(v["spec"]["serviceAccountName"], "foo", "{v}");
    assert_eq!(v["spec"]["serviceAccount"], "foo", "{v}");

    let (st, got) = s.get("/api/v1/namespaces/ns/pods/p1").await;
    assert_eq!(st.as_u16(), 200);
    assert_eq!(got["spec"]["serviceAccountName"], "foo");
    assert_eq!(got["spec"]["serviceAccount"], "foo");
}

/// "If both are specified, ServiceAccountName (the new field) wins"
/// (`conversion.go:353-358`), and the alias then follows it.
#[tokio::test]
async fn the_name_wins_when_both_are_set() {
    let s = server().await;
    let v = create_pod(
        &s,
        "p2",
        json!({"serviceAccountName": "foo", "serviceAccount": "bar"}),
    )
    .await;
    assert_eq!(v["spec"]["serviceAccountName"], "foo", "{v}");
    assert_eq!(v["spec"]["serviceAccount"], "foo", "{v}");
}

/// With neither set the ServiceAccount admission plugin picks `default`, and
/// the alias is emitted as the name on output.
#[tokio::test]
async fn the_defaulted_name_is_echoed_as_the_alias() {
    let s = server().await;
    let v = create_pod(&s, "p3", json!({})).await;
    assert_eq!(v["spec"]["serviceAccountName"], "default", "{v}");
    assert_eq!(v["spec"]["serviceAccount"], "default", "{v}");
}

/// An explicit empty name is never serialised (`json:",omitempty"`).
#[tokio::test]
async fn an_empty_name_is_omitted() {
    let s = server().await;
    let (st, v) = s
        .post(
            "/api/v1/namespaces/ns/podtemplates",
            &json!({"apiVersion": "v1", "kind": "PodTemplate",
                    "metadata": {"name": "t", "namespace": "ns"},
                    "template": {"spec": {"serviceAccountName": "",
                        "containers": [{"name": "c", "image": "busybox"}]}}}),
        )
        .await;
    assert_eq!(st.as_u16(), 201, "{v}");
    let spec = v["template"]["spec"].as_object().unwrap();
    assert!(!spec.contains_key("serviceAccountName"), "{v}");
    assert!(!spec.contains_key("serviceAccount"), "{v}");
}

/// The storage codec converts on decode, so GET serves both fields for an
/// object stored with only one of them.
#[tokio::test]
async fn a_stored_object_is_converted_on_read() {
    let s = server().await;
    for (name, field) in [("old1", "serviceAccountName"), ("old2", "serviceAccount")] {
        let mut spec = json!({"containers": [{"name": "c", "image": "busybox"}]});
        spec[field] = json!("foo");
        s.storage
            .create(
                &build_key("pods", Some("ns"), name),
                &json!({"apiVersion": "v1", "kind": "Pod",
                        "metadata": {"name": name, "namespace": "ns", "uid": name},
                        "spec": spec}),
            )
            .await
            .unwrap();
        let (st, got) = s.get(&format!("/api/v1/namespaces/ns/pods/{name}")).await;
        assert_eq!(st.as_u16(), 200, "{got}");
        assert_eq!(got["spec"]["serviceAccountName"], "foo", "{got}");
        assert_eq!(got["spec"]["serviceAccount"], "foo", "{got}");
    }
}

//! Unsafe deletion of corrupt objects (`AllowUnsafeMalformedObjectDeletion`):
//! `endpoints/handlers/delete.go` and
//! `registry/generic/registry/corrupt_obj_deleter.go` (release-1.35), after
//! `corrupt_obj_deleter_test.go`.

use std::sync::Arc;

use async_trait::async_trait;
use axum::http::StatusCode;
use kubernetes_rs_common::auth::UserInfo;
use kubernetes_rs_common::authz::{Authorizer, Decision, RequestAttributes, UserRulesOutcome};
use kubernetes_rs_common::Result;
use kubernetes_rs_storage::Storage;
use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::json;

const UNSAFE: &str = "ignoreStoreReadErrorWithClusterBreakingPotential";
const CONFIGMAPS: &str = "/api/v1/namespaces/ns1/configmaps";

/// Everything but the unsafe delete verb.
struct NoUnsafeVerb;

#[async_trait]
impl Authorizer for NoUnsafeVerb {
    async fn authorize(&self, a: &RequestAttributes) -> Result<Decision> {
        Ok(if a.verb == "unsafe-delete-ignore-read-errors" {
            Decision::Deny(format!("no at version {}", a.api_version))
        } else {
            Decision::Allow
        })
    }
    async fn get_user_rules_outcome(&self, _: &UserInfo, _: &str) -> Result<UserRulesOutcome> {
        Ok(UserRulesOutcome::default())
    }
}

/// The gate set for one test and put back to its default (off) when it ends,
/// as `featuregatetesting.SetFeatureGateDuringTest` does. The registry is
/// process-wide, so every test here is `#[serial_test::serial]`.
struct Gate;

impl Drop for Gate {
    fn drop(&mut self) {
        set_gate(false);
    }
}

fn set_gate(on: bool) {
    kubernetes_rs_common::feature_gates::set_from_map(&[(
        "AllowUnsafeMalformedObjectDeletion".to_string(),
        on,
    )])
    .unwrap()
}

fn gate(on: bool) -> Gate {
    set_gate(on);
    Gate
}

/// A ConfigMap the store cannot decode.
async fn put_corrupt(s: &TestApiServer) {
    let value = json!({"metadata": {"name": "bad", "namespace": "ns1"}, "data": 5,
        "apiVersion": "v1", "kind": "ConfigMap"});
    s.storage
        .create("/registry/configmaps/ns1/bad", &value)
        .await
        .unwrap();
}

async fn put_readable(s: &TestApiServer) {
    let cm = json!({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "good"}});
    let (status, body) = s.post(CONFIGMAPS, &cm).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
}

#[tokio::test]
#[serial_test::serial]
async fn a_corrupt_object_is_deleted_only_on_request() {
    let _gate = gate(true);
    let s = TestApiServer::new();
    put_corrupt(&s).await;

    let (status, body) = s.get(&format!("{CONFIGMAPS}/bad")).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    let message = body["message"].as_str().unwrap();
    assert!(
        message.starts_with(
            "Internal error occurred: StorageError: corrupt object, Code: 7, \
             Key: /registry/configmaps/ns1/bad,"
        ),
        "{message}"
    );
    let (status, body) = s.delete(&format!("{CONFIGMAPS}/bad")).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");

    let (status, body) = s.delete(&format!("{CONFIGMAPS}/bad?{UNSAFE}=true")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "Success", "{body}");
    assert_eq!(body["details"], json!({"name": "bad", "kind": "ConfigMap"}));
    let (status, _) = s.get(&format!("{CONFIGMAPS}/bad")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
#[serial_test::serial]
async fn a_readable_object_is_refused_the_unsafe_delete() {
    let _gate = gate(true);
    let s = TestApiServer::new();
    put_readable(&s).await;

    let (status, body) = s.delete(&format!("{CONFIGMAPS}/good?{UNSAFE}=true")).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(
        body["message"],
        format!(
            "configmaps \"good\" is invalid: {UNSAFE}: Invalid value: true: is exclusively \
             used to delete corrupt object(s), try again by removing this option"
        )
    );
    let (status, _) = s.get(&format!("{CONFIGMAPS}/good")).await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
#[serial_test::serial]
async fn the_unsafe_delete_needs_its_own_verb() {
    let _gate = gate(true);
    let s = TestApiServer::builder()
        .authorizer(Arc::new(NoUnsafeVerb))
        .build();
    put_corrupt(&s).await;

    let (status, body) = s.delete(&format!("{CONFIGMAPS}/bad?{UNSAFE}=true")).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(
        body["message"],
        "configmaps \"bad\" is forbidden: not permitted to do \
         \"unsafe-delete-ignore-read-errors\", reason: no at version v1"
    );
}

/// The `create` check of an update that creates names the served version too
/// (update.go:192-203, `APIVersion: scope.Resource.Version`).
#[tokio::test]
async fn an_update_that_creates_is_authorized_at_the_served_version() {
    struct NoCreate;

    #[async_trait]
    impl Authorizer for NoCreate {
        async fn authorize(&self, a: &RequestAttributes) -> Result<Decision> {
            Ok(if a.verb == "create" {
                Decision::Deny(format!("no create at version {}", a.api_version))
            } else {
                Decision::Allow
            })
        }
        async fn get_user_rules_outcome(&self, _: &UserInfo, _: &str) -> Result<UserRulesOutcome> {
            Ok(UserRulesOutcome::default())
        }
    }

    let s = TestApiServer::builder()
        .authorizer(Arc::new(NoCreate))
        .build();
    let lease = json!({"apiVersion": "coordination.k8s.io/v1", "kind": "Lease",
        "metadata": {"name": "l", "namespace": "ns1"}});
    let (status, body) = s
        .put(
            "/apis/coordination.k8s.io/v1/namespaces/ns1/leases/l",
            &lease,
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(
        body["message"]
            .as_str()
            .unwrap()
            .contains("no create at version v1"),
        "{body}"
    );
}

#[tokio::test]
#[serial_test::serial]
async fn deletecollection_refuses_the_option() {
    let _gate = gate(true);
    let s = TestApiServer::new();

    let (status, body) = s.delete(&format!("{CONFIGMAPS}?{UNSAFE}=true")).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(
        body["message"]
            .as_str()
            .unwrap()
            .contains("is not allowed with DELETECOLLECTION"),
        "{body}"
    );
}

/// Without the gate the option is dropped (delete.go:128-130).
#[tokio::test]
#[serial_test::serial]
async fn without_the_gate_the_option_is_ignored() {
    let _gate = gate(false);
    let s = TestApiServer::new();
    put_readable(&s).await;

    let (status, body) = s.delete(&format!("{CONFIGMAPS}/good?{UNSAFE}=true")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

/// The unsafe delete reaches the storage with `IgnoreStoreReadError`, so a
/// value no key can decrypt is removed; an ordinary delete leaves it stored.
#[cfg(feature = "sqlite")]
#[tokio::test]
#[serial_test::serial]
async fn an_undecryptable_object_survives_all_but_the_unsafe_delete() {
    use kubernetes_rs_common::storage_value::{
        aes, new_prefix_transformers, Error as TransformError, PrefixTransformer, Transformer,
    };
    use kubernetes_rs_storage::rhino::RhinoStorage;
    use kubernetes_rs_storage::transform::{StaticTransformers, TransformerHandle};
    use kubernetes_rs_storage::StorageBackend;

    async fn api(db: &str, key_byte: u8) -> TestApiServer {
        let block = aes::new_cipher(&[key_byte; 32]).unwrap();
        let chain: Arc<dyn Transformer> = Arc::from(new_prefix_transformers(
            Some(TransformError::new("no matching prefix found")),
            vec![PrefixTransformer {
                prefix: b"k8s:enc:aesgcm:v1:".to_vec(),
                transformer: aes::new_gcm_transformer(&block).unwrap(),
            }],
        ));
        let overrides = [(("*".to_string(), "*".to_string()), chain)].into();
        let handle = TransformerHandle::new(Arc::new(StaticTransformers::new(overrides)));
        let storage = RhinoStorage::with_transformers(db, handle).await.unwrap();
        TestApiServer::builder()
            .backend(Arc::new(StorageBackend::Sqlite(storage)))
            .build()
    }

    let _gate = gate(true);
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("k.db").to_string_lossy().into_owned();
    let classes = "/apis/scheduling.k8s.io/v1/priorityclasses";
    let uri = format!("{classes}/high");
    let class = json!({"apiVersion": "scheduling.k8s.io/v1", "kind": "PriorityClass",
        "metadata": {"name": "high"}, "value": 1000});
    let (status, body) = api(&db, 1).await.post(classes, &class).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    let s = api(&db, 2).await;
    let (status, body) = s.delete(&uri).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    let (status, body) = s.get(&uri).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");

    let (status, body) = s.delete(&format!("{uri}?{UNSAFE}=true")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = s.get(&uri).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
}

const CRDS: &str = "/apis/apiextensions.k8s.io/v1/customresourcedefinitions";
const CRD: &str = "widgets.stable.example.com";
const WIDGETS: &str = "/apis/stable.example.com/v1/namespaces/default/widgets";
const WIDGET_PREFIX: &str = "/registry/stable_example_com_widgets/default";

async fn install_widgets(s: &TestApiServer) {
    let crd = json!({
        "apiVersion": "apiextensions.k8s.io/v1",
        "kind": "CustomResourceDefinition",
        "metadata": {"name": CRD},
        "spec": {
            "group": "stable.example.com",
            "scope": "Namespaced",
            "names": {"plural": "widgets", "kind": "Widget"},
            "versions": [{"name": "v1", "served": true, "storage": true, "schema": {
                "openAPIV3Schema": {"type": "object",
                    "x-kubernetes-preserve-unknown-fields": true}}}]
        }
    });
    let (status, body) = s.post(CRDS, &crd).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    s.wait_crd_established(CRD).await;
}

/// A stored value no decoder takes for an object.
async fn put_undecodable(s: &TestApiServer, key: &str) {
    s.storage.create(key, &json!([1])).await.unwrap();
}

fn refused_readable(resource: &str, name: &str) -> String {
    format!(
        "{resource} \"{name}\" is invalid: {UNSAFE}: Invalid value: true: is exclusively \
         used to delete corrupt object(s), try again by removing this option"
    )
}

/// A corrupt object at `uri` fails GET and DELETE and goes with the unsafe one.
async fn assert_only_the_unsafe_delete_removes(s: &TestApiServer, uri: &str) {
    for (status, body) in [s.get(uri).await, s.delete(uri).await] {
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
        assert!(
            body["message"].as_str().unwrap().contains("corrupt object"),
            "{body}"
        );
    }
    let (status, body) = s.delete(&format!("{uri}?{UNSAFE}=true")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "Success", "{body}");
    let (status, body) = s.get(uri).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
}

#[tokio::test]
#[serial_test::serial]
async fn a_corrupt_custom_resource_is_deleted_only_on_request() {
    let _gate = gate(true);
    let s = TestApiServer::new();
    install_widgets(&s).await;
    put_undecodable(&s, &format!("{WIDGET_PREFIX}/bad")).await;

    assert_only_the_unsafe_delete_removes(&s, &format!("{WIDGETS}/bad")).await;
}

#[tokio::test]
#[serial_test::serial]
async fn a_readable_custom_resource_is_refused_the_unsafe_delete() {
    let _gate = gate(true);
    let s = TestApiServer::new();
    install_widgets(&s).await;
    let widget = json!({"apiVersion": "stable.example.com/v1", "kind": "Widget",
        "metadata": {"name": "good"}});
    let (status, body) = s.post(WIDGETS, &widget).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    let uri = format!("{WIDGETS}/good");
    let (status, body) = s.delete(&format!("{uri}?{UNSAFE}=true")).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(
        body["message"],
        refused_readable("widgets.stable.example.com", "good")
    );
    let (status, body) = s.get(&uri).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[tokio::test]
#[serial_test::serial]
async fn the_unsafe_delete_of_a_custom_resource_needs_its_own_verb() {
    let _gate = gate(true);
    let s = TestApiServer::builder()
        .authorizer(Arc::new(NoUnsafeVerb))
        .build();
    install_widgets(&s).await;
    let key = format!("{WIDGET_PREFIX}/bad");
    put_undecodable(&s, &key).await;

    let (status, body) = s.delete(&format!("{WIDGETS}/bad?{UNSAFE}=true")).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(
        body["message"]
            .as_str()
            .unwrap()
            .contains("no at version v1"),
        "{body}"
    );
    assert!(s.storage.get::<serde_json::Value>(&key).await.is_ok());
}

#[tokio::test]
#[serial_test::serial]
async fn a_corrupt_crd_is_deleted_only_on_request() {
    let _gate = gate(true);
    let s = TestApiServer::new();
    let name = "bad.stable.example.com";
    put_undecodable(
        &s,
        &kubernetes_rs_storage::build_key("customresourcedefinitions", None, name),
    )
    .await;

    assert_only_the_unsafe_delete_removes(&s, &format!("{CRDS}/{name}")).await;
}

#[tokio::test]
#[serial_test::serial]
async fn a_readable_crd_is_refused_the_unsafe_delete() {
    let _gate = gate(true);
    let s = TestApiServer::new();
    install_widgets(&s).await;

    let uri = format!("{CRDS}/{CRD}");
    let (status, body) = s.delete(&format!("{uri}?{UNSAFE}=true")).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(
        body["message"],
        refused_readable("customresourcedefinitions.apiextensions.k8s.io", CRD)
    );
    let (status, body) = s.get(&uri).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

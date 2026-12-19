//! `TableOptions.includeObject` on `as=Table` responses
//! (`asTable`, `endpoints/handlers/response.go:372-410`): `Metadata` (also the
//! default) embeds a `PartialObjectMetadata`, `Object` the whole object, `None`
//! nothing, and any other value is a 400.

use axum::http::StatusCode;
use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::{json, Value};

const ACCEPT: &str = "application/json;as=Table;v=v1;g=meta.k8s.io";
const CMS: &str = "/api/v1/namespaces/default/configmaps";
const PODS: &str = "/api/v1/namespaces/default/pods";

async fn table(api: &TestApiServer, uri: &str) -> (StatusCode, Value) {
    let (status, _, _, body) = api
        .send_with_headers("GET", uri, &[("Accept", ACCEPT)], None)
        .await;
    (status, body)
}

async fn seed(api: &TestApiServer) {
    let (st, v) = api
        .post(
            CMS,
            &json!({"apiVersion": "v1", "kind": "ConfigMap",
                "metadata": {"name": "c1", "labels": {"k": "v"}}, "data": {"a": "b"}}),
        )
        .await;
    assert_eq!(st, StatusCode::CREATED, "{v}");
}

fn row_object(t: &Value) -> &Value {
    &t["rows"][0]["object"]
}

/// Unset is `Metadata`: a PartialObjectMetadata without the object's data.
#[tokio::test]
async fn the_default_embeds_only_the_metadata() {
    let api = TestApiServer::new();
    seed(&api).await;
    let (st, t) = table(&api, CMS).await;
    assert_eq!(st, StatusCode::OK, "{t}");
    let o = row_object(&t);
    assert_eq!(o["kind"], "PartialObjectMetadata", "{t}");
    assert_eq!(o["apiVersion"], "meta.k8s.io/v1", "{t}");
    assert_eq!(o["metadata"]["name"], "c1");
    assert_eq!(o["metadata"]["labels"]["k"], "v");
    assert!(
        o.get("data").is_none(),
        "no data in a PartialObjectMetadata: {t}"
    );
}

#[tokio::test]
async fn include_object_metadata_is_the_default() {
    let api = TestApiServer::new();
    seed(&api).await;
    let (_, default) = table(&api, CMS).await;
    let (st, meta) = table(&api, &format!("{CMS}?includeObject=Metadata")).await;
    assert_eq!(st, StatusCode::OK, "{meta}");
    assert_eq!(row_object(&meta), row_object(&default));
}

/// `Object` keeps the whole object (what `kubectl get --sort-by` asks for).
#[tokio::test]
async fn include_object_object_embeds_the_whole_object() {
    let api = TestApiServer::new();
    seed(&api).await;
    let (st, t) = table(&api, &format!("{CMS}?includeObject=Object")).await;
    assert_eq!(st, StatusCode::OK, "{t}");
    let o = row_object(&t);
    assert_eq!(o["kind"], "ConfigMap", "{t}");
    assert_eq!(o["data"]["a"], "b");
}

#[tokio::test]
async fn include_object_none_omits_the_object() {
    let api = TestApiServer::new();
    seed(&api).await;
    let (st, t) = table(&api, &format!("{CMS}?includeObject=None")).await;
    assert_eq!(st, StatusCode::OK, "{t}");
    assert!(t["rows"][0].get("object").is_none(), "{t}");
    assert!(t["rows"][0]["cells"]
        .as_array()
        .is_some_and(|c| !c.is_empty()));
}

/// `errors.NewBadRequest("unrecognized includeObject value: %q")`, reached
/// from the row loop.
#[tokio::test]
async fn an_unrecognized_value_is_a_bad_request() {
    let api = TestApiServer::new();
    seed(&api).await;
    let (st, t) = table(&api, &format!("{CMS}?includeObject=Everything")).await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{t}");
    assert_eq!(t["reason"], "BadRequest", "{t}");
    assert_eq!(
        t["message"], "unrecognized includeObject value: \"Everything\"",
        "{t}"
    );
}

/// The `default:` case is inside the row loop, so a Table without rows never
/// reaches it.
#[tokio::test]
async fn an_unrecognized_value_with_no_rows_is_not_an_error() {
    let api = TestApiServer::new();
    let (st, t) = table(&api, &format!("{CMS}?includeObject=Everything")).await;
    assert_eq!(st, StatusCode::OK, "{t}");
    assert_eq!(t["rows"], json!([]), "{t}");
}

/// A single GET is a one-row Table and follows the same policy.
#[tokio::test]
async fn a_single_get_follows_the_policy_too() {
    let api = TestApiServer::new();
    seed(&api).await;
    let (_, t) = table(&api, &format!("{CMS}/c1")).await;
    assert_eq!(row_object(&t)["kind"], "PartialObjectMetadata", "{t}");
    let (_, t) = table(&api, &format!("{CMS}/c1?includeObject=Object")).await;
    assert_eq!(row_object(&t)["data"]["a"], "b", "{t}");
}

/// Kinds whose list handler builds its own Table (Pods) get the policy as well.
#[tokio::test]
async fn a_handler_built_pod_table_follows_the_policy() {
    let api = TestApiServer::new();
    let (st, v) = api
        .post(
            PODS,
            &json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "p1"},
                "spec": {"containers": [{"name": "c", "image": "nginx"}]}}),
        )
        .await;
    assert_eq!(st, StatusCode::CREATED, "{v}");
    let (_, t) = table(&api, PODS).await;
    assert_eq!(row_object(&t)["kind"], "PartialObjectMetadata", "{t}");
    assert!(row_object(&t).get("spec").is_none(), "{t}");
    let (_, t) = table(&api, &format!("{PODS}?includeObject=Object")).await;
    assert_eq!(
        row_object(&t)["spec"]["containers"][0]["image"],
        "nginx",
        "{t}"
    );
}

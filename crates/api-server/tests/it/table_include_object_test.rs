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

/// `optionsForTransform` runs `ValidateTableOptions` before any conversion, so
/// an unknown value fails with or without rows (upstream
/// `test/integration/apiserver` "verify error on invalid transform parameter").
#[tokio::test]
async fn an_unrecognized_value_is_a_bad_request() {
    let api = TestApiServer::new();
    for seeded in [false, true] {
        if seeded {
            seed(&api).await;
        }
        let (st, t) = table(&api, &format!("{CMS}?includeObject=Everything")).await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{t}");
        assert_eq!(t["reason"], "BadRequest", "{t}");
        assert_eq!(
            t["message"],
            "Unable to convert to Table as requested: includeObject: Invalid value: \"Everything\": \
             must be 'Metadata', 'Object', 'None', or empty",
            "{t}"
        );
    }
}

/// `asTable` stamps the negotiated group version on the Table and on the partial
/// row objects; `asPartialObjectMetadata(List)` does the same.
#[tokio::test]
async fn a_v1beta1_conversion_is_v1beta1() {
    let api = TestApiServer::new();
    seed(&api).await;
    for uri in [CMS.to_string(), format!("{CMS}/c1"), PODS.to_string()] {
        let (st, _, _, t) = api
            .send_with_headers(
                "GET",
                &uri,
                &[(
                    "Accept",
                    "application/json;as=Table;v=v1beta1;g=meta.k8s.io",
                )],
                None,
            )
            .await;
        assert_eq!(st, StatusCode::OK, "{t}");
        assert_eq!(t["apiVersion"], "meta.k8s.io/v1beta1", "{uri}: {t}");
        if let Some(o) = t["rows"].get(0).map(|r| &r["object"]) {
            assert_eq!(o["apiVersion"], "meta.k8s.io/v1beta1", "{uri}: {t}");
        }
    }
    let (_, _, _, p) = api
        .send_with_headers(
            "GET",
            &format!("{CMS}/c1"),
            &[(
                "Accept",
                "application/json;as=PartialObjectMetadata;v=v1beta1;g=meta.k8s.io",
            )],
            None,
        )
        .await;
    assert_eq!(p["apiVersion"], "meta.k8s.io/v1beta1", "{p}");
}

/// `meta.CommonAccessor`: a single object's Table carries its resourceVersion.
#[tokio::test]
async fn a_single_object_table_has_the_object_resource_version() {
    let api = TestApiServer::new();
    seed(&api).await;
    let (_, t) = table(&api, &format!("{CMS}/c1?includeObject=Object")).await;
    assert_eq!(
        t["metadata"]["resourceVersion"],
        row_object(&t)["metadata"]["resourceVersion"],
        "{t}"
    );
    assert!(t["metadata"]["resourceVersion"].is_string(), "{t}");
}

/// `doTransformObject` returns a `*metav1.Status` as it is.
#[tokio::test]
async fn a_status_response_is_not_turned_into_a_table() {
    let api = TestApiServer::new();
    let (st, v) = api
        .post(
            "/api/v1/namespaces/default/secrets",
            &json!({"apiVersion": "v1", "kind": "Secret", "metadata": {"name": "s1"}}),
        )
        .await;
    assert_eq!(st, StatusCode::CREATED, "{v}");
    let (st, _, _, out) = api
        .send_with_headers(
            "DELETE",
            "/api/v1/namespaces/default/secrets/s1",
            &[("Accept", ACCEPT)],
            None,
        )
        .await;
    assert_eq!(st, StatusCode::OK, "{out}");
    assert_ne!(out["kind"], "Table", "{out}");
}

// --- watch (`watchEmbeddedEncoder`) ---

async fn watch_events(api: &TestApiServer, uri: &str, accept: &str, count: usize) -> Vec<Value> {
    use axum::body::Body;
    use axum::http::Request;
    use futures::StreamExt;
    use std::time::Duration;
    use tower::ServiceExt;

    let req = Request::builder()
        .method("GET")
        .uri(uri)
        .header("accept", accept)
        .body(Body::empty())
        .unwrap();
    let resp = tokio::time::timeout(Duration::from_secs(5), api.router.clone().oneshot(req))
        .await
        .expect("watch response headers")
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let mut stream = resp.into_body().into_data_stream();
    let mut buf = String::new();
    let mut events = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        while events.len() < count {
            let chunk = stream.next().await.expect("stream ended").expect("chunk");
            buf.push_str(&String::from_utf8_lossy(&chunk));
            while let Some(i) = buf.find('\n') {
                let line: String = buf.drain(..=i).collect();
                if let Ok(v) = serde_json::from_str(line.trim()) {
                    events.push(v);
                }
            }
        }
    })
    .await
    .expect("watch events");
    events
}

async fn seed_two(api: &TestApiServer) {
    seed(api).await;
    let (st, v) = api
        .post(
            CMS,
            &json!({"apiVersion": "v1", "kind": "ConfigMap",
                "metadata": {"name": "c2"}, "data": {"a": "b"}}),
        )
        .await;
    assert_eq!(st, StatusCode::CREATED, "{v}");
}

/// Upstream `expectTableV1WatchEvents`: each event is a one-row Table, only the
/// first has column definitions, and the row follows `includeObject`.
#[tokio::test]
async fn a_table_watch_converts_every_event() {
    let api = TestApiServer::new();
    seed_two(&api).await;
    for (version, policy) in [
        ("v1", ""),
        ("v1beta1", "Metadata"),
        ("v1", "Object"),
        ("v1", "None"),
    ] {
        let events = watch_events(
            &api,
            &format!("{CMS}?watch=true&includeObject={policy}"),
            &format!("application/json;as=Table;v={version};g=meta.k8s.io"),
            2,
        )
        .await;
        for (i, event) in events.iter().enumerate() {
            assert_eq!(event["type"], "ADDED", "{event}");
            let t = &event["object"];
            assert_eq!(t["kind"], "Table", "{event}");
            assert_eq!(t["apiVersion"], format!("meta.k8s.io/{version}"), "{event}");
            assert!(t["metadata"]["resourceVersion"].is_string(), "{event}");
            if i == 0 {
                assert_eq!(t["columnDefinitions"].as_array().map(Vec::len), Some(3));
            } else {
                assert_eq!(t["columnDefinitions"], Value::Null, "{event}");
            }
            assert_eq!(t["rows"].as_array().map(Vec::len), Some(1), "{event}");
            assert_eq!(t["rows"][0]["cells"].as_array().map(Vec::len), Some(3));
            match policy {
                "None" => assert!(t["rows"][0].get("object").is_none(), "{event}"),
                "Object" => assert_eq!(row_object(t)["data"]["a"], "b", "{event}"),
                _ => {
                    assert_eq!(row_object(t)["kind"], "PartialObjectMetadata", "{event}");
                    assert_eq!(
                        row_object(t)["apiVersion"],
                        format!("meta.k8s.io/{version}")
                    );
                }
            }
        }
    }
}

/// `serveWatchHandler` calls `optionsForTransform` before the stream starts.
#[tokio::test]
async fn a_table_watch_with_an_unrecognized_value_is_a_bad_request() {
    let api = TestApiServer::new();
    let (st, t) = table(&api, &format!("{CMS}?watch=true&includeObject=Everything")).await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{t}");
}

/// A custom resource watch prints the CRD's `additionalPrinterColumns`.
#[tokio::test]
async fn a_custom_resource_table_watch_uses_the_crd_columns() {
    let api = TestApiServer::new();
    let (st, v) = api
        .post(
            "/apis/apiextensions.k8s.io/v1/customresourcedefinitions",
            &json!({"apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition",
                "metadata": {"name": "widgets.stable.example.com"},
                "spec": {"group": "stable.example.com", "scope": "Namespaced",
                    "names": {"plural": "widgets", "kind": "Widget"},
                    "versions": [{"name": "v1", "served": true, "storage": true,
                        "schema": {"openAPIV3Schema": {"type": "object",
                            "x-kubernetes-preserve-unknown-fields": true}},
                        "additionalPrinterColumns": [
                            {"name": "Color", "type": "string", "jsonPath": ".spec.color"}]}]}}),
        )
        .await;
    assert_eq!(st, StatusCode::CREATED, "{v}");
    api.wait_crd_established("widgets.stable.example.com").await;
    let path = "/apis/stable.example.com/v1/namespaces/default/widgets";
    let (st, v) = api
        .post(
            path,
            &json!({"apiVersion": "stable.example.com/v1", "kind": "Widget",
                "metadata": {"name": "w1"}, "spec": {"color": "red"}}),
        )
        .await;
    assert_eq!(st, StatusCode::CREATED, "{v}");

    let events = watch_events(&api, &format!("{path}?watch=true"), ACCEPT, 1).await;
    let t = &events[0]["object"];
    assert_eq!(t["columnDefinitions"][1]["name"], "Color", "{t}");
    assert_eq!(t["rows"][0]["cells"], json!(["w1", "red"]), "{t}");
    assert_eq!(row_object(t)["kind"], "PartialObjectMetadata", "{t}");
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

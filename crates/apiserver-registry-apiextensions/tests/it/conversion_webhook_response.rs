//! What the apiserver accepts from a CRD conversion webhook:
//! `getConvertedObjectsFromResponse`, `validateConvertedObject` and
//! `restoreObjectMeta`
//! (apiextensions-apiserver/pkg/apiserver/conversion/webhook_converter.go).

use kubernetes_rs_admission_webhook::transport::{
    set_transport, TransportFuture, WebhookHttpRequest, WebhookHttpResponse, WebhookTransport,
};
use kubernetes_rs_apiserver_registry_apiextensions::conversion::convert_custom_resources;
use kubernetes_rs_common::resources::{CustomResource, CustomResourceDefinition};
use kubernetes_rs_common::Result;
use kubernetes_rs_storage::memory::MemoryStorage;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

/// Answers with the request's objects at the desired version, then `edit`.
struct Webhook {
    edit: fn(&mut Value),
    requests: Arc<Mutex<Vec<Value>>>,
}

impl WebhookTransport for Webhook {
    fn post_json<'a>(&'a self, req: WebhookHttpRequest<'a>) -> TransportFuture<'a> {
        let review: Value = serde_json::from_slice(&req.body).unwrap();
        self.requests.lock().unwrap().push(review.clone());
        let request = &review["request"];
        let mut objects = request["objects"].clone();
        for object in objects.as_array_mut().unwrap() {
            object["apiVersion"] = request["desiredAPIVersion"].clone();
        }
        let mut answer = json!({
            "apiVersion": review["apiVersion"], "kind": "ConversionReview",
            "response": {"uid": request["uid"], "result": {"status": "Success"},
                         "convertedObjects": objects},
        });
        (self.edit)(&mut answer);
        Box::pin(async move {
            Ok(WebhookHttpResponse {
                status: 200,
                retry_after: None,
                body: serde_json::to_vec(&answer).unwrap(),
            })
        })
    }
}

fn crd(review_versions: &[&str]) -> CustomResourceDefinition {
    let version =
        |name: &str, storage: bool| json!({"name": name, "served": true, "storage": storage});
    serde_json::from_value(json!({
        "apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition",
        "metadata": {"name": "widgets.example.com"},
        "spec": {
            "group": "example.com", "scope": "Namespaced",
            "names": {"plural": "widgets", "kind": "Widget"},
            "versions": [version("v1", true), version("v2", false)],
            "conversion": {"strategy": "Webhook", "webhook": {
                "clientConfig": {"url": "https://webhook.example.com/convert"},
                "conversionReviewVersions": review_versions}},
        },
    }))
    .unwrap()
}

fn widget(name: &str) -> CustomResource {
    serde_json::from_value(json!({
        "apiVersion": "example.com/v1", "kind": "Widget",
        "metadata": {"name": name, "namespace": "default", "uid": format!("uid-{name}"),
                     "resourceVersion": "7", "labels": {"a": "1"}},
        "spec": {"size": 1},
    }))
    .unwrap()
}

/// Convert two widgets to v2 through a webhook whose answer `edit` changes.
async fn convert_with(
    review_versions: &[&str],
    edit: fn(&mut Value),
) -> (Result<Vec<CustomResource>>, Vec<Value>) {
    let requests = Arc::new(Mutex::new(Vec::new()));
    // nextest runs each test in its own process: the first install wins.
    set_transport(Arc::new(Webhook {
        edit,
        requests: requests.clone(),
    }));
    let out = convert_custom_resources(
        &crd(review_versions),
        vec![widget("one"), widget("two")],
        "v2",
        &Arc::new(MemoryStorage::new()),
    )
    .await;
    let requests = requests.lock().unwrap().clone();
    (out, requests)
}

async fn refused(edit: fn(&mut Value), expected: &str) {
    let (out, _) = convert_with(&["v1"], edit).await;
    let error = out.expect_err("the response must be refused").to_string();
    assert!(error.contains(expected), "{error}");
}

fn object(answer: &mut Value, i: usize) -> &mut Value {
    &mut answer["response"]["convertedObjects"][i]
}

#[tokio::test]
async fn a_faithful_answer_is_accepted() {
    let (out, _) = convert_with(&["v1"], |_| {}).await;
    let out = out.unwrap();
    assert_eq!(out.len(), 2);
    assert_eq!(out[1].api_version, "example.com/v2");
    assert_eq!(out[1].metadata.name, "two");
}

#[tokio::test]
async fn another_requests_uid_is_refused() {
    refused(
        |a| a["response"]["uid"] = json!("other"),
        "expected response.uid=",
    )
    .await;
}

#[tokio::test]
async fn another_kind_of_review_is_refused() {
    refused(
        |a| a["kind"] = json!("Other"),
        "expected webhook response of",
    )
    .await;
}

#[tokio::test]
async fn missing_objects_are_refused() {
    refused(
        |a| {
            a["response"]["convertedObjects"]
                .as_array_mut()
                .unwrap()
                .pop();
        },
        "returned 1 objects, expected 2",
    )
    .await;
}

#[tokio::test]
async fn a_wrong_group_version_is_refused() {
    refused(
        |a| object(a, 1)["apiVersion"] = json!("example.com/v1"),
        "invalid groupVersion (expected example.com/v2, received example.com/v1)",
    )
    .await;
}

#[tokio::test]
async fn a_changed_kind_is_refused() {
    refused(
        |a| object(a, 0)["kind"] = json!("Gadget"),
        "invalid kind (expected Widget, received Gadget)",
    )
    .await;
}

#[tokio::test]
async fn a_changed_name_is_refused() {
    refused(
        |a| object(a, 0)["metadata"]["name"] = json!("x"),
        "must have the same name: one != x",
    )
    .await;
}

#[tokio::test]
async fn a_changed_uid_is_refused() {
    refused(
        |a| object(a, 0)["metadata"]["uid"] = json!("x"),
        "must have the same UID: uid-one != x",
    )
    .await;
}

#[tokio::test]
async fn missing_metadata_is_refused() {
    refused(
        |a| {
            object(a, 0).as_object_mut().unwrap().remove("metadata");
        },
        // The name check runs first, as upstream.
        "must have the same name",
    )
    .await;
}

#[tokio::test]
async fn an_invalid_label_is_refused() {
    refused(
        |a| object(a, 0)["metadata"]["labels"] = json!({"a": "not a value"}),
        "metadata.labels",
    )
    .await;
}

/// Only labels and annotations are the webhook's to change.
#[tokio::test]
async fn only_labels_and_annotations_are_taken_from_the_answer() {
    let (out, _) = convert_with(&["v1"], |a| {
        let metadata = &mut object(a, 0)["metadata"];
        metadata["resourceVersion"] = json!("999");
        metadata["labels"] = json!({"b": "2"});
        metadata["annotations"] = json!({"note": "converted"});
    })
    .await;
    let out = out.unwrap();
    let metadata = serde_json::to_value(&out[0].metadata).unwrap();
    assert_eq!(metadata["resourceVersion"], "7", "{metadata}");
    assert_eq!(metadata["labels"], json!({"b": "2"}));
    assert_eq!(metadata["annotations"], json!({"note": "converted"}));
}

/// `createConversionReviewObjects`: the first version the CRD lists that the
/// apiserver knows; v1beta1 answers carry no GVK or UID check.
#[tokio::test]
async fn a_v1beta1_webhook_is_sent_v1beta1() {
    let (out, requests) = convert_with(&["v9", "v1beta1", "v1"], |a| {
        a["response"]["uid"] = json!("");
    })
    .await;
    out.unwrap();
    assert_eq!(requests[0]["apiVersion"], "apiextensions.k8s.io/v1beta1");
}

/// The series of one metric family with these labels.
fn samples(name: &str, labels: &[(&str, &str)]) -> u64 {
    prometheus::default_registry()
        .gather()
        .iter()
        .filter(|family| family.name() == name)
        .flat_map(|family| family.get_metric())
        .filter(|metric| {
            labels.iter().all(|(k, v)| {
                metric
                    .get_label()
                    .iter()
                    .any(|l| l.name() == *k && l.value() == *v)
            })
        })
        .map(|metric| metric.get_histogram().get_sample_count())
        .sum()
}

#[tokio::test]
async fn a_refused_conversion_is_measured_by_failure_type() {
    let (out, _) = convert_with(&["v1"], |a| a["response"]["uid"] = json!("other")).await;
    out.unwrap_err();
    assert_eq!(
        samples(
            "apiserver_conversion_webhook_duration_seconds",
            &[
                ("result", "failure"),
                (
                    "failure_type",
                    "conversion_webhook_malformed_response_failure"
                ),
            ],
        ),
        1
    );
    assert_eq!(
        samples(
            "apiserver_crd_conversion_webhook_duration_seconds",
            &[
                ("crd_name", "widgets.example.com"),
                ("from_version", "v1"),
                ("to_version", "v2"),
                ("succeeded", "false"),
            ],
        ),
        1
    );
}

//! A LIST item and a watch event carry the defaults a GET of the same object
//! does (#6087, #6595).
//!
//! Upstream's storage codec runs the scheme defaulter on every object it
//! decodes (`apimachinery/pkg/runtime/serializer/versioning/versioning.go`
//! `codec.Decode`, `apiserver/pkg/storage/etcd3/store.go` `GetList`), so an
//! object stored without defaults reads the same from GET, LIST and watch
//! (`etcd3/watcher.go` `decodeObj`).

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use kubernetes_rs_common::feature_gates::{with_feature, Feature};
use kubernetes_rs_storage::{build_key, Storage};
use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::{json, Value};
use tower::ServiceExt;

/// What a read adds that is not part of the stored object.
fn normalized(mut object: Value) -> Value {
    if let Some(map) = object.as_object_mut() {
        map.remove("apiVersion");
        map.remove("kind");
    }
    if let Some(meta) = object["metadata"].as_object_mut() {
        meta.remove("resourceVersion");
        meta.remove("selfLink");
    }
    object
}

fn pod_spec() -> Value {
    json!({ "containers": [{ "name": "c", "image": "nginx" }] })
}

fn template() -> Value {
    json!({ "metadata": { "labels": { "a": "b" } }, "spec": pod_spec() })
}

/// `(group path, plural, namespaced, minimal stored body)`.
fn cases() -> Vec<(&'static str, &'static str, bool, Value)> {
    let selector = json!({ "matchLabels": { "a": "b" } });
    let claim = json!({ "devices": { "requests": [
        { "name": "req", "exactly": { "deviceClassName": "class" } }
    ] } });
    let webhook = json!({ "webhooks": [{
        "name": "a.example.com", "clientConfig": { "url": "https://example.com" },
        "sideEffects": "None", "admissionReviewVersions": ["v1"]
    }] });
    let role_ref =
        json!({ "apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": "r" });
    let subjects = json!([{ "kind": "User", "name": "u" }]);
    vec![
        ("api/v1", "pods", true, json!({ "spec": pod_spec() })),
        (
            "api/v1",
            "services",
            true,
            json!({ "spec": { "ports": [{ "port": 80 }] } }),
        ),
        ("api/v1", "secrets", true, json!({})),
        (
            "api/v1",
            "endpoints",
            true,
            json!({ "subsets": [{ "ports": [{ "port": 80 }] }] }),
        ),
        ("api/v1", "nodes", false, json!({})),
        ("api/v1", "namespaces", false, json!({})),
        (
            "api/v1",
            "persistentvolumes",
            false,
            json!({ "spec": { "hostPath": { "path": "/a" } } }),
        ),
        (
            "api/v1",
            "persistentvolumeclaims",
            true,
            json!({ "spec": {} }),
        ),
        (
            "api/v1",
            "podtemplates",
            true,
            json!({ "template": template() }),
        ),
        (
            "api/v1",
            "replicationcontrollers",
            true,
            json!({ "spec": { "template": template() } }),
        ),
        (
            "api/v1",
            "resourcequotas",
            true,
            json!({ "spec": { "hard": { "pods": "1" } }, "status": { "hard": { "pods": "1" } } }),
        ),
        (
            "api/v1",
            "limitranges",
            true,
            json!({ "spec": { "limits": [{ "type": "Container", "max": { "cpu": "1" } }] } }),
        ),
        (
            "apps/v1",
            "daemonsets",
            true,
            json!({ "spec": { "selector": selector, "template": template() } }),
        ),
        (
            "apps/v1",
            "deployments",
            true,
            json!({ "spec": { "selector": selector, "template": template() } }),
        ),
        (
            "apps/v1",
            "replicasets",
            true,
            json!({ "spec": { "selector": selector, "template": template() } }),
        ),
        (
            "apps/v1",
            "statefulsets",
            true,
            json!({ "spec": { "selector": selector, "template": template() } }),
        ),
        (
            "batch/v1",
            "jobs",
            true,
            json!({ "spec": { "template": template() } }),
        ),
        (
            "batch/v1",
            "cronjobs",
            true,
            json!({ "spec": { "schedule": "* * * * *", "jobTemplate": { "spec": { "template": template() } } } }),
        ),
        (
            "autoscaling/v2",
            "horizontalpodautoscalers",
            true,
            json!({ "spec": { "maxReplicas": 2, "scaleTargetRef": { "kind": "Deployment", "name": "d" } } }),
        ),
        (
            "policy/v1",
            "poddisruptionbudgets",
            true,
            json!({ "spec": {} }),
        ),
        (
            "discovery.k8s.io/v1",
            "endpointslices",
            true,
            json!({ "addressType": "IPv4", "ports": [{ "port": 80 }], "endpoints": [] }),
        ),
        (
            "networking.k8s.io/v1",
            "networkpolicies",
            true,
            json!({ "spec": { "podSelector": {}, "ingress": [{ "ports": [{ "port": 80 }] }] } }),
        ),
        (
            "networking.k8s.io/v1",
            "ingressclasses",
            false,
            json!({ "spec": { "controller": "a.example.com/c", "parameters": { "kind": "K", "name": "n" } } }),
        ),
        (
            "scheduling.k8s.io/v1",
            "priorityclasses",
            false,
            json!({ "value": 1 }),
        ),
        (
            "storage.k8s.io/v1",
            "storageclasses",
            false,
            json!({ "provisioner": "p" }),
        ),
        (
            "storage.k8s.io/v1",
            "csidrivers",
            false,
            json!({ "spec": {} }),
        ),
        (
            "resource.k8s.io/v1",
            "resourceclaims",
            true,
            json!({ "spec": claim }),
        ),
        (
            "resource.k8s.io/v1",
            "resourceclaimtemplates",
            true,
            json!({ "spec": { "spec": claim } }),
        ),
        (
            "resource.k8s.io/v1",
            "resourceslices",
            false,
            json!({ "spec": { "driver": "d.example.com", "nodeName": "n", "pool": { "name": "p", "generation": 1, "resourceSliceCount": 1 }, "devices": [{ "name": "x", "taints": [{ "key": "k", "effect": "NoSchedule", "timeAdded": "2026-01-01T00:00:00Z" }] }] } }),
        ),
        (
            "rbac.authorization.k8s.io/v1",
            "rolebindings",
            true,
            json!({ "subjects": subjects, "roleRef": role_ref }),
        ),
        (
            "rbac.authorization.k8s.io/v1",
            "clusterrolebindings",
            false,
            json!({ "subjects": subjects, "roleRef": role_ref }),
        ),
        (
            "flowcontrol.apiserver.k8s.io/v1",
            "flowschemas",
            false,
            json!({ "spec": { "priorityLevelConfiguration": { "name": "p" } } }),
        ),
        (
            "flowcontrol.apiserver.k8s.io/v1",
            "prioritylevelconfigurations",
            false,
            json!({ "spec": { "type": "Limited", "limited": {} } }),
        ),
        (
            "admissionregistration.k8s.io/v1",
            "validatingwebhookconfigurations",
            false,
            webhook.clone(),
        ),
        (
            "admissionregistration.k8s.io/v1",
            "mutatingwebhookconfigurations",
            false,
            webhook,
        ),
        (
            "admissionregistration.k8s.io/v1",
            "validatingadmissionpolicies",
            false,
            json!({ "spec": { "matchConstraints": {}, "validations": [{ "expression": "true" }] } }),
        ),
        (
            "admissionregistration.k8s.io/v1",
            "validatingadmissionpolicybindings",
            false,
            json!({ "spec": { "policyName": "p", "matchResources": {} } }),
        ),
        (
            "admissionregistration.k8s.io/v1beta1",
            "mutatingadmissionpolicies",
            false,
            json!({ "spec": { "matchConstraints": {} } }),
        ),
        (
            "admissionregistration.k8s.io/v1beta1",
            "mutatingadmissionpolicybindings",
            false,
            json!({ "spec": { "policyName": "p", "matchResources": {} } }),
        ),
        (
            "apiregistration.k8s.io/v1",
            "apiservices",
            false,
            json!({ "spec": { "group": "g.example.com", "version": "v1", "groupPriorityMinimum": 1, "versionPriority": 1, "service": { "namespace": "a", "name": "b" } } }),
        ),
    ]
}

/// Writes the case's object straight into storage; returns the group's root
/// path and the collection the object is in.
async fn seed(
    api: &TestApiServer,
    group: &str,
    plural: &str,
    namespaced: bool,
    mut body: Value,
) -> (String, String) {
    let namespace = namespaced.then_some("default");
    let name = "stored-without-defaults";
    body["apiVersion"] = json!(group.trim_start_matches("api/").trim_start_matches("apis/"));
    body["metadata"] = json!({ "name": name, "uid": "u" });
    if let Some(ns) = namespace {
        body["metadata"]["namespace"] = json!(ns);
    }
    api.storage
        .create(&build_key(plural, namespace, name), &body)
        .await
        .unwrap();

    let root = if group.starts_with("api/") {
        format!("/{group}")
    } else {
        format!("/apis/{group}")
    };
    let collection = match namespace {
        Some(ns) => format!("{root}/namespaces/{ns}/{plural}"),
        None => format!("{root}/{plural}"),
    };
    (root, collection)
}

/// The cases whose deprecated `/watch/namespaces/{ns}/` form is served. The
/// forms not listed here or below are the gap tracked in #5746.
const LEGACY_NAMESPACED: &[&str] = &[
    "daemonsets",
    "deployments",
    "endpoints",
    "endpointslices",
    "horizontalpodautoscalers",
    "cronjobs",
    "jobs",
    "limitranges",
    "networkpolicies",
    "persistentvolumeclaims",
    "poddisruptionbudgets",
    "pods",
    "podtemplates",
    "replicasets",
    "replicationcontrollers",
    "resourcequotas",
    "rolebindings",
    "secrets",
    "services",
    "statefulsets",
];

/// The cases whose deprecated cluster-wide `/watch/` form is served.
const LEGACY_CLUSTER_WIDE: &[&str] = &[
    "clusterrolebindings",
    "flowschemas",
    "mutatingadmissionpolicies",
    "mutatingadmissionpolicybindings",
    "mutatingwebhookconfigurations",
    "namespaces",
    "nodes",
    "persistentvolumes",
    "poddisruptionbudgets",
    "priorityclasses",
    "prioritylevelconfigurations",
    "resourcequotas",
    "services",
    "storageclasses",
    "validatingadmissionpolicies",
    "validatingadmissionpolicybindings",
    "validatingwebhookconfigurations",
];

/// The object of the first ADDED event for `name`, from a watch that ends
/// after a second.
async fn watched(api: &TestApiServer, uri: &str, name: &str) -> Value {
    let request = Request::get(format!("{uri}resourceVersion=0&timeoutSeconds=1"))
        .body(Body::empty())
        .unwrap();
    let response = api.router.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK, "{uri}");
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let event = String::from_utf8_lossy(&body)
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find(|event| event["object"]["metadata"]["name"] == name);
    let event = event.unwrap_or_else(|| panic!("{uri} streams no {name}"));
    assert_eq!(event["type"], "ADDED", "{uri}: {event}");
    event["object"].clone()
}

#[tokio::test]
#[serial_test::serial]
async fn watch_events_are_defaulted_like_get() {
    let _gate = with_feature(Feature::MutatingAdmissionPolicy, true);
    let api = TestApiServer::new();
    let name = "stored-without-defaults";
    let mut watches = Vec::new();
    for (group, plural, namespaced, body) in cases() {
        let (root, collection) = seed(&api, group, plural, namespaced, body).await;
        let (status, got) = api.get(&format!("{collection}/{name}")).await;
        assert!(status.is_success(), "GET {plural}: {status} {got}");
        let got = normalized(got);

        let mut uris = vec![format!("{collection}?watch=true&")];
        if namespaced {
            uris.push(format!("{root}/{plural}?watch=true&"));
            if LEGACY_NAMESPACED.contains(&plural) {
                uris.push(format!("{root}/watch/namespaces/default/{plural}?"));
            }
        }
        if LEGACY_CLUSTER_WIDE.contains(&plural) {
            uris.push(format!("{root}/watch/{plural}?"));
        }
        for uri in uris {
            watches.push((uri, got.clone()));
        }
    }

    let events =
        futures::future::join_all(watches.iter().map(|(uri, _)| watched(&api, uri, name))).await;

    let differences: Vec<String> = watches
        .iter()
        .zip(events)
        .filter_map(|((uri, got), event)| {
            let event = normalized(event);
            (event != *got).then(|| format!("{uri}\n  get:   {got}\n  watch: {event}"))
        })
        .collect();
    assert!(differences.is_empty(), "{}", differences.join("\n"));
}

#[tokio::test]
#[serial_test::serial]
async fn list_items_are_defaulted_like_get() {
    // Off by default; it gates the two MutatingAdmissionPolicy routes.
    let _gate = with_feature(Feature::MutatingAdmissionPolicy, true);
    let api = TestApiServer::new();
    let mut differences = Vec::new();
    for (group, plural, namespaced, body) in cases() {
        let name = "stored-without-defaults";
        let (root, collection) = seed(&api, group, plural, namespaced, body).await;
        let (status, got) = api.get(&format!("{collection}/{name}")).await;
        if !status.is_success() {
            differences.push(format!("GET {plural}: {status} {got}"));
            continue;
        }
        let got = normalized(got);

        let mut collections = vec![collection];
        if namespaced {
            collections.push(format!("{root}/{plural}"));
        }
        for uri in collections {
            let (status, list) = api.get(&uri).await;
            assert!(status.is_success(), "LIST {uri}: {status} {list}");
            let item = list["items"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|item| item["metadata"]["name"] == name)
                .unwrap_or_else(|| panic!("{uri} does not list {name}: {list}"));
            let item = normalized(item.clone());
            if item != got {
                differences.push(format!("{uri}\n  get:  {got}\n  list: {item}"));
            }
        }
    }
    assert!(differences.is_empty(), "{}", differences.join("\n"));
}

/// DeleteCollection matches its field selector against the decoded object, so
/// a Secret stored without a type is an `Opaque` one.
#[tokio::test]
async fn delete_collection_selects_on_the_defaulted_object() {
    let api = TestApiServer::new();
    seed(&api, "api/v1", "secrets", true, json!({})).await;
    let (status, deleted) = api
        .delete("/api/v1/namespaces/default/secrets?fieldSelector=type%3DOpaque")
        .await;
    assert!(status.is_success(), "{status} {deleted}");
    let (status, got) = api
        .get("/api/v1/namespaces/default/secrets/stored-without-defaults")
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{got}");
}

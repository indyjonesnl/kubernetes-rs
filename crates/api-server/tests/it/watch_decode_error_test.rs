//! A stored object the watch cannot decode ends it with an `ERROR` event.
//!
//! `watchChan.prepareObjs` returns the decode error, `serialProcessEvents` sends
//! it and stops, and `transformErrorToEvent` makes it a `NewInternalError`
//! `Status` (staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go). The
//! objects a watch opens with are queued as events too (`watchChan.sync`).
//!
//! The bad objects are written straight to the storage, with a value of the
//! wrong type: an absent key decodes to its zero value.

use axum::http::StatusCode;
use axum::response::Response;
use futures::StreamExt;
use kubernetes_rs_storage::{build_key, Storage};
use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::{json, Value};
use std::time::Duration;

const NS: &str = "default";

/// A collection: its root, plural, a valid `spec` and the watch URIs that serve
/// it. Deployments are watched as a type, ResourceClaims as JSON; each has a
/// namespaced and a cluster-scoped loop.
struct Collection {
    root: &'static str,
    plural: &'static str,
    kind: &'static str,
    spec: Value,
}

impl Collection {
    fn all() -> [Self; 2] {
        [
            Self {
                root: "/apis/apps/v1",
                plural: "deployments",
                kind: "Deployment",
                spec: json!({
                    "selector": {"matchLabels": {"app": "a"}},
                    "template": {
                        "metadata": {"labels": {"app": "a"}},
                        "spec": {"containers": [{"name": "c", "image": "busybox"}]}
                    }
                }),
            },
            Self {
                root: "/apis/resource.k8s.io/v1",
                plural: "resourceclaims",
                kind: "ResourceClaim",
                spec: json!({"devices": {"requests": [
                    {"name": "r", "exactly": {"deviceClassName": "dc"}}
                ]}}),
            },
        ]
    }

    fn uris(&self) -> [String; 2] {
        let Self { root, plural, .. } = self;
        [
            format!("{root}/namespaces/{NS}/{plural}?watch=true&timeoutSeconds=5"),
            format!("{root}/{plural}?watch=true&timeoutSeconds=5"),
        ]
    }

    fn key(&self, name: &str) -> String {
        build_key(self.plural, Some(NS), name)
    }

    async fn store(&self, api: &TestApiServer, name: &str, spec: Value) -> String {
        let object = json!({
            "apiVersion": self.root.trim_start_matches("/apis/"),
            "kind": self.kind,
            "metadata": {"name": name, "namespace": NS},
            "spec": spec,
        });
        let created: Value = api.storage.create(&self.key(name), &object).await.unwrap();
        let rv = &created["metadata"]["resourceVersion"];
        rv.as_str().unwrap().to_string()
    }

    async fn store_valid(&self, api: &TestApiServer, name: &str) -> String {
        self.store(api, name, self.spec.clone()).await
    }

    async fn store_bad(&self, api: &TestApiServer, name: &str) -> String {
        self.store(api, name, json!("not an object")).await
    }
}

async fn open(api: &TestApiServer, uri: &str) -> Response {
    let response = api.respond("GET", uri, None, None).await;
    assert_eq!(response.status(), StatusCode::OK, "{uri}");
    response
}

/// Every event up to the end of the stream, as `TYPE name`; the `ERROR` event
/// is checked and listed as `ERROR`. The end has to come well before the
/// `timeoutSeconds` of the watch.
async fn events_to_the_end(uri: &str, response: Response) -> Vec<String> {
    let mut stream = response.into_body().into_data_stream();
    let mut body = Vec::new();
    let read = async {
        while let Some(chunk) = stream.next().await {
            body.extend_from_slice(&chunk.unwrap());
        }
    };
    tokio::time::timeout(Duration::from_secs(4), read)
        .await
        .unwrap_or_else(|_| panic!("{uri}: the watch goes on after the undecodable object"));
    let mut events = Vec::new();
    for line in String::from_utf8(body).unwrap().lines() {
        let event: Value = serde_json::from_str(line).unwrap();
        let (kind, object) = (event["type"].as_str().unwrap(), &event["object"]);
        if kind != "ERROR" {
            let name = object["metadata"]["name"].as_str().unwrap_or_default();
            events.push(format!("{kind} {name}"));
            continue;
        }
        let cause = object["details"]["causes"][0]["message"].as_str().unwrap();
        assert!(cause.contains("invalid type: string"), "{uri}: {event}");
        assert_eq!(object["kind"], "Status", "{uri}: {event}");
        assert_eq!(object["status"], "Failure", "{uri}: {event}");
        assert_eq!(object["code"], 500, "{uri}: {event}");
        assert_eq!(object["reason"], "InternalError", "{uri}: {event}");
        assert_eq!(
            object["message"],
            format!("Internal error occurred: {cause}"),
            "{uri}: {event}"
        );
        events.push("ERROR".to_string());
    }
    events
}

/// The objects before the bad one are sent, the ones after it are not, and
/// neither is a bookmark that would call the initial events complete.
#[tokio::test]
async fn an_undecodable_initial_object_ends_the_watch() {
    for collection in Collection::all() {
        let api = TestApiServer::new();
        collection.store_valid(&api, "a").await;
        collection.store_bad(&api, "b").await;
        collection.store_valid(&api, "c").await;
        for uri in collection.uris() {
            for options in [
                "",
                "&allowWatchBookmarks=true&sendInitialEvents=true\
                 &resourceVersionMatch=NotOlderThan",
            ] {
                let uri = format!("{uri}{options}");
                let response = open(&api, &uri).await;
                assert_eq!(
                    events_to_the_end(&uri, response).await,
                    ["ADDED a", "ERROR"],
                    "{uri}"
                );
            }
        }
    }
}

/// An undecodable object written while the watch runs ends it.
#[tokio::test]
async fn an_undecodable_added_object_ends_the_watch() {
    for collection in Collection::all() {
        for uri in collection.uris() {
            let api = TestApiServer::new();
            let response = open(&api, &uri).await;
            collection.store_valid(&api, "a").await;
            collection.store_bad(&api, "b").await;
            assert_eq!(
                events_to_the_end(&uri, response).await,
                ["ADDED a", "ERROR"],
                "{uri}"
            );
        }
    }
}

/// A watch that resumes from a resourceVersion does not read the objects that
/// are already there, so a bad one only ends it with its own event: here its
/// deletion, whose previous value does not decode.
#[tokio::test]
async fn an_undecodable_deleted_object_ends_a_resumed_watch() {
    for collection in Collection::all() {
        for uri in collection.uris() {
            let api = TestApiServer::new();
            let rv = collection.store_bad(&api, "b").await;
            let uri = format!("{uri}&resourceVersion={rv}");
            let response = open(&api, &uri).await;
            collection.store_valid(&api, "a").await;
            api.storage.delete(&collection.key("b")).await.unwrap();
            assert_eq!(
                events_to_the_end(&uri, response).await,
                ["ADDED a", "ERROR"],
                "{uri}"
            );
        }
    }
}

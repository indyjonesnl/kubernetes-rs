//! In API mode the collector's monitors and REST mapper come from the
//! api-server's discovery, so objects of aggregated APIs are collected and can
//! own dependents (`GetDeletableResources`,
//! `pkg/controller/garbagecollector/garbagecollector.go:786-817`; the deferred
//! discovery REST mapper, `cmd/kube-controller-manager/app/controllermanager.go:516`).

use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_controller_lifecycle::garbage_collector::GarbageCollector;
use kubernetes_rs_storage::api_storage::ApiStorage;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const FLUNDERS: &str = "/apis/wardle.example.com/v1alpha1";

/// An api-server answering each `GET <path>` from `objects`, 404 otherwise,
/// and recording every `DELETE`.
#[derive(Default)]
struct Server {
    objects: Mutex<HashMap<String, Value>>,
    deleted: Mutex<Vec<String>>,
}

impl Server {
    fn set(&self, path: &str, body: Value) {
        self.objects.lock().unwrap().insert(path.to_string(), body);
    }

    fn remove(&self, path: &str) {
        self.objects.lock().unwrap().remove(path);
    }

    fn deleted(&self) -> Vec<String> {
        self.deleted.lock().unwrap().clone()
    }

    fn answer(&self, method: &str, path: &str) -> (&'static str, Value) {
        if method == "DELETE" {
            self.deleted.lock().unwrap().push(path.to_string());
            return ("200 OK", json!({"kind": "Status", "status": "Success"}));
        }
        match self.objects.lock().unwrap().get(path) {
            Some(body) => ("200 OK", body.clone()),
            None => (
                "404 Not Found",
                json!({"kind": "Status", "status": "Failure", "reason": "NotFound", "code": 404}),
            ),
        }
    }
}

fn resource(name: &str, kind: &str) -> Value {
    json!({"name": name, "kind": kind, "namespaced": true,
        "verbs": ["delete", "get", "list", "patch", "watch"]})
}

/// ConfigMaps and the aggregated `flunders`, both empty.
async fn spawn_server() -> (Arc<Server>, Arc<ApiStorage>) {
    let server = Arc::new(Server::default());
    server.set(
        "/api/v1",
        json!({"resources": [resource("configmaps", "ConfigMap")]}),
    );
    server.set(
        "/apis",
        json!({"groups": [{"name": "wardle.example.com",
            "versions": [{"groupVersion": "wardle.example.com/v1alpha1", "version": "v1alpha1"}],
            "preferredVersion": {"groupVersion": "wardle.example.com/v1alpha1", "version": "v1alpha1"}}]}),
    );
    server.set(
        FLUNDERS,
        json!({"resources": [resource("flunders", "Flunder")]}),
    );
    server.set("/api/v1/configmaps", json!({"items": []}));
    server.set(&format!("{FLUNDERS}/flunders"), json!({"items": []}));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let serving = server.clone();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let server = serving.clone();
            tokio::spawn(async move {
                let mut buf = vec![0; 8192];
                let n = socket.read(&mut buf).await.unwrap_or(0);
                let request = String::from_utf8_lossy(&buf[..n]).into_owned();
                let mut words = request.split_whitespace();
                let method = words.next().unwrap_or("");
                let path = words.next().unwrap_or("").split('?').next().unwrap_or("");
                let (status, body) = server.answer(method, path);
                let body = body.to_string();
                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = socket.write_all(response.as_bytes()).await;
            });
        }
    });
    let client = Arc::new(ApiClient::new(&base, true, None).unwrap());
    (server, Arc::new(ApiStorage::new(client)))
}

/// An object in namespace `ns` owned by the missing `owner_kind` `gone`, put
/// both in the collection at `collection` and at its own path.
fn put_orphan(server: &Server, root: &str, plural: &str, owner_version: &str, owner_kind: &str) {
    let object = json!({"metadata": {"name": "dependent", "namespace": "ns", "uid": "d1",
        "ownerReferences": [{"apiVersion": owner_version, "kind": owner_kind,
            "name": "gone", "uid": "o1"}]}});
    server.set(&format!("{root}/{plural}"), json!({"items": [object]}));
    server.set(&format!("{root}/namespaces/ns/{plural}/dependent"), object);
}

#[tokio::test]
async fn an_orphaned_aggregated_object_is_collected() {
    let (server, storage) = spawn_server().await;
    put_orphan(&server, FLUNDERS, "flunders", "v1", "ConfigMap");

    GarbageCollector::new(storage)
        .scan_and_collect()
        .await
        .unwrap();

    assert_eq!(
        server.deleted(),
        [format!("{FLUNDERS}/namespaces/ns/flunders/dependent")]
    );
}

#[tokio::test]
async fn a_dependent_of_a_missing_aggregated_owner_is_collected() {
    let (server, storage) = spawn_server().await;
    put_orphan(
        &server,
        "/api/v1",
        "configmaps",
        "wardle.example.com/v1alpha1",
        "Flunder",
    );

    GarbageCollector::new(storage)
        .scan_and_collect()
        .await
        .unwrap();

    assert_eq!(
        server.deleted(),
        ["/api/v1/namespaces/ns/configmaps/dependent"]
    );
}

/// A kind the owner's group/version does not serve cannot be mapped, and the
/// dependent is kept (`garbagecollector.go:391-396`).
#[tokio::test]
async fn a_dependent_of_an_unmapped_kind_is_kept() {
    let (server, storage) = spawn_server().await;
    put_orphan(
        &server,
        "/api/v1",
        "configmaps",
        "wardle.example.com/v1alpha1",
        "Fischer",
    );

    GarbageCollector::new(storage)
        .scan_and_collect()
        .await
        .unwrap();

    assert_eq!(server.deleted(), Vec::<String>::new());
}

/// Resources of a group that stops answering discovery stay monitored
/// (`GarbageCollector.Sync`, `garbagecollector.go:203-211`).
#[tokio::test]
async fn a_group_that_fails_discovery_stays_monitored() {
    let (server, storage) = spawn_server().await;
    let gc = GarbageCollector::new(storage);
    gc.scan_and_collect().await.unwrap();

    server.remove(FLUNDERS);
    put_orphan(&server, FLUNDERS, "flunders", "v1", "ConfigMap");
    next_monitor_sync().await;
    gc.scan_and_collect().await.unwrap();

    assert_eq!(
        server.deleted(),
        [format!("{FLUNDERS}/namespaces/ns/flunders/dependent")]
    );
}

/// Past the monitor resync period.
async fn next_monitor_sync() {
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::resume();
}

fn sync_errors() -> Option<f64> {
    prometheus::default_registry()
        .gather()
        .iter()
        .find(|f| f.name() == "garbagecollector_controller_resources_sync_error_total")
        .map(|f| f.get_metric()[0].get_counter().value())
}

/// `GarbageCollectorResourcesSyncError` (`garbagecollector.go:198-202`): a
/// discovery that reports no resources is counted, whatever a group that
/// failed discovery was monitoring. `NewGarbageCollector` registers the
/// counter (`:116`).
#[tokio::test]
async fn a_discovery_without_resources_counts_a_sync_error() {
    let (server, storage) = spawn_server().await;
    let gc = GarbageCollector::new(storage);
    assert_eq!(sync_errors(), Some(0.0));
    gc.scan_and_collect().await.unwrap();
    assert_eq!(sync_errors(), Some(0.0));

    // The only resources left to discover are those of a group that fails.
    server.set("/api/v1", json!({"resources": []}));
    server.remove(FLUNDERS);
    next_monitor_sync().await;
    gc.scan_and_collect().await.unwrap();
    assert_eq!(sync_errors(), Some(1.0));

    server.set("/apis", json!({"groups": []}));
    next_monitor_sync().await;
    gc.scan_and_collect().await.unwrap();
    assert_eq!(sync_errors(), Some(2.0));
}

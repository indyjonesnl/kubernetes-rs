//! The Service and EndpointSlice informers that drive kube-proxy.
//!
//! Upstream's informers cover Services, EndpointSlices and the Node
//! (`cmd/kube-proxy/app/server.go:563-620`), and so do these: each must be
//! readable by `system:node-proxier` (`plugin/pkg/auth/authorizer/rbac/
//! bootstrappolicy/policy.go:588-598`), which grants no access to pods.

use std::convert::Infallible;
use std::future::Future;
use std::sync::Arc;

use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_client::reflector::{ApiListWatch, ListWatch, Reflector, StoreEvent};
use kubernetes_rs_common::resources::{EndpointSlice, Service};
use kubernetes_rs_controller_support::storage_list_watch::StorageListWatch;
use kubernetes_rs_storage::Storage;
use serde::de::DeserializeOwned;

/// An informer's source. An api-server client lists and watches from the
/// list's resourceVersion, as client-go does, so nothing changes unseen
/// between the two. (`StorageListWatch` opens its watch first instead, which
/// only covers that window where the watch is established on return: a direct
/// backend, not the api-server storage.)
pub(crate) fn list_watch<S, T>(
    storage: &Arc<S>,
    api: Option<&Arc<ApiClient>>,
    prefix: &str,
    path: &str,
) -> Arc<dyn ListWatch<T>>
where
    S: Storage + Send + Sync + 'static,
    T: serde::Serialize + DeserializeOwned + Send + Sync + 'static,
{
    match api {
        Some(client) => Arc::new(ApiListWatch::new(Arc::clone(client), path)),
        None => Arc::new(StorageListWatch::<S, T>::new(Arc::clone(storage), prefix)),
    }
}

/// One informer event: `(oldObj, newObj)`.
pub(crate) type Change<T> = (Option<T>, Option<T>);

/// The event handlers of `ServiceConfig`/`EndpointSliceConfig`
/// (pkg/proxy/config/config.go), which unwrap a delete tombstone.
fn change<T>(event: StoreEvent<T>) -> Change<T> {
    match event {
        StoreEvent::Added(new) => (None, Some(new)),
        StoreEvent::Modified { old, new } => (old, Some(new)),
        StoreEvent::Deleted(old) => (Some(old), None),
        StoreEvent::DeletedFinalStateUnknown { obj, .. } => (obj, None),
    }
}

/// What the proxier registers with one informer.
pub(crate) trait Handler<T>: Send + Sync {
    fn on_change(&self, change: Change<T>) -> impl Future<Output = ()> + Send;
    /// Called once, after every object of the initial list was handled.
    fn on_synced(&self) -> impl Future<Output = ()> + Send;
}

/// Run one informer for ever: list+watch with the reflector's backoff, and
/// every event, in order, to `handler`.
pub(crate) async fn run_informer<T>(
    lw: Arc<dyn ListWatch<T>>,
    key: fn(&T) -> String,
    handler: &impl Handler<T>,
) -> Infallible
where
    T: Clone + DeserializeOwned + serde::Serialize + Send + Sync + 'static,
{
    let reflector = Reflector::new(lw, key).announcing_initial_list();
    let mut events = reflector.subscribe_buffered();
    let deliver = async {
        let synced = reflector.wait_for_cache_sync();
        tokio::pin!(synced);
        let mut announced = false;
        loop {
            tokio::select! {
                biased;
                Some(event) = events.recv() => handler.on_change(change(event)).await,
                () = &mut synced, if !announced => {
                    while let Ok(event) = events.try_recv() {
                        handler.on_change(change(event)).await;
                    }
                    announced = true;
                    handler.on_synced().await;
                }
            }
        }
    };
    tokio::join!(reflector.run(), deliver).1
}

pub(crate) fn service_key(s: &Service) -> String {
    format!(
        "{}/{}",
        s.metadata.namespace.as_deref().unwrap_or(""),
        s.metadata.name
    )
}

pub(crate) fn endpoint_slice_key(s: &EndpointSlice) -> String {
    format!(
        "{}/{}",
        s.metadata.namespace.as_deref().unwrap_or(""),
        s.metadata.name
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use kubernetes_rs_storage::memory::MemoryStorage;
    use std::time::Duration;
    use tokio::sync::mpsc;

    async fn next(seen: &mut mpsc::UnboundedReceiver<String>) -> String {
        tokio::time::timeout(Duration::from_secs(5), seen.recv())
            .await
            .expect("an event")
            .expect("open")
    }

    struct Record(mpsc::UnboundedSender<String>);

    impl Handler<Service> for Record {
        async fn on_change(&self, (old, new): Change<Service>) {
            let name = |s: &Option<Service>| s.as_ref().map(|s| s.metadata.name.clone());
            let _ = self.0.send(format!("{:?} {:?}", name(&old), name(&new)));
        }
        async fn on_synced(&self) {
            let _ = self.0.send("synced".into());
        }
    }

    /// `HasSynced` follows the delivery of the whole initial list; later adds,
    /// updates and deletes arrive as `OnAdd`/`OnUpdate`/`OnDelete`.
    #[tokio::test]
    async fn the_initial_list_is_delivered_before_synced_and_changes_follow() {
        let storage = Arc::new(MemoryStorage::new());
        let service = |name: &str| {
            serde_json::json!({"apiVersion": "v1", "kind": "Service",
                "metadata": {"name": name, "namespace": "d"},
                "spec": {"clusterIP": "10.96.0.1", "ports": [{"port": 80}]}})
        };
        for name in ["a", "b"] {
            storage
                .create(&format!("/registry/services/d/{name}"), &service(name))
                .await
                .unwrap();
        }
        let (tx, mut seen) = mpsc::unbounded_channel();
        let lw = Arc::new(StorageListWatch::<MemoryStorage, Service>::new(
            Arc::clone(&storage),
            "/registry/services/",
        ));
        let task = tokio::spawn(async move {
            run_informer(lw, service_key, &Record(tx)).await;
        });
        let mut initial = [next(&mut seen).await, next(&mut seen).await];
        initial.sort();
        assert_eq!(initial, [r#"None Some("a")"#, r#"None Some("b")"#]);
        assert_eq!(next(&mut seen).await, "synced");
        storage
            .create("/registry/services/d/c", &service("c"))
            .await
            .unwrap();
        assert_eq!(next(&mut seen).await, r#"None Some("c")"#);
        storage.delete("/registry/services/d/a").await.unwrap();
        assert_eq!(next(&mut seen).await, r#"Some("a") None"#);
        task.abort();
    }

    /// `ListAndWatch`: the watch starts at the list's resourceVersion.
    #[tokio::test]
    async fn an_api_client_watches_from_the_list_revision() {
        use futures::StreamExt;
        let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = Arc::clone(&requests);
        let app = axum::Router::new().route(
            "/api/v1/services",
            axum::routing::get(move |uri: axum::http::Uri| async move {
                let query = uri.query().unwrap_or("").to_string();
                let watch = query.contains("watch=true");
                seen.lock().unwrap().push(query);
                let body = if watch {
                    String::new()
                } else {
                    r#"{"apiVersion":"v1","kind":"ServiceList",
                        "metadata":{"resourceVersion":"7"},"items":[]}"#
                        .to_string()
                };
                (
                    [(axum::http::header::CONTENT_TYPE, "application/json")],
                    body,
                )
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = Arc::new(ApiClient::new(&url, false, None).unwrap());

        let lw = list_watch::<MemoryStorage, Service>(
            &Arc::new(MemoryStorage::new()),
            Some(&client),
            "/registry/services/",
            "/api/v1/services",
        );
        let (_, rv) = lw.list().await.unwrap();
        assert_eq!(rv, "7");
        lw.watch(Some(rv)).await.unwrap().next().await;
        let requests = requests.lock().unwrap();
        assert!(
            requests.last().unwrap().contains("resourceVersion=7"),
            "{requests:?}"
        );
    }
}

//! `--watch-cache` / `--watch-cache-sizes=<resource>#0` give a resource
//! `UndecoratedStorage` (server/options/etcd.go:440-458).

use kubernetes_rs_apiserver_core::watch_cache::{WatchCache, WatchCacheOptions};
use kubernetes_rs_storage::StorageBackend;
use std::collections::BTreeMap;
use std::sync::Arc;

fn cache(enabled: bool, sizes: &[(&str, i64)]) -> WatchCache {
    let cache = WatchCache::new(Arc::new(StorageBackend::Memory(Default::default())));
    let sizes: BTreeMap<String, i64> = sizes.iter().map(|(k, v)| (k.to_string(), *v)).collect();
    cache.configure(WatchCacheOptions::new(enabled, sizes));
    cache
}

#[test]
fn only_a_zero_size_or_the_global_switch_disables_the_cache() {
    let c = cache(true, &[("pods", 0), ("deployments.apps", 0), ("nodes", 10)]);
    assert!(!c.uses_watch_cache("", "pods"));
    assert!(!c.uses_watch_cache("apps", "deployments"));
    assert!(c.uses_watch_cache("", "nodes"));
    assert!(c.uses_watch_cache("", "services"));
    // Another group's resource of the same name is a different resource.
    assert!(c.uses_watch_cache("metrics.k8s.io", "pods"));
    assert!(!cache(false, &[]).uses_watch_cache("", "services"));
}

/// A watch of a resource without a watch cache reads storage itself: the
/// shared per-prefix watcher is never started, and events still arrive.
#[tokio::test]
async fn a_disabled_resource_is_watched_from_storage() {
    use futures::StreamExt;
    use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
    use kubernetes_rs_apiserver_handlers_core::watch::{watch_cluster_scoped, WatchParams};
    use kubernetes_rs_common::{
        auth::{TokenManager, UserInfo},
        authz::AlwaysAllowAuthorizer,
        observability::MetricsRegistry,
        resources::Namespace,
    };
    use kubernetes_rs_middleware::AuthContext;
    use kubernetes_rs_storage::Storage;
    use serde_json::json;

    let backend = Arc::new(StorageBackend::new_memory());
    let state = Arc::new(ApiServerState::new(
        backend.clone(),
        Arc::new(TokenManager::new(b"test-secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
        true,
    ));
    state.watch_cache.configure(WatchCacheOptions::new(
        true,
        BTreeMap::from([("namespaces".to_string(), 0)]),
    ));

    let auth = AuthContext {
        user: UserInfo {
            username: "u".into(),
            uid: String::new(),
            groups: vec![],
            extra: Default::default(),
        },
    };
    let params: WatchParams = serde_json::from_value(json!({"timeoutSeconds": 5})).unwrap();
    let response = watch_cluster_scoped::<Namespace>(state.clone(), auth, "namespaces", "", params)
        .await
        .unwrap();
    assert!(state.watch_cache.watchers.read().await.is_empty());

    let namespace = json!({"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": "a"}});
    backend
        .create("/registry/namespaces/a", &namespace)
        .await
        .unwrap();
    let mut body = response.into_body().into_data_stream();
    let first = body.next().await.unwrap().unwrap();
    let event: serde_json::Value = serde_json::from_slice(&first).unwrap();
    assert_eq!(event["type"], "ADDED");
    assert_eq!(event["object"]["metadata"]["name"], "a");
}

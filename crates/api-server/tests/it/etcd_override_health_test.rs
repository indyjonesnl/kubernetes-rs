//! `--etcd-servers-overrides` health checks and component statuses.
//!
//! Upstream: `addEtcdHealthEndpoint` (apiserver/pkg/server/options/etcd.go),
//! `TestAddEtcdHealthEndpoint` (etcd_test.go),
//! test/integration/apiserver/health_handlers_test.go and
//! `componentStatusStorage.serversToValidate` (pkg/registry/core/rest/
//! storage_core.go). The etcd servers here are unreachable, so every etcd
//! check fails.

use std::sync::Arc;

use axum::{
    body::{to_bytes, Body},
    http::Request,
};
use kubernetes_rs_api_server::{router::build_router, state::ApiServerState};
use kubernetes_rs_common::auth::TokenManager;
use kubernetes_rs_common::authz::AlwaysAllowAuthorizer;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_storage::etcd_overrides::ServerOverride;
use kubernetes_rs_storage::{StorageBackend, StorageConfig};
use tower::ServiceExt;

async fn router() -> axum::Router {
    let entry = |resource: &str, servers: [&str; 2]| ServerOverride {
        group: String::new(),
        resource: resource.into(),
        servers: servers.map(String::from).to_vec(),
    };
    let (a, b) = ("http://127.0.0.1:2", "http://127.0.0.1:3");
    let storage = StorageBackend::new(StorageConfig::Etcd {
        endpoints: vec!["http://127.0.0.1:1".into()],
        tls: None,
    })
    .await
    .unwrap()
    .with_etcd_server_overrides(
        vec![entry("events", [a, b]), entry("pods", [b, a])],
        std::time::Duration::ZERO,
        None,
    )
    .await
    .unwrap();
    build_router(Arc::new(ApiServerState::new(
        Arc::new(storage),
        Arc::new(TokenManager::new(b"test-secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
    )))
}

async fn get(router: &axum::Router, uri: &str) -> String {
    let response = router
        .clone()
        .oneshot(Request::get(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    String::from_utf8(body.to_vec()).unwrap()
}

/// The `etcd` checks of a verbose health body, in order.
fn etcd_lines(body: &str) -> Vec<&str> {
    body.lines()
        .filter(|line| line.get(3..).is_some_and(|l| l.starts_with("etcd")))
        .collect()
}

#[tokio::test]
async fn overridden_servers_have_their_own_health_checks() {
    let router = router().await;
    // two entries naming the same servers are one check
    for endpoint in ["healthz", "livez"] {
        let body = get(&router, &format!("/{endpoint}?verbose")).await;
        assert_eq!(
            etcd_lines(&body),
            [
                "[-]etcd failed: reason withheld",
                "[-]etcd-override-0 failed: reason withheld",
            ],
            "{body}"
        );
    }
    let body = get(&router, "/readyz?verbose").await;
    assert_eq!(
        etcd_lines(&body),
        [
            "[-]etcd failed: reason withheld",
            "[-]etcd-readiness failed: reason withheld",
            "[-]etcd-override-0 failed: reason withheld",
            "[-]etcd-override-readiness-0 failed: reason withheld",
        ],
        "{body}"
    );

    // `?exclude=<group>` excludes the grouped checks (healthz.go:285-290)
    let body = get(&router, "/readyz?verbose&exclude=etcd").await;
    assert_eq!(
        etcd_lines(&body)[..3],
        [
            "[+]etcd excluded: ok",
            "[-]etcd-readiness failed: reason withheld",
            "[+]etcd-override-0 excluded with etcd: ok",
        ],
        "{body}"
    );
    let single = get(&router, "/healthz/etcd-override-0").await;
    assert!(single.contains("Storage check failed"), "{single}");
}

#[tokio::test]
async fn componentstatuses_probe_every_etcd_destination() {
    let router = router().await;
    for name in ["etcd-0", "etcd-1", "etcd-2"] {
        let body = get(&router, &format!("/api/v1/componentstatuses/{name}")).await;
        let status: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(status["conditions"][0]["status"], "False", "{body}");
    }
    let body = get(&router, "/api/v1/componentstatuses/etcd-3").await;
    assert!(body.contains("NotFound"), "{body}");
}

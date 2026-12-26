//! `GET /metrics` over etcd storage: `apiserver_storage_size_bytes` is
//! collected by each scrape for itself (`monitorCollector.CollectWithStability`,
//! apiserver/pkg/storage/etcd3/metrics/metrics.go), and the deprecated
//! `apiserver_storage_db_total_size_in_bytes` stays hidden. Soft-skips without
//! Docker.

use std::sync::Arc;
use std::time::Duration;

use axum::{
    body::{to_bytes, Body},
    http::Request,
};
use kubernetes_rs_api_server::{router::build_router, state::ApiServerState};
use kubernetes_rs_common::auth::TokenManager;
use kubernetes_rs_common::authz::AlwaysAllowAuthorizer;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_storage::db_size_monitor::start_db_size_monitors;
use kubernetes_rs_storage::etcd_overrides::ServerOverride;
use kubernetes_rs_storage::{StorageBackend, StorageConfig};
use testcontainers::{
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
    GenericImage, ImageExt,
};
use tower::ServiceExt;

async fn scrape(router: axum::Router) -> String {
    let response = router
        .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
        .await
        .unwrap();
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    String::from_utf8(body.to_vec()).unwrap()
}

#[tokio::test]
async fn every_scrape_reports_the_storages_that_answer_it() {
    let result = GenericImage::new("quay.io/coreos/etcd", "v3.5.17")
        .with_exposed_port(2379.tcp())
        .with_wait_for(WaitFor::message_on_stderr("ready to serve client requests"))
        .with_cmd([
            "/usr/local/bin/etcd",
            "--name=etcd-db-scrape",
            "--data-dir=/etcd-data",
            "--listen-client-urls=http://0.0.0.0:2379",
            "--advertise-client-urls=http://0.0.0.0:2379",
        ])
        .start()
        .await;
    let c = match result {
        Ok(c) => c,
        Err(e) => {
            if std::env::var("STORAGE_CONTRACT_REQUIRE_DOCKER").as_deref() == Ok("1") {
                panic!("failed to start etcd: {e}");
            }
            eprintln!("skipping etcd db size scrape test: {e}");
            return;
        }
    };
    let live = format!(
        "http://127.0.0.1:{}",
        c.get_host_port_ipv4(2379).await.unwrap()
    );
    let storage = StorageBackend::new(StorageConfig::Etcd {
        endpoints: vec![live],
        tls: None,
    })
    .await
    .unwrap()
    .with_etcd_server_overrides(
        // Nothing listens on port 1.
        vec![ServerOverride {
            group: String::new(),
            resource: "events".into(),
            servers: vec!["http://127.0.0.1:1".into()],
        }],
        Duration::ZERO,
        None,
    )
    .await
    .unwrap();
    // Registers the deprecated metric, so that only hiding keeps it out.
    start_db_size_monitors(&storage, 50_000_000);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let router = build_router(Arc::new(ApiServerState::new(
        Arc::new(storage),
        Arc::new(TokenManager::new(b"test-secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
    )));

    let scrapes: Vec<_> = (0..8)
        .map(|_| tokio::spawn(scrape(router.clone())))
        .collect();
    for handle in scrapes {
        let body = handle.await.unwrap();
        assert!(
            body.contains("apiserver_storage_size_bytes{storage_cluster_id=\"etcd-0\"} "),
            "{body}"
        );
        assert!(!body.contains("storage_cluster_id=\"etcd-1\""), "{body}");
        assert!(
            !body.contains("apiserver_storage_db_total_size_in_bytes"),
            "{body}"
        );
    }
}

//! `apiserver_storage_size_bytes` (`monitorCollector`, etcd3/metrics/
//! metrics.go) and the `--etcd-db-metric-poll-interval` monitor
//! (`startDBSizeMonitorPerEndpoint`, factory/etcd3.go). The live test
//! soft-skips without Docker.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use kubernetes_rs_storage::db_size_monitor::{collect_storage_size, start_db_size_monitors};
use kubernetes_rs_storage::etcd_overrides::ServerOverride;
use kubernetes_rs_storage::{StorageBackend, StorageConfig};
use prometheus::proto::MetricFamily;
use testcontainers::{
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
    ContainerAsync, GenericImage, ImageExt,
};
use tokio::net::{TcpStream, UnixListener};

/// The value of the series of `family` whose only label has value `label`.
fn series(families: &[MetricFamily], family: &str, label: &str) -> Option<f64> {
    families
        .iter()
        .find(|f| f.name() == family)?
        .get_metric()
        .iter()
        .find(|m| m.get_label()[0].value() == label)
        .map(|m| m.get_gauge().value())
}

async fn etcd(endpoints: Vec<String>) -> StorageBackend {
    StorageBackend::new(StorageConfig::Etcd {
        endpoints,
        tls: None,
    })
    .await
    .unwrap()
}

/// A running etcd and its client port, or `None` without Docker.
async fn start_etcd() -> Option<(ContainerAsync<GenericImage>, u16)> {
    let result = GenericImage::new("quay.io/coreos/etcd", "v3.5.17")
        .with_exposed_port(2379.tcp())
        .with_wait_for(WaitFor::message_on_stderr("ready to serve client requests"))
        .with_cmd([
            "/usr/local/bin/etcd",
            "--name=etcd-db-size",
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
            eprintln!("skipping etcd db size test: {e}");
            return None;
        }
    };
    let port = c.get_host_port_ipv4(2379).await.unwrap();
    Some((c, port))
}

#[tokio::test]
async fn database_sizes_are_reported_per_storage_and_per_endpoint() {
    let Some((_etcd, port)) = start_etcd().await else {
        return;
    };
    let live = format!("http://127.0.0.1:{port}");
    // Nothing listens on port 1.
    let dead = "http://127.0.0.1:1".to_string();
    let storage = etcd(vec![live.clone()])
        .await
        .with_etcd_server_overrides(
            vec![ServerOverride {
                group: String::new(),
                resource: "events".into(),
                servers: vec![dead.clone()],
            }],
            Duration::ZERO,
            None,
        )
        .await
        .unwrap();

    // `Configs()`: the default storage is `etcd-0`, each override follows.
    let scrape = collect_storage_size(&storage).await;
    let size = series(&scrape, "apiserver_storage_size_bytes", "etcd-0").unwrap();
    assert!(size > 0.0, "{size}");
    assert_eq!(
        series(&scrape, "apiserver_storage_size_bytes", "etcd-1"),
        None
    );
    // A scrape's samples are its own: none reach the shared registry.
    assert_eq!(
        series(
            &prometheus::gather(),
            "apiserver_storage_size_bytes",
            "etcd-0"
        ),
        None
    );

    // An interval of 0 starts no monitor.
    start_db_size_monitors(&storage, 0);
    tokio::time::sleep(Duration::from_millis(200)).await;
    let family = "apiserver_storage_db_total_size_in_bytes";
    assert_eq!(series(&prometheus::gather(), family, &live), None);

    start_db_size_monitors(&storage, 100_000_000);
    let deadline = Instant::now() + Duration::from_secs(30);
    while series(&prometheus::gather(), family, &live).is_none()
        || series(&prometheus::gather(), family, &dead).is_none()
    {
        assert!(Instant::now() < deadline, "no db size sample");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(series(&prometheus::gather(), family, &live).unwrap() > 0.0);
    // A failed `Status` reads -1.
    assert_eq!(series(&prometheus::gather(), family, &dead), Some(-1.0));
}

/// A unix socket in front of etcd's `port`, counting the connections it takes.
fn unix_proxy(path: &std::path::Path, port: u16) -> Arc<AtomicUsize> {
    let listener = UnixListener::bind(path).unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    let count = accepted.clone();
    tokio::spawn(async move {
        while let Ok((mut unix, _)) = listener.accept().await {
            count.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                if let Ok(mut tcp) = TcpStream::connect(("127.0.0.1", port)).await {
                    let _ = tokio::io::copy_bidirectional(&mut unix, &mut tcp).await;
                }
            });
        }
    });
    accepted
}

/// The `endpoint` label is the configured server, `client.Endpoints()`
/// (factory/etcd3.go `startDBSizeMonitorPerEndpoint`), and only an interval of
/// 0 disables the poll: a negative one polls without pause.
#[tokio::test]
async fn a_unix_server_is_labelled_as_configured_and_a_negative_interval_polls() {
    let Some((_etcd, port)) = start_etcd().await else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("etcd.sock");
    let accepted = unix_proxy(&path, port);
    let server = format!("unix://{}", path.display());
    let storage = etcd(vec![server.clone()]).await;

    let before = accepted.load(Ordering::SeqCst);
    // -1h: a period that is only ever due.
    start_db_size_monitors(&storage, -3_600_000_000_000);
    let family = "apiserver_storage_db_total_size_in_bytes";
    let deadline = Instant::now() + Duration::from_secs(30);
    while accepted.load(Ordering::SeqCst) < before + 5 {
        assert!(
            Instant::now() < deadline,
            "the monitor did not keep polling"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    while series(&prometheus::gather(), family, &server).is_none() {
        assert!(Instant::now() < deadline, "no sample labelled {server}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(series(&prometheus::gather(), family, &server).unwrap() > 0.0);

    // The storage's destroy function stops its monitors (factory/etcd3.go
    // `newETCD3Storage`, `stopDBSizeMonitor`).
    drop(storage);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let stopped = accepted.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(accepted.load(Ordering::SeqCst), stopped);
}

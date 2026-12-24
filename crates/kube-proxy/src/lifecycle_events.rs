//! The Node events of `ProxyServer.Run` (cmd/kube-proxy/app/server.go:610-637).

use crate::service_health::StorageEventRecorder;
use kubernetes_rs_storage::Storage;
use tokio::sync::mpsc::UnboundedReceiver;

const ACTION: &str = "StartKubeProxy";

/// `birthCry` (server.go:635-637), sent in the background like `Eventf`.
pub(crate) fn birth_cry<S: Storage + ?Sized + 'static>(
    recorder: &StorageEventRecorder<S>,
    node_name: &str,
) {
    recorder.node_normal(node_name, "Starting", ACTION, "");
}

/// Wait for a hard-failed healthz or metrics listener, record the Warning
/// event for it and return its error (server.go:626-632). Never returns when
/// `bindAddressHardFail` is off, as both senders are then dropped.
pub(crate) async fn listener_failure<S: Storage + ?Sized + 'static>(
    recorder: &StorageEventRecorder<S>,
    node_name: &str,
    mut healthz: UnboundedReceiver<anyhow::Error>,
    mut metrics: UnboundedReceiver<anyhow::Error>,
) -> anyhow::Error {
    let (reason, error) = tokio::select! {
        Some(error) = healthz.recv() => ("FailedToStartProxierHealthcheck", error),
        Some(error) = metrics.recv() => ("FailedToStartMetricServer", error),
        else => std::future::pending().await,
    };
    // The process exits on return, so wait for the event to be written.
    let _ = recorder
        .node_warning(node_name, reason, ACTION, &error.to_string())
        .await;
    error
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::serve_metrics::{serve_metrics_with_errors, ProxyHealthServer};
    use kubernetes_rs_common::resources::{Event, EventType};
    use kubernetes_rs_storage::memory::MemoryStorage;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::mpsc::unbounded_channel;

    async fn events(storage: &MemoryStorage) -> Vec<Event> {
        storage.list("/registry/events/default/").await.unwrap()
    }

    #[tokio::test]
    async fn birth_cry_records_starting_on_the_node() {
        let storage = Arc::new(MemoryStorage::new());
        let recorder = StorageEventRecorder::new(Arc::clone(&storage), "kube-proxy");

        birth_cry(&recorder, "n1");

        let recorded = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let recorded = events(&storage).await;
                if !recorded.is_empty() {
                    break recorded;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(recorded[0].reason, "Starting");
        assert_eq!(recorded[0].action.as_deref(), Some(ACTION));
        assert_eq!(recorded[0].event_type, EventType::Normal);
        assert_eq!(recorded[0].involved_object.name.as_deref(), Some("n1"));
    }

    #[tokio::test]
    async fn a_failed_listener_is_recorded_before_it_is_returned() {
        for (healthz_fails, reason) in [
            (true, "FailedToStartProxierHealthcheck"),
            (false, "FailedToStartMetricServer"),
        ] {
            let storage = Arc::new(MemoryStorage::new());
            let recorder = StorageEventRecorder::new(Arc::clone(&storage), "kube-proxy");
            let (healthz_tx, healthz) = unbounded_channel();
            let (metrics_tx, metrics) = unbounded_channel();
            let sender = if healthz_fails {
                &healthz_tx
            } else {
                &metrics_tx
            };
            sender.send(anyhow::anyhow!("address in use")).unwrap();

            let error = listener_failure(&recorder, "n1", healthz, metrics).await;

            assert_eq!(error.to_string(), "address in use");
            let recorded = events(&storage).await;
            assert_eq!(recorded.len(), 1);
            assert_eq!(recorded[0].reason, reason);
            assert_eq!(recorded[0].message, "address in use");
            assert_eq!(recorded[0].event_type, EventType::Warning);
        }
    }

    /// The event message is the error each listener sends: serveHealthz
    /// wraps it (server.go:449), serveMetrics does not (server.go:501).
    #[tokio::test]
    async fn listener_errors_are_worded_as_upstream() {
        let occupied = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = occupied.local_addr().unwrap().to_string();
        let bind_error = tokio::net::TcpListener::bind(&address)
            .await
            .unwrap_err()
            .to_string();
        let recorder = StorageEventRecorder::new(Arc::new(MemoryStorage::new()), "kube-proxy");

        for (healthz_fails, want) in [
            (true, format!("healthz server failed: {bind_error}")),
            (false, bind_error.clone()),
        ] {
            let (healthz_tx, healthz) = unbounded_channel();
            let (metrics_tx, metrics) = unbounded_channel();
            if healthz_fails {
                ProxyHealthServer::new(Duration::from_secs(1))
                    .serve_with_errors(address.clone(), Some(healthz_tx));
            } else {
                serve_metrics_with_errors(address.clone(), "iptables", Some(metrics_tx), false);
            }

            let error = listener_failure(&recorder, "n1", healthz, metrics).await;

            assert_eq!(error.to_string(), want);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn without_hard_fail_no_listener_failure_is_reported() {
        let recorder = StorageEventRecorder::new(Arc::new(MemoryStorage::new()), "kube-proxy");
        let (_, healthz) = unbounded_channel();
        let (_, metrics) = unbounded_channel();

        let waited = tokio::time::timeout(
            Duration::from_secs(3600),
            listener_failure(&recorder, "n1", healthz, metrics),
        )
        .await;

        assert!(waited.is_err());
    }
}

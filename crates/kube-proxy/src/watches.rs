//! The change watches that drive kube-proxy syncs.
//!
//! Upstream's informers cover Services and EndpointSlices
//! (`cmd/kube-proxy/app/server.go`, `ProxyServer.Run`); kubernetes-rs also
//! watches Endpoints. Every resource here must be readable by
//! `system:node-proxier` (`plugin/pkg/auth/authorizer/rbac/bootstrappolicy/
//! policy.go:588-598`), which grants no access to pods.

use std::convert::Infallible;
use std::future::Future;

use futures::StreamExt;
use kubernetes_rs_client::backoff::ExponentialBackoffManager;
use kubernetes_rs_storage::WatchStream;
use tracing::warn;

const WATCHED_PREFIXES: [&str; 3] = [
    "/registry/services/",
    "/registry/endpoints/",
    "/registry/endpointslices/",
];

/// Sync, watch, and call `request_sync` on every event. Never returns.
///
/// Each resource has its own watch and backoff, as each informer has its own
/// reflector upstream: one that breaks leaves the others running.
pub(crate) async fn watch_loop<F, Fut>(
    watch: F,
    run_now: impl Fn() + Send + Sync,
    request_sync: impl Fn() + Send + Sync,
) -> Infallible
where
    F: Fn(&'static str) -> Fut + Send + Sync,
    Fut: Future<Output = kubernetes_rs_common::Result<WatchStream>> + Send,
{
    run_now();
    let [services, endpoints, slices] = WATCHED_PREFIXES;
    futures::future::join3(
        watch_resource(&watch, services, &request_sync),
        watch_resource(&watch, endpoints, &request_sync),
        watch_resource(&watch, slices, &request_sync),
    )
    .await
    .0
}

/// Watch one resource for ever. A watch that cannot be established, fails or
/// ends is retried with the reflector's backoff
/// (`client-go/tools/cache/reflector.go:282`).
async fn watch_resource<F, Fut>(
    watch: &F,
    prefix: &'static str,
    request_sync: &(impl Fn() + Send + Sync),
) -> Infallible
where
    F: Fn(&'static str) -> Fut + Send + Sync,
    Fut: Future<Output = kubernetes_rs_common::Result<WatchStream>> + Send,
{
    let mut backoff = ExponentialBackoffManager::for_reflector();
    loop {
        let opened = watch(prefix).await;
        // Cover whatever changed while this resource was not being watched.
        request_sync();
        match opened {
            Ok(mut events) => loop {
                match events.next().await {
                    // Proxier.Sync (iptables/proxier.go:523-528).
                    Some(Ok(_)) => request_sync(),
                    Some(Err(e)) => {
                        warn!("Watch error on {prefix}: {e}, reconnecting");
                        break;
                    }
                    None => {
                        warn!("Watch on {prefix} ended, reconnecting");
                        break;
                    }
                }
            },
            Err(e) => warn!("Failed to establish watch on {prefix}: {e}, retrying"),
        }
        tokio::time::sleep(backoff.next_backoff()).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::stream;
    use kubernetes_rs_storage::WatchEvent;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    /// A forbidden watch ends at once. It must not be reopened in a tight loop,
    /// and no watch may need more than `system:node-proxier` grants.
    #[tokio::test(start_paused = true)]
    async fn ended_watches_back_off() {
        let opened = Arc::new(Mutex::new(Vec::new()));
        let record = Arc::clone(&opened);
        let run = watch_loop(
            move |prefix| {
                record.lock().unwrap().push(prefix);
                async { Ok(stream::empty().boxed()) }
            },
            || {},
            || {},
        );
        assert!(tokio::time::timeout(Duration::from_secs(60), run)
            .await
            .is_err());

        let opened = opened.lock().unwrap();
        // 800ms doubling to 30s, each with up to 100% jitter: 3 to 8 attempts.
        for resource in WATCHED_PREFIXES {
            let attempts = opened.iter().filter(|p| **p == resource).count();
            assert!(
                (3..=8).contains(&attempts),
                "{resource}: {attempts} attempts in 60s"
            );
        }
        assert!(!opened.contains(&"/registry/pods/"));
    }

    /// Each resource has its own reflector upstream: a broken one neither
    /// reopens nor silences the others.
    #[tokio::test(start_paused = true)]
    async fn a_broken_watch_leaves_the_others_running() {
        let (tx, rx) = futures::channel::mpsc::unbounded();
        let services = Arc::new(Mutex::new(Some(rx)));
        let services_opened = Arc::new(AtomicUsize::new(0));
        let syncs = Arc::new(AtomicUsize::new(0));
        let (opened, counted) = (Arc::clone(&services_opened), Arc::clone(&syncs));
        let run = watch_loop(
            move |prefix| {
                let stream = if prefix == "/registry/services/" {
                    opened.fetch_add(1, SeqCst);
                    match services.lock().unwrap().take() {
                        Some(rx) => rx.boxed(),
                        None => stream::pending().boxed(),
                    }
                } else {
                    stream::empty().boxed()
                };
                async { Ok(stream) }
            },
            || {},
            move || {
                counted.fetch_add(1, SeqCst);
            },
        );
        let send = async {
            tokio::time::sleep(Duration::from_secs(60)).await;
            let before = syncs.load(SeqCst);
            tx.unbounded_send(Ok(WatchEvent::Deleted("k".into(), "v".into())))
                .unwrap();
            tokio::time::sleep(Duration::from_millis(1)).await;
            assert_eq!(syncs.load(SeqCst), before + 1);
        };
        tokio::select! {
            never = run => match never {},
            () = send => {}
        }
        assert_eq!(services_opened.load(SeqCst), 1);
    }
}

//! The lease candidate controller of coordinated leader election, a port of
//! client-go `tools/leaderelection/leasecandidate.go` (release-1.35): it
//! creates this instance's `LeaseCandidate` and renews it, at once when the
//! coordinated election controller pings it.

use crate::{build_key, Storage, WorkQueue};
use chrono::Utc;
use futures::StreamExt;
use kubernetes_rs_common::resources::coordination::{LeaseCandidate, LeaseCandidateSpec};
use kubernetes_rs_common::signal::ShutdownContext;
use kubernetes_rs_common::{Error, Result};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tracing::{error, info};

/// `requeueInterval` (leasecandidate.go:39).
const REQUEUE_INTERVAL: Duration = Duration::from_secs(5 * 60);

/// `leaderelection.LeaseCandidate`.
pub struct LeaseCandidateController<S: Storage> {
    storage: Arc<S>,
    namespace: String,
    name: String,
    spec: LeaseCandidateSpec,
    synced: Arc<AtomicBool>,
}

impl<S: Storage + 'static> LeaseCandidateController<S> {
    /// `NewCandidate`: `name` is the lock identity of this instance and
    /// `spec` carries the lease name, versions and strategy.
    pub fn new(
        storage: Arc<S>,
        namespace: impl Into<String>,
        name: impl Into<String>,
        spec: LeaseCandidateSpec,
    ) -> Self {
        Self {
            storage,
            namespace: namespace.into(),
            name: name.into(),
            spec,
            synced: Arc::default(),
        }
    }

    /// Set `flag` once the informer has synced (`HasSynced`), for the
    /// `informer-sync` readiness check.
    pub fn with_synced_flag(mut self, flag: Arc<AtomicBool>) -> Self {
        self.synced = flag;
        self
    }

    fn key(&self) -> String {
        build_key("leasecandidates", Some(&self.namespace), &self.name)
    }

    /// `Run`: returns when `ctx` is cancelled.
    pub async fn run(&self, ctx: ShutdownContext) {
        let queue = WorkQueue::named("leasecandidate");
        let worker = async {
            while let Some(key) = queue.get().await {
                match self.ensure_lease().await {
                    Ok(()) => {
                        queue.forget(&key).await;
                        queue.add_after(key.clone(), REQUEUE_INTERVAL).await;
                    }
                    Err(e) => {
                        error!(error = %e, "Ensuring lease failed");
                        queue.requeue_rate_limited(key.clone()).await;
                    }
                }
                queue.done(&key).await;
            }
        };
        tokio::select! {
            _ = ctx.cancelled() => {}
            _ = self.inform(&queue) => {}
            _ = worker => {}
        }
        queue.shutdown().await;
    }

    /// The informer on this candidate alone (`metadata.name` field selector):
    /// enqueue when it has been pinged since its last renewal.
    async fn inform(&self, queue: &WorkQueue) {
        let prefix = crate::build_prefix("leasecandidates", Some(&self.namespace));
        let key = self.key();
        loop {
            let watch = self.storage.watch(&prefix).await;
            match watch {
                Ok(mut events) => {
                    // The informer has synced only once its LIST succeeded
                    // (`WaitForNamedCacheSync`); any failure, a 404 for an
                    // unserved API included, is retried.
                    match self.storage.list::<LeaseCandidate>(&prefix).await {
                        Ok(candidates) => {
                            let own = candidates.iter().find(|c| c.metadata.name == self.name);
                            if let Some(candidate) = own {
                                self.enqueue_if_pinged(queue, candidate).await;
                            }
                        }
                        Err(e) => {
                            error!(error = %e, "Failed to list lease candidates");
                            tokio::time::sleep(Duration::from_secs(1)).await;
                            continue;
                        }
                    }
                    // `enqueueLease` once the informer has synced.
                    if !self.synced.swap(true, Ordering::SeqCst) {
                        queue.add(self.name.clone()).await;
                    }
                    while let Some(Ok(event)) = events.next().await {
                        if let crate::WatchEvent::Modified(k, value) = event {
                            if k != key {
                                continue;
                            }
                            if let Ok(candidate) = serde_json::from_str(&value) {
                                self.enqueue_if_pinged(queue, &candidate).await;
                            }
                        }
                    }
                }
                Err(e) => error!(error = %e, "Failed to watch lease candidates"),
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    async fn enqueue_if_pinged(&self, queue: &WorkQueue, candidate: &LeaseCandidate) {
        let spec = &candidate.spec;
        if spec.ping_time.is_some() && spec.ping_time > spec.renew_time {
            queue.add(self.name.clone()).await;
        }
    }

    /// `ensureLease`: create the candidate, or renew it if it exists.
    pub async fn ensure_lease(&self) -> Result<()> {
        let key = self.key();
        match self.storage.get::<LeaseCandidate>(&key).await {
            Ok(mut candidate) => {
                candidate.spec.renew_time = Some(Utc::now());
                self.storage.update(&key, &candidate).await?;
            }
            Err(Error::NotFound(_)) => {
                info!(name = %self.name, "Creating lease candidate");
                let mut candidate = LeaseCandidate::default();
                candidate.type_meta.api_version = "coordination.k8s.io/v1beta1".into();
                candidate.type_meta.kind = "LeaseCandidate".into();
                candidate.metadata.name = self.name.clone();
                candidate.metadata.namespace = Some(self.namespace.clone());
                candidate.spec = self.spec.clone();
                candidate.spec.renew_time = Some(Utc::now());
                self.storage.create(&key, &candidate).await?;
            }
            Err(e) => return Err(e),
        }
        Ok(())
    }
}

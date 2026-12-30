pub mod advanced;
pub mod api_cache;
pub mod api_calls;
pub mod api_dispatcher;
pub mod async_binding;
pub mod async_preemption;
pub mod batch;
pub mod cache;
pub mod call_queue;
#[doc(hidden)]
pub mod cli;
pub mod component_config;
pub mod configz;
pub mod data_plane;
pub mod debugger;
pub mod default_preemption;
pub mod default_selector_listers;
pub mod device_taint_rules;
pub mod diagnosis;
pub mod dra_allocate;
pub mod dra_allocated;
pub mod dra_allocator;
pub mod dra_cel;
pub mod dra_claim;
pub mod dra_constraints;
pub mod dra_counters;
pub mod dra_pools;
pub mod dra_request;
pub mod dra_selectors;
pub mod dra_setup;
pub mod dra_taints;
pub mod extender;
pub mod framework;
pub mod framework_runtime;
pub mod fwk;
pub mod goroutines_limiter;
pub mod healthz;
pub mod in_tree;
pub mod informer_startup;
pub mod inter_pod_affinity_filter;
pub mod inter_pod_affinity_score;
pub mod metrics;
pub mod metrics_resources;
pub mod node_declared_features;
pub mod node_tree;
pub mod node_volume_limits;
pub mod parallelize;
pub mod plugins;
pub mod pod_topology_spread_filter;
pub mod pod_topology_spread_score;
pub mod profile;
pub mod queue;
pub mod resource_events;
pub mod resource_slice_cache;
pub mod scheduler;
pub mod scheduler_config;
pub mod score;
pub mod signers;
pub mod volume_assume;
pub mod volume_bind;
pub mod volume_binding;
pub mod waiting_pods;

use kubernetes_rs_storage::StorageBackend;
use std::sync::Arc;
use tracing::info;

/// Configuration for the scheduler component.
pub struct SchedulerConfig {
    pub interval: u64,
    /// Scheduling profiles by scheduler name (from `--scheduler-config`);
    /// a single `default-scheduler` profile by default.
    pub profiles: profile::Map,
}

/// Run the scheduler component.
///
/// This is the main entry point for embedding the scheduler in the all-in-one binary.
/// Runs the scheduling loop until the process is terminated.
pub async fn run(storage: Arc<StorageBackend>, config: SchedulerConfig) -> anyhow::Result<()> {
    info!("Starting kubernetes-rs Scheduler");

    let scheduler = Arc::new(scheduler::Scheduler::new_with_profiles(
        storage,
        config.interval,
        config.profiles,
    ));
    scheduler.run().await?;

    Ok(())
}

/// Run the scheduler as an api-server client, reading pod/node/volume
/// state from informers and writing through the binding/status subresources
/// and events — no direct storage handle.
///
/// This is the in-process counterpart of the binary's `--api-server-url`
/// mode: the all-in-one binary calls this with an [`kubernetes_rs_client::http::ApiClient`]
/// pointed at its embedded api-server over loopback, so DNS/scheduler all share
/// the same trust boundary (only the api-server touches storage).
///
/// `stop` is the scheduler's context: the informers and `sched.Run(ctx)` end
/// when it is cancelled (cmd/kube-scheduler/app/server.go:271-308), during the
/// initial sync too.
pub async fn run_with_api(
    client: Arc<kubernetes_rs_client::http::ApiClient>,
    config: SchedulerConfig,
    stop: kubernetes_rs_common::signal::ShutdownContext,
) -> anyhow::Result<()> {
    info!("Starting kubernetes-rs Scheduler (API mode)");

    let backend = data_plane::ApiBackend::new(client);
    let scheduler = Arc::new(
        scheduler::Scheduler::new_api_with_profiles(backend, config.interval, config.profiles)
            .with_informer_stop(stop.clone()),
    );
    tokio::select! {
        r = scheduler.run() => r?,
        _ = stop.cancelled() => {}
    }

    Ok(())
}

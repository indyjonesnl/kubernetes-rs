//! API Priority and Fairness configuration producer: keeps the mandatory and
//! suggested FlowSchemas and PriorityLevelConfigurations in storage.
//!
//! Port of `pkg/registry/flowcontrol/rest/storage_flowcontrol.go:104-233`
//! (`ensureAPFBootstrapConfiguration`) and
//! `pkg/registry/flowcontrol/ensurer/strategy.go` (release-1.35). Upstream's
//! ensurer goes through the loopback client; here it writes to storage
//! directly, so it sets the fields the create/update strategies would
//! (uid, creationTimestamp, generation).

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use kubernetes_rs_common::Error;
use kubernetes_rs_resources::flowcontrol::{
    FlowSchema, FlowSchemaSpec, PriorityLevelConfiguration, PriorityLevelConfigurationSpec,
};
use kubernetes_rs_storage::{build_key, Storage};
use kubernetes_rs_types::types::ObjectMeta;
use kubernetes_rs_validation::flowcontrol_bootstrap::{
    mandatory_flow_schema, mandatory_priority_level_configuration, semantic_equal,
    suggested_flow_schemas, suggested_priority_level_configurations, MANDATORY_FLOW_SCHEMA_NAMES,
    MANDATORY_PRIORITY_LEVEL_NAMES,
};
use serde::{de::DeserializeOwned, Serialize};
use tracing::{info, warn};

/// `PostStartHookName` (storage_flowcontrol.go:45).
pub const APF_CONFIG_PRODUCER_HOOK: &str = "priority-and-fairness-config-producer";

const AUTO_UPDATE_ANNOTATION: &str = "apf.kubernetes.io/autoupdate-spec";

/// The parts of the two bootstrap kinds the ensurer works on.
trait ApfObject: Clone + Serialize + DeserializeOwned + Send + Sync {
    const RESOURCE: &'static str;
    fn metadata(&mut self) -> &mut ObjectMeta;
    /// `ReplaceSpec`.
    fn replace_spec(&mut self, from: &Self);
    /// `SpecEqualish(bootstrap, current)`. The bootstrap objects are fixed
    /// points of the API defaulting (bootstrap/default.go:30-35).
    fn spec_equalish(&self, current: &Self) -> bool;
}

impl ApfObject for FlowSchema {
    const RESOURCE: &'static str = "flowschemas";
    fn metadata(&mut self) -> &mut ObjectMeta {
        &mut self.metadata
    }
    fn replace_spec(&mut self, from: &Self) {
        self.spec = from.spec.clone();
    }
    fn spec_equalish(&self, current: &Self) -> bool {
        semantic_equal::<FlowSchemaSpec>(&self.spec, &current.spec)
    }
}

impl ApfObject for PriorityLevelConfiguration {
    const RESOURCE: &'static str = "prioritylevelconfigurations";
    fn metadata(&mut self) -> &mut ObjectMeta {
        &mut self.metadata
    }
    fn replace_spec(&mut self, from: &Self) {
        self.spec = from.spec.clone();
    }
    /// `plcSpecEqualish`: an operator may tune the shares of `exempt`.
    fn spec_equalish(&self, current: &Self) -> bool {
        let mut expected: PriorityLevelConfigurationSpec = self.spec.clone();
        if self.metadata.name == "exempt" {
            let (Some(wanted), Some(actual)) = (expected.exempt.as_mut(), &current.spec.exempt)
            else {
                return false;
            };
            wanted.nominal_concurrency_shares = actual.nominal_concurrency_shares;
            wanted.lendable_percent = actual.lendable_percent;
        }
        semantic_equal(&expected, &current.spec)
    }
}

/// `strconv.ParseBool`.
fn parse_bool(s: &str) -> Option<bool> {
    match s {
        "1" | "t" | "T" | "TRUE" | "true" | "True" => Some(true),
        "0" | "f" | "F" | "FALSE" | "false" | "False" => Some(false),
        _ => None,
    }
}

fn auto_update_annotation(meta: &ObjectMeta) -> Option<bool> {
    meta.annotations
        .as_ref()
        .and_then(|a| a.get(AUTO_UPDATE_ANNOTATION))
        .and_then(|v| parse_bool(v))
}

/// `strategy.ReviseIfNeeded`: `None` when `current` is up to date. `always` is
/// the mandatory strategy (`alwaysAutoUpdateSpec`).
fn revise<T: ApfObject>(mut current: T, bootstrap: T, always: bool) -> Option<T> {
    // `shouldUpdateSpec`: without a boolean annotation, an object the operator
    // never changed (generation 1) is still ours to update.
    let meta = current.metadata();
    let annotated = auto_update_annotation(meta);
    let auto_update = always || annotated.unwrap_or(meta.generation == Some(1));
    let annotation_changed = annotated != Some(auto_update);
    let spec_changed = auto_update && !bootstrap.spec_equalish(&current);
    if !annotation_changed && !spec_changed {
        return None;
    }
    if spec_changed {
        current.replace_spec(&bootstrap);
        let meta = current.metadata();
        meta.generation = Some(meta.generation.unwrap_or(0) + 1);
    }
    if annotation_changed {
        current
            .metadata()
            .annotations
            .get_or_insert_with(Default::default)
            .insert(AUTO_UPDATE_ANNOTATION.to_string(), auto_update.to_string());
    }
    Some(current)
}

/// `EnsureConfiguration`.
async fn ensure_one<T: ApfObject, S: Storage>(
    storage: &S,
    mut bootstrap: T,
    always: bool,
) -> Result<()> {
    let name = bootstrap.metadata().name.clone();
    let key = build_key(T::RESOURCE, None, &name);
    let current: T = match storage.get(&key).await {
        Ok(current) => current,
        Err(Error::NotFound(_)) => {
            let mut object = bootstrap.clone();
            let meta = object.metadata();
            meta.ensure_uid();
            meta.ensure_creation_timestamp();
            meta.generation = Some(1);
            match storage.create(&key, &object).await {
                Ok(_) => {
                    info!("Successfully created {} {name}", T::RESOURCE);
                    return Ok(());
                }
                // Something created it concurrently: check it like any other.
                Err(Error::AlreadyExists(_)) => storage.get(&key).await?,
                Err(e) => return Err(e.into()),
            }
        }
        Err(e) => return Err(e.into()),
    };
    let Some(revised) = revise(current, bootstrap, always) else {
        return Ok(());
    };
    match storage.update(&key, &revised).await {
        Ok(_) => info!("Updated {} {name}", T::RESOURCE),
        // Something updated it concurrently; the next round checks it.
        Err(Error::Conflict(_)) => {}
        Err(e) => return Err(e.into()),
    }
    Ok(())
}

/// `RemoveUnwantedObjects`: delete auto-updated objects that are no longer
/// part of the bootstrap configuration.
async fn remove_unwanted<T: ApfObject, S: Storage>(storage: &S, wanted: &[String]) -> Result<()> {
    let current: Vec<T> = storage.list(&build_key(T::RESOURCE, None, "")).await?;
    for mut object in current {
        let meta = object.metadata();
        if wanted.contains(&meta.name) || auto_update_annotation(meta) != Some(true) {
            continue;
        }
        match storage
            .delete(&build_key(T::RESOURCE, None, &meta.name))
            .await
        {
            Ok(()) => info!(
                "Successfully deleted the unwanted {} {}",
                T::RESOURCE,
                meta.name
            ),
            Err(Error::NotFound(_)) => {}
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}

/// Suggested, then mandatory, then dangling objects of one kind.
async fn ensure_kind<T: ApfObject, S: Storage>(
    storage: &S,
    suggested: Vec<T>,
    mandatory: Vec<T>,
) -> Result<()> {
    let mut wanted = Vec::new();
    for (objects, always) in [(suggested, false), (mandatory, true)] {
        for mut object in objects {
            wanted.push(object.metadata().name.clone());
            ensure_one(storage, object, always).await?;
        }
    }
    remove_unwanted::<T, S>(storage, &wanted).await
}

/// `ensure` (storage_flowcontrol.go:164-183): priority levels before the flow
/// schemas that reference them.
pub async fn ensure_apf_configuration<S: Storage>(storage: &S) -> Result<()> {
    ensure_kind::<PriorityLevelConfiguration, S>(
        storage,
        suggested_priority_level_configurations(),
        MANDATORY_PRIORITY_LEVEL_NAMES
            .iter()
            .filter_map(|n| mandatory_priority_level_configuration(n))
            .collect(),
    )
    .await?;
    ensure_kind::<FlowSchema, S>(
        storage,
        suggested_flow_schemas(),
        MANDATORY_FLOW_SCHEMA_NAMES
            .iter()
            .filter_map(|n| mandatory_flow_schema(n))
            .collect(),
    )
    .await
}

/// Re-ensure the configuration every `period` until `stop` completes
/// (`wait.PollImmediateUntil(time.Minute, ..., hookContext.Done())`,
/// storage_flowcontrol.go:147-159).
pub async fn reconcile_until<S: Storage>(
    storage: &S,
    period: Duration,
    stop: impl std::future::Future<Output = ()>,
) {
    // `wait.PollImmediateUntil` (storage_flowcontrol.go:154-165): the first
    // round runs at once.
    let reconcile = async {
        loop {
            if let Err(e) = ensure_apf_configuration(storage).await {
                warn!("APF bootstrap ensurer ran into error, will retry later: {e}");
            }
            tokio::time::sleep(period).await;
        }
    };
    tokio::select! {
        () = stop => info!("APF bootstrap ensurer is exiting"),
        () = reconcile => {}
    }
}

/// The `priority-and-fairness-config-producer` PostStartHook
/// (storage_flowcontrol.go:104-162): retry every second for up to 5 minutes
/// until the configuration is in place, then re-ensure it every minute.
/// `stop` (the server shutting down) ends both.
pub fn spawn_apf_config_producer_hook<S: Storage + 'static>(
    storage: Arc<S>,
    stop: impl std::future::Future<Output = ()> + Send + 'static,
) {
    kubernetes_rs_apiserver_core::post_start_hooks::spawn_hook(
        APF_CONFIG_PRODUCER_HOOK,
        async move {
            let mut stop = Box::pin(stop);
            // `wait.PollImmediateUntilWithContext` under a 5 minute context
            // (storage_flowcontrol.go:130-147). The deadline is the context's,
            // so it bounds the immediate attempt and any attempt in flight:
            // `wait::poll`'s own timeout starts only after the immediate one.
            let initialize = tokio::time::timeout(
                Duration::from_secs(300),
                kubernetes_rs_common::wait::poll::<std::convert::Infallible, _>(
                    std::future::pending::<()>(),
                    true,
                    Duration::from_secs(1),
                    Duration::ZERO,
                    || {
                        let storage = storage.clone();
                        async move {
                            match ensure_apf_configuration(storage.as_ref()).await {
                                Ok(()) => Ok(true),
                                Err(e) => {
                                    warn!("APF bootstrap ensurer ran into error, will retry later: {e}");
                                    Ok(false)
                                }
                            }
                        }
                    },
                ),
            );
            tokio::select! {
                () = &mut stop => return Ok(()),
                // The condition never errors, so a failure is
                // `wait.ErrWaitTimeout`.
                initialized = initialize => {
                    if !matches!(initialized, Ok(Ok(()))) {
                        return Err(anyhow::anyhow!(
                            "unable to initialize APF bootstrap configuration: \
                             timed out waiting for the condition"
                        ));
                    }
                }
            }
            tokio::spawn(async move {
                reconcile_until(storage.as_ref(), Duration::from_secs(60), stop).await
            });
            Ok::<(), anyhow::Error>(())
        },
    );
}

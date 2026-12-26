//! The Service, ReplicationController, ReplicaSet and StatefulSet listers the
//! PodTopologySpread queueing hints need for `helper.DefaultSelector`.
//!
//! Ported from upstream (release-1.35)
//! `pkg/scheduler/framework/plugins/podtopologyspread/plugin.go` `setListers`
//! (`:128-133`), called by `New` (`:117-122`) when there are default
//! constraints. Hint functions are synchronous, so the listers are a cache
//! kept current by `resource_events::start_default_selector_feeds`. Only the
//! selectors are stored: nothing else is read.
//!
//! Upstream also starts the informers for `ScheduleAnyway`-only defaults
//! (`defaultingType: System`), for scoring. Our filter and score read through
//! the data plane, and `buildDefaultConstraints` returns before it touches a
//! lister when no default matches the action (`common.go:57-61`), so the hints
//! only need them for a `DoNotSchedule` default.

use crate::pod_topology_spread_score::{
    default_selector_owner, DefaultSelectorInputs, OwnerKind, OwnerSelector,
};
use crate::profile::Profile;
use kubernetes_rs_common::resources::{
    Pod, ReplicaSet, ReplicationController, Service, StatefulSet,
};
use kubernetes_rs_common::types::{LabelSelector, ObjectMeta};
use std::collections::HashMap;
use std::sync::{Arc, PoisonError, RwLock};

/// Objects by namespace, then name.
type Namespaced<T> = HashMap<String, HashMap<String, T>>;

#[derive(Default)]
struct Store {
    services: Namespaced<Option<HashMap<String, String>>>,
    replication_controllers: Namespaced<Option<HashMap<String, String>>>,
    replica_sets: Namespaced<Option<LabelSelector>>,
    stateful_sets: Namespaced<Option<LabelSelector>>,
}

/// Shared by the hint functions and the feeds that fill it.
#[derive(Clone, Default)]
pub struct DefaultSelectorListers(Arc<RwLock<Store>>);

fn namespace(meta: &ObjectMeta) -> &str {
    meta.namespace.as_deref().unwrap_or("default")
}

fn set<T>(map: &mut Namespaced<T>, meta: &ObjectMeta, value: Option<T>) {
    let ns = map.entry(namespace(meta).to_string()).or_default();
    match value {
        Some(v) => {
            ns.insert(meta.name.clone(), v);
        }
        None => {
            ns.remove(&meta.name);
        }
    }
}

impl DefaultSelectorListers {
    /// Whether a profile's hints will call `DefaultSelector`: it has a
    /// `DoNotSchedule` default constraint.
    pub fn needed<'a>(profiles: impl IntoIterator<Item = &'a Profile>) -> bool {
        profiles.into_iter().any(|p| {
            p.framework
                .enqueue_extension_plugins()
                .iter()
                .any(|name| *name == crate::framework_runtime::names::POD_TOPOLOGY_SPREAD)
                && p.pod_topology_spread
                    .default_constraints
                    .iter()
                    .any(|c| c.when_unsatisfiable == "DoNotSchedule")
        })
    }

    fn write(&self) -> std::sync::RwLockWriteGuard<'_, Store> {
        self.0.write().unwrap_or_else(PoisonError::into_inner)
    }

    /// Mirror an upsert (`deleted == false`) or delete of a Service.
    pub fn service(&self, o: &Service, deleted: bool) {
        let value = (!deleted).then(|| o.spec.selector.clone());
        set(&mut self.write().services, &o.metadata, value);
    }

    pub fn replication_controller(&self, o: &ReplicationController, deleted: bool) {
        let value = (!deleted).then(|| o.spec.selector.clone());
        set(
            &mut self.write().replication_controllers,
            &o.metadata,
            value,
        );
    }

    pub fn replica_set(&self, o: &ReplicaSet, deleted: bool) {
        let value = (!deleted).then(|| o.spec.selector.clone());
        set(&mut self.write().replica_sets, &o.metadata, value);
    }

    pub fn stateful_set(&self, o: &StatefulSet, deleted: bool) {
        let value = (!deleted).then(|| o.spec.selector.clone());
        set(&mut self.write().stateful_sets, &o.metadata, value);
    }

    /// What `DefaultSelector` reads for `pod`.
    pub fn inputs(&self, pod: &Pod) -> DefaultSelectorInputs {
        let store = self.0.read().unwrap_or_else(PoisonError::into_inner);
        let ns = namespace(&pod.metadata);
        let service_selectors = store
            .services
            .get(ns)
            .map(|s| s.values().cloned().collect())
            .unwrap_or_default();
        let owner = default_selector_owner(pod).and_then(|(kind, name)| match kind {
            OwnerKind::ReplicationController => store
                .replication_controllers
                .get(ns)?
                .get(&name)
                .map(|s| OwnerSelector::ReplicationController(s.clone())),
            OwnerKind::ReplicaSet => store
                .replica_sets
                .get(ns)?
                .get(&name)
                .map(|s| OwnerSelector::Selector(s.clone())),
            OwnerKind::StatefulSet => store
                .stateful_sets
                .get(ns)?
                .get(&name)
                .map(|s| OwnerSelector::Selector(s.clone())),
        });
        DefaultSelectorInputs {
            service_selectors,
            owner,
        }
    }
}

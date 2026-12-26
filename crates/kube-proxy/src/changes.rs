//! The proxier's side of the Service and EndpointSlice informers:
//! `OnService{Add,Update,Delete}`, `OnEndpointSlice*`, `On*Synced` and the
//! state they feed (`serviceChanges`, `endpointsChanges`, `svcPortMap`,
//! `endpointsMap`; pkg/proxy/iptables/proxier.go:545-640).
//!
//! Handlers only record changes in the trackers; a sync applies them to the
//! maps (proxier.go:760-761), so it reads no Service or EndpointSlice.

use kubernetes_rs_common::resources::{EndpointSlice, Service};

use crate::endpoints_map::{
    update_endpoints_map, EndpointsChangeTracker, IpFamily as EndpointsFamily,
    UpdateEndpointsMapResult,
};
use crate::endpointslice_cache::EndpointsMap;
use crate::iptables::IpFamily;
use crate::service_map::{ServiceChangeTracker, ServicePortMap, UpdateServiceMapResult};

/// `apis.LabelServiceProxyName` (pkg/proxy/apis/well_known_labels.go:22).
const LABEL_SERVICE_PROXY_NAME: &str = "service.kubernetes.io/service-proxy-name";
/// `v1.IsHeadlessService` (core/v1/well_known_labels.go:64).
const LABEL_HEADLESS_SERVICE: &str = "service.kubernetes.io/headless";

/// The informers' label selector (cmd/kube-proxy/app/server.go:563-579):
/// `!service.kubernetes.io/service-proxy-name,!service.kubernetes.io/headless`.
fn proxied(labels: Option<&std::collections::HashMap<String, String>>) -> bool {
    labels.is_none_or(|l| {
        !l.contains_key(LABEL_SERVICE_PROXY_NAME) && !l.contains_key(LABEL_HEADLESS_SERVICE)
    })
}

/// An object outside the informer's selector does not exist for the proxier:
/// one that leaves it is a delete, one that enters it an add.
fn selected_service(s: &Service) -> bool {
    proxied(s.metadata.labels.as_ref()) && s.spec.cluster_ip.as_deref() != Some("None")
}

pub(crate) struct ProxyChanges {
    service_changes: ServiceChangeTracker,
    endpoints_changes: EndpointsChangeTracker,
    pub(crate) service_map: ServicePortMap,
    pub(crate) endpoints_map: EndpointsMap,
    services_synced: bool,
    endpoint_slices_synced: bool,
    /// What the test informers listed last (`proxy_failure_tests`).
    #[cfg(test)]
    pub(crate) listed: (Vec<Service>, Vec<EndpointSlice>),
}

impl ProxyChanges {
    #[cfg(test)]
    pub(crate) fn new(node_name: &str) -> Self {
        Self::new_for_family(node_name, IpFamily::V4)
    }

    pub(crate) fn new_for_family(node_name: &str, family: IpFamily) -> Self {
        let endpoints_family = match family {
            IpFamily::V4 => EndpointsFamily::IPv4,
            IpFamily::V6 => EndpointsFamily::IPv6,
        };
        Self {
            service_changes: ServiceChangeTracker::new(family, None),
            endpoints_changes: EndpointsChangeTracker::new(endpoints_family, node_name, None),
            service_map: ServicePortMap::new(),
            endpoints_map: EndpointsMap::new(),
            services_synced: false,
            endpoint_slices_synced: false,
            #[cfg(test)]
            listed: Default::default(),
        }
    }

    /// `OnServiceUpdate` (proxier.go:555-559), `old`/`new` being `None` for an
    /// add/delete. True when a sync is due.
    pub(crate) fn on_service(&mut self, old: Option<&Service>, new: Option<&Service>) -> bool {
        let old = old.filter(|s| selected_service(s));
        let new = new.filter(|s| selected_service(s));
        self.service_changes.update(old, new) && self.is_initialized()
    }

    /// `OnEndpointSlice{Add,Update,Delete}` (proxier.go:587-610).
    pub(crate) fn on_endpoint_slice(
        &mut self,
        old: Option<&EndpointSlice>,
        new: Option<&EndpointSlice>,
    ) -> bool {
        let selected = |s: &&EndpointSlice| proxied(s.metadata.labels.as_ref());
        let changed = match (new.filter(selected), old.filter(selected)) {
            (Some(new), _) => self.endpoints_changes.endpoint_slice_update(new, false),
            (None, Some(old)) => self.endpoints_changes.endpoint_slice_update(old, true),
            (None, None) => false,
        };
        changed && self.is_initialized()
    }

    /// `OnServiceSynced` (proxier.go:570-578).
    pub(crate) fn on_services_synced(&mut self) {
        self.services_synced = true;
    }

    /// `OnEndpointSlicesSynced` (proxier.go:614-622).
    pub(crate) fn on_endpoint_slices_synced(&mut self) {
        self.endpoint_slices_synced = true;
    }

    /// `isInitialized`: both informers have delivered their initial list.
    pub(crate) fn is_initialized(&self) -> bool {
        self.services_synced && self.endpoint_slices_synced
    }

    /// `svcPortMap.Update` and `endpointsMap.Update` (proxier.go:760-761).
    pub(crate) fn apply(&mut self) -> (UpdateServiceMapResult, UpdateEndpointsMapResult) {
        (
            self.service_changes.apply(&mut self.service_map),
            update_endpoints_map(&mut self.endpoints_map, Some(&mut self.endpoints_changes)),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn service(labels: serde_json::Value) -> Service {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Service",
            "metadata": {"name": "s", "namespace": "d", "labels": labels},
            "spec": {"clusterIP": "10.96.0.1", "ports": [{"port": 80}]}
        }))
        .unwrap()
    }

    fn slice(labels: serde_json::Value) -> EndpointSlice {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice", "addressType": "IPv4",
            "metadata": {"name": "s-1", "namespace": "d", "labels": labels},
            "ports": [{"name": "", "port": 80, "protocol": "UDP"}],
            "endpoints": [{"addresses": ["10.0.0.1"]}]
        }))
        .unwrap()
    }

    /// The handlers ask for a sync only once initialized
    /// (proxier.go:555-559), and an object that leaves the informers' label
    /// selector is deleted.
    #[test]
    fn changes_are_applied_by_the_next_sync() {
        let ours = serde_json::json!({"kubernetes.io/service-name": "s"});
        let theirs = serde_json::json!({"kubernetes.io/service-name": "s",
            "service.kubernetes.io/service-proxy-name": "x"});
        let mut changes = ProxyChanges::new("n");
        let svc = service(serde_json::json!({}));
        assert!(!changes.on_service(None, Some(&svc)), "not initialized");
        changes.on_services_synced();
        assert!(!changes.is_initialized());
        changes.on_endpoint_slices_synced();
        assert!(changes.on_endpoint_slice(None, Some(&slice(ours.clone()))));
        assert!(changes.service_map.is_empty(), "applied by the sync only");

        let (services, endpoints) = changes.apply();
        assert_eq!(services.updated_services.len(), 1);
        assert!(endpoints.conntrack_cleanup_required, "a UDP port changed");
        assert_eq!(
            (changes.service_map.len(), changes.endpoints_map.len()),
            (1, 1)
        );

        let (_, endpoints) = changes.apply();
        assert!(!endpoints.conntrack_cleanup_required);
        assert!(endpoints.updated_services.is_empty());

        let moved = service(theirs.clone());
        assert!(changes.on_service(Some(&svc), Some(&moved)));
        assert!(changes.on_endpoint_slice(Some(&slice(ours)), Some(&slice(theirs))));
        changes.apply();
        assert!(changes.service_map.is_empty());
        assert!(changes.endpoints_map.is_empty());
    }
}

//! Port of `pkg/proxy/metaproxier/meta_proxier.go`: the informers' events are
//! dispatched to one proxier per IP family.

use std::sync::Arc;

use kubernetes_rs_common::resources::{EndpointSlice, Service};
use kubernetes_rs_storage::Storage;

use crate::informers;
use crate::iptables::IpFamily;
use crate::proxy::KubeProxy;
use crate::serve_metrics::{self, ProxyHealthServer};

/// One family's proxier and its `syncRunner`.
pub(crate) struct FamilyProxier<S: Storage> {
    pub(crate) family: IpFamily,
    pub(crate) proxy: Arc<tokio::sync::Mutex<KubeProxy<S>>>,
    pub(crate) run_now: Arc<dyn Fn() + Send + Sync>,
}

pub(crate) struct MetaProxier<S: Storage> {
    proxiers: Vec<FamilyProxier<S>>,
    health: ProxyHealthServer,
}

/// `metrics.SyncProxyRulesLastQueuedTimestamp...SetToCurrentTime()`
/// (iptables/proxier.go:527,539).
pub(crate) fn queue_sync_metrics(family: IpFamily) {
    serve_metrics::set_to_current_time(
        &serve_metrics::kube_proxy_metrics()
            .sync_proxy_rules_last_queued_timestamp
            .with_label_values(&[family.name()]),
    );
}

/// `Proxier.Sync` (iptables/proxier.go:523-529).
fn sync(health: &ProxyHealthServer, family: IpFamily, run_now: &dyn Fn()) {
    health.queued_update(family.name());
    queue_sync_metrics(family);
    run_now();
}

impl<S: Storage> MetaProxier<S> {
    pub(crate) fn new(proxiers: Vec<FamilyProxier<S>>, health: ProxyHealthServer) -> Self {
        Self { proxiers, health }
    }

    /// `metaProxier.Sync` (meta_proxier.go:46-49).
    pub(crate) fn sync_all(&self) -> impl Fn() + Send + Sync + Clone + 'static {
        let health = self.health.clone();
        let runners: Vec<_> = self
            .proxiers
            .iter()
            .map(|p| (p.family, Arc::clone(&p.run_now)))
            .collect();
        move || {
            for (family, run_now) in &runners {
                sync(&health, *family, run_now.as_ref());
            }
        }
    }
}

/// `OnService*` reaches both proxiers (meta_proxier.go:58-90).
impl<S: Storage + Send + Sync + 'static> informers::Handler<Service> for MetaProxier<S> {
    async fn on_change(&self, (old, new): informers::Change<Service>) {
        for p in &self.proxiers {
            if p.proxy.lock().await.on_service(old.as_ref(), new.as_ref()) {
                sync(&self.health, p.family, p.run_now.as_ref());
            }
        }
    }

    async fn on_synced(&self) {
        for p in &self.proxiers {
            p.proxy.lock().await.on_services_synced();
            // `OnServiceSynced` syncs unconditionally (proxier.go:576-577).
            (p.run_now)();
        }
    }
}

/// `OnEndpointSlice*` reaches the proxier of the slice's address type only
/// (meta_proxier.go:98-134).
impl<S: Storage + Send + Sync + 'static> informers::Handler<EndpointSlice> for MetaProxier<S> {
    async fn on_change(&self, (old, new): informers::Change<EndpointSlice>) {
        let Some(address_type) = new.as_ref().or(old.as_ref()).map(|s| &s.address_type) else {
            return;
        };
        for p in &self.proxiers {
            if p.family.name() != address_type {
                continue;
            }
            if p.proxy
                .lock()
                .await
                .on_endpoint_slice(old.as_ref(), new.as_ref())
            {
                sync(&self.health, p.family, p.run_now.as_ref());
            }
        }
    }

    async fn on_synced(&self) {
        for p in &self.proxiers {
            p.proxy.lock().await.on_endpoint_slices_synced();
            (p.run_now)();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::informers::Handler;
    use crate::service_health::{NamespacedName, ServiceHealthServer};
    use kubernetes_rs_storage::memory::MemoryStorage;
    use std::collections::HashMap;
    use std::sync::Mutex;

    #[derive(Default)]
    struct FakeHealth {
        services: Mutex<HashMap<NamespacedName, u16>>,
        endpoints: Mutex<HashMap<NamespacedName, usize>>,
    }

    impl ServiceHealthServer for FakeHealth {
        fn sync_services(&self, new: &HashMap<NamespacedName, u16>) -> std::io::Result<()> {
            *self.services.lock().unwrap() = new.clone();
            Ok(())
        }
        fn sync_endpoints(&self, new: &HashMap<NamespacedName, usize>) -> std::io::Result<()> {
            *self.endpoints.lock().unwrap() = new.clone();
            Ok(())
        }
    }

    fn slice(name: &str, address_type: &str, addresses: &[&str]) -> EndpointSlice {
        let endpoints: Vec<_> = addresses
            .iter()
            .map(|a| serde_json::json!({"addresses": [a], "nodeName": "n"}))
            .collect();
        serde_json::from_value(serde_json::json!({
            "apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice",
            "addressType": address_type,
            "metadata": {"name": name, "namespace": "d",
                "labels": {"kubernetes.io/service-name": "s"}},
            "ports": [{"name": "", "port": 80, "protocol": "TCP"}],
            "endpoints": endpoints
        }))
        .unwrap()
    }

    /// meta_proxier.go: a dual-stack Service reaches both proxiers, each slice
    /// only its family's, and each family has its own healthcheck server.
    #[tokio::test]
    async fn each_family_has_its_own_proxier_and_health_server() {
        let storage = Arc::new(MemoryStorage::new());
        let mut proxiers = Vec::new();
        let mut healths = Vec::new();
        for family in [IpFamily::V4, IpFamily::V6] {
            let mut proxy = KubeProxy::for_testing(Arc::clone(&storage), "n", family);
            let health = Arc::new(FakeHealth::default());
            proxy.set_service_health_server(health.clone());
            healths.push(health);
            proxiers.push(FamilyProxier {
                family,
                proxy: Arc::new(tokio::sync::Mutex::new(proxy)),
                run_now: Arc::new(|| {}),
            });
        }
        let proxies: Vec<_> = proxiers.iter().map(|p| Arc::clone(&p.proxy)).collect();
        let meta = MetaProxier::new(
            proxiers,
            ProxyHealthServer::new(std::time::Duration::from_secs(1)),
        );

        let service: Service = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Service", "metadata": {"name": "s", "namespace": "d"},
            "spec": {"type": "LoadBalancer", "externalTrafficPolicy": "Local",
                "healthCheckNodePort": 32000,
                "clusterIP": "10.96.0.1", "clusterIPs": ["10.96.0.1", "fd00:96::1"],
                "ipFamilies": ["IPv4", "IPv6"],
                "ports": [{"port": 80}]}
        }))
        .unwrap();
        meta.on_change((None, Some(service))).await;
        meta.on_change((None, Some(slice("v4", "IPv4", &["10.0.0.1"]))))
            .await;
        meta.on_change((None, Some(slice("v6", "IPv6", &["fd00::1", "fd00::2"]))))
            .await;
        Handler::<Service>::on_synced(&meta).await;
        Handler::<EndpointSlice>::on_synced(&meta).await;
        for proxy in &proxies {
            proxy.lock().await.apply_and_sync_service_health();
        }

        let name = NamespacedName::new("d".to_string(), "s".to_string());
        for (health, endpoints) in healths.iter().zip([1, 2]) {
            assert_eq!(health.services.lock().unwrap().get(&name), Some(&32000));
            assert_eq!(
                health.endpoints.lock().unwrap().get(&name),
                Some(&endpoints)
            );
        }
    }
}

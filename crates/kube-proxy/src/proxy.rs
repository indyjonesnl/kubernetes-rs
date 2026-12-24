use anyhow::{Context, Result};
use kubernetes_rs_common::resources::{EndpointSlice, Service};
use kubernetes_rs_storage::Storage;
use std::collections::{BTreeMap, BTreeSet};
use std::net::IpAddr;
use std::sync::Arc;
use tracing::{debug, error, info};

use crate::conntrack::{
    clean_stale_entries, new_conntracker, service_conntrack_infos, ConntrackInterface,
    IpFamily as ConntrackFamily, ServiceConntrackInfo,
};
use crate::endpointslice_cache::{EndpointsMap, NamespacedName, ServicePortName};
use crate::iptables::{IpFamily, IptablesManager};
use crate::service_health::ServiceHealthServer;
use crate::service_map::ServicePortMap;

/// The `ip_family` label of the (IPv4-only) proxier.
const IP_FAMILY_LABEL: &str = "IPv4";

/// The deferred latency observations of `syncProxyRules`
/// (iptables/proxier.go:752-758): made on drop, so every exit of a sync is
/// covered.
struct SyncLatency {
    start: std::time::Instant,
    full: bool,
}

impl Drop for SyncLatency {
    fn drop(&mut self) {
        let m = crate::serve_metrics::kube_proxy_metrics();
        let secs = self.start.elapsed().as_secs_f64();
        m.sync_proxy_rules_latency
            .with_label_values(&[IP_FAMILY_LABEL])
            .observe(secs);
        let kind = if self.full {
            &m.sync_full_proxy_rules_latency
        } else {
            &m.sync_partial_proxy_rules_latency
        };
        kind.with_label_values(&[IP_FAMILY_LABEL]).observe(secs);
    }
}

/// `IPTablesRestoreFailuresTotal` (proxier.go:1505).
fn record_restore_failure() {
    crate::serve_metrics::kube_proxy_metrics()
        .iptables_restore_failures_total
        .with_label_values(&[IP_FAMILY_LABEL])
        .inc();
}

/// `IPTablesPartialRestoreFailuresTotal` (proxier.go:771-773).
fn record_partial_restore_failure() {
    crate::serve_metrics::kube_proxy_metrics()
        .iptables_partial_restore_failures_total
        .with_label_values(&[IP_FAMILY_LABEL])
        .inc();
}

/// `IPTablesRulesTotal` / `IPTablesRulesLastSync` (proxier.go:1470-1473):
/// the total includes the nat rules a partial sync skipped, the last-sync
/// count only those written.
fn record_rule_counts(nat: &str, filter: &str, skipped_nat_rules: usize) {
    let m = crate::serve_metrics::kube_proxy_metrics();
    for (table, text, skipped) in [("filter", filter, 0), ("nat", nat, skipped_nat_rules)] {
        let rules = text.lines().filter(|l| l.starts_with("-A ")).count() as f64;
        m.iptables_rules_total
            .with_label_values(&[table, IP_FAMILY_LABEL])
            .set(rules + skipped as f64);
        m.iptables_rules_last_sync
            .with_label_values(&[table, IP_FAMILY_LABEL])
            .set(rules);
    }
}

/// proxier.go:1519-1524.
fn record_sync_success(no_local: crate::proxier_rules::NoLocalEndpoints) {
    let m = crate::serve_metrics::kube_proxy_metrics();
    m.sync_proxy_rules_no_local_endpoints_total
        .with_label_values(&["internal", IP_FAMILY_LABEL])
        .set(no_local.internal as f64);
    m.sync_proxy_rules_no_local_endpoints_total
        .with_label_values(&["external", IP_FAMILY_LABEL])
        .set(no_local.external as f64);
    crate::serve_metrics::set_to_current_time(
        &m.sync_proxy_rules_last_timestamp
            .with_label_values(&[IP_FAMILY_LABEL]),
    );
}

/// `proxyutil.FullSyncPeriod` (pkg/proxy/util/utils.go:41).
const FULL_SYNC_PERIOD: std::time::Duration = std::time::Duration::from_secs(60 * 60);

/// `largeClusterEndpointsThreshold` (iptables/proxier.go:87).
const LARGE_CLUSTER_ENDPOINTS_THRESHOLD: usize = 1000;

/// `doFullSync` (iptables/proxier.go:740-742); `since_last_full_sync` is
/// `None` while `needFullSync` is set.
fn full_sync_due(
    since_last_full_sync: Option<std::time::Duration>,
    large_cluster_mode: bool,
) -> bool {
    since_last_full_sync.is_none_or(|elapsed| elapsed > FULL_SYNC_PERIOD && !large_cluster_mode)
}

/// `topologyLabels`: the only Node label kube-proxy reads
/// (pkg/proxy/config/config.go:513-516).
const LABEL_TOPOLOGY_ZONE: &str = "topology.kubernetes.io/zone";

/// `apis.LabelServiceProxyName` (pkg/proxy/apis/well_known_labels.go:22).
const LABEL_SERVICE_PROXY_NAME: &str = "service.kubernetes.io/service-proxy-name";
/// `v1.IsHeadlessService` (core/v1/well_known_labels.go:64).
const LABEL_HEADLESS_SERVICE: &str = "service.kubernetes.io/headless";

/// `!service.kubernetes.io/service-proxy-name,!service.kubernetes.io/headless`.
fn proxied(labels: Option<&std::collections::HashMap<String, String>>) -> bool {
    labels.is_none_or(|l| {
        !l.contains_key(LABEL_SERVICE_PROXY_NAME) && !l.contains_key(LABEL_HEADLESS_SERVICE)
    })
}

/// The state the rules were last restored from, to tell which services a
/// partial sync has to write.
struct SyncedState {
    services: ServicePortMap,
    endpoints: EndpointsMap,
    zone: Option<String>,
    node_ip: Option<IpAddr>,
}

/// `serviceUpdateResult.UpdatedServices` plus
/// `endpointUpdateResult.UpdatedServices` (proxier.go:760-761). This proxier
/// re-lists on every sync instead of tracking watch events, so the changed
/// services are those whose map entries differ.
fn updated_services(
    previous: &SyncedState,
    services: &ServicePortMap,
    endpoints: &EndpointsMap,
) -> BTreeSet<NamespacedName> {
    fn changed<V: PartialEq>(
        previous: &BTreeMap<ServicePortName, V>,
        current: &BTreeMap<ServicePortName, V>,
        out: &mut BTreeSet<NamespacedName>,
    ) {
        for name in previous.keys().chain(current.keys()) {
            if previous.get(name) != current.get(name) {
                out.insert(name.namespaced_name.clone());
            }
        }
    }
    let mut updated = BTreeSet::new();
    changed(&previous.services, services, &mut updated);
    changed(&previous.endpoints, endpoints, &mut updated);
    updated
}

/// KubeProxy manages service networking through iptables rules.
///
/// Generic over the storage seam so the SAME proxy runs against either a real
/// `StorageBackend` (all-in-one) or `ApiStorage` (in-cluster compose service,
/// reading Services/EndpointSlices from the api-server).
pub struct KubeProxy<S: Storage> {
    storage: Arc<S>,
    iptables: IptablesManager,
    /// Name of the node we're running on.
    node_name: String,
    /// Hash of last synced state to avoid unnecessary flush+rebuild cycles.
    /// K8s uses iptables-restore for atomic updates; we approximate by skipping
    /// sync when state hasn't changed, eliminating the flush gap.
    last_sync_hash: u64,
    /// `forceSyncProxyRules`: set by the iptables canary monitor after a flush
    /// so the next sync rewrites everything even when state is unchanged.
    force_sync: Arc<std::sync::atomic::AtomicBool>,
    /// `proxier.lastFullSync`; `None` is `proxier.needFullSync`.
    last_full_sync: Option<std::time::Instant>,
    /// `proxier.largeClusterMode`, as of the last sync that had changes.
    large_cluster_mode: bool,
    /// `--bind-address`, when it overrides the node IP.
    bind_ip: Option<IpAddr>,
    /// What the last successful restore was rendered from.
    last_synced: Option<SyncedState>,
    /// `proxier.serviceHealthServer` (iptables/proxier.go:171). `None` until
    /// the diagnostics listeners are set up.
    service_health_server: Option<Arc<dyn ServiceHealthServer>>,
    /// `proxier.conntrack` (iptables/proxier.go): the conntrack table
    /// interface. `None` disables stale-entry cleanup.
    conntrack: Option<SharedConntrack>,
    /// Serving UDP endpoints per service port at the last cleanup, to decide
    /// `ConntrackCleanupRequired` (see [`Self::reconcile_conntrack`]).
    last_udp_endpoints: Option<UdpEndpoints>,
}

/// A conntrack interface shared with the blocking task that runs the netlink
/// round trips.
type SharedConntrack = Arc<std::sync::Mutex<Box<dyn ConntrackInterface + Send>>>;
/// `(cluster IP, port)` of a UDP service port -> its endpoints.
type UdpEndpoints = BTreeMap<(IpAddr, u16), BTreeSet<(IpAddr, u16, bool)>>;

impl<S: Storage> KubeProxy<S> {
    pub fn new(storage: Arc<S>, node_name: String) -> Result<Self> {
        Self::new_with_nodeport_addresses(storage, node_name, &[], true)
    }

    /// [`Self::new`] with `--nodeport-addresses` / `--iptables-localhost-nodeports`.
    pub fn new_with_nodeport_addresses(
        storage: Arc<S>,
        node_name: String,
        nodeport_addresses: &[String],
        localhost_nodeports: bool,
    ) -> Result<Self> {
        let iptables =
            IptablesManager::new().with_nodeport_addresses(nodeport_addresses, localhost_nodeports);
        iptables.initialize();

        Ok(Self {
            storage,
            iptables,
            node_name,
            last_sync_hash: 0,
            force_sync: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            last_full_sync: None,
            large_cluster_mode: false,
            last_synced: None,
            bind_ip: None,
            service_health_server: None,
            conntrack: Some(Arc::new(std::sync::Mutex::new(Box::new(new_conntracker())))),
            last_udp_endpoints: None,
        })
    }

    /// Install the local-traffic detector for this proxier's (IPv4) family.
    pub fn with_local_detector(mut self, detector: crate::localdetector::DetectLocal) -> Self {
        self.iptables.set_local_detector(detector);
        self
    }

    /// `--iptables-masquerade-bit` for this proxier.
    pub fn with_masquerade_bit(mut self, bit: u32) -> Self {
        self.iptables.set_masquerade_bit(bit);
        self
    }

    /// `--masquerade-all` for this proxier.
    pub fn with_masquerade_all(mut self, masquerade_all: bool) -> Self {
        self.iptables.set_masquerade_all(masquerade_all);
        self
    }

    /// Replace the conntrack interface (`proxier.conntrack`), e.g. with a fake.
    pub fn set_conntrack(&mut self, ct: Box<dyn ConntrackInterface + Send>) {
        self.conntrack = Some(Arc::new(std::sync::Mutex::new(ct)));
    }

    /// The end of `syncProxyRules` (iptables/proxier.go:1536-1539): when any
    /// UDP service port changed endpoints, clear the stale conntrack entries
    /// of UDP Services.
    ///
    /// `endpointUpdateResult.ConntrackCleanupRequired`
    /// (endpointschangetracker.go:212-230) is derived from the change tracker;
    /// this proxier re-lists every sync, so it is derived by comparing the UDP
    /// service ports' endpoints with those of the previous cleanup instead
    /// (the first sync counts as a change, as every endpoint is new then).
    async fn reconcile_conntrack(&mut self, services: &[Service], slices: &[EndpointSlice]) {
        let Some(ct) = self.conntrack.clone() else {
            return;
        };
        let infos = service_conntrack_infos(services, slices, ConntrackFamily::IPv4);
        let current: UdpEndpoints = infos
            .iter()
            .filter(|i| i.protocol == "UDP")
            .map(|i| {
                (
                    (i.cluster_ip, i.port),
                    i.endpoints
                        .iter()
                        .map(|e| (e.ip, e.port, e.serving))
                        .collect(),
                )
            })
            .collect();
        if self.last_udp_endpoints.as_ref() == Some(&current) {
            return;
        }
        self.last_udp_endpoints = Some(current);
        let run = move |infos: Vec<ServiceConntrackInfo>| {
            // A poisoned lock only means an earlier cleanup panicked.
            let mut ct = ct.lock().unwrap_or_else(|e| e.into_inner());
            clean_stale_entries(ct.as_mut(), ConntrackFamily::IPv4, &infos)
        };
        // The netlink round trips block; keep them off the async workers.
        if let Err(e) = tokio::task::spawn_blocking(move || run(infos)).await {
            error!("conntrack cleanup task failed: {e}");
        }
    }

    /// `--bind-address`: a specified address is the node's primary IP
    /// (`detectNodeIPs`, cmd/kube-proxy/app/server.go). The proxier is IPv4
    /// only.
    pub fn set_bind_address(&mut self, address: &str) {
        self.bind_ip = crate::service_map::parse_ip_sloppy(address)
            .filter(|ip| ip.is_ipv4() && !ip.is_unspecified());
    }

    /// Flag the canary monitor sets to force a full rewrite on the next sync.
    /// `--iptables-sync-period`: in large clusters stale chains are looked
    /// for at most this often.
    pub fn set_sync_period(&mut self, period: std::time::Duration) {
        self.iptables.set_sync_period(period);
    }

    pub fn force_sync_handle(&self) -> Arc<std::sync::atomic::AtomicBool> {
        Arc::clone(&self.force_sync)
    }

    /// Install the healthCheckNodePort server (`NewServiceHealthServer`,
    /// iptables/proxier.go:267).
    pub fn set_service_health_server(&mut self, server: Arc<dyn ServiceHealthServer>) {
        self.service_health_server = Some(server);
    }

    /// The tail of `syncProxyRules` (iptables/proxier.go:1527-1535): update
    /// service healthchecks. The endpoints list might include services that
    /// are not "OnlyLocal", but the services list will not, and the
    /// serviceHealthServer will just drop those endpoints.
    fn sync_service_health(&self, services: &[Service], slices: &[EndpointSlice]) {
        let Some(server) = &self.service_health_server else {
            return;
        };
        let family = IpFamily::V4;
        let service_port_map = crate::service_map::service_port_map_from_services(services, family);
        let healthcheck_ports = crate::service_map::health_check_node_ports(&service_port_map)
            .into_iter()
            .map(|(nsn, port)| {
                (
                    crate::service_health::NamespacedName::new(nsn.namespace, nsn.name),
                    port,
                )
            })
            .collect();
        if let Err(err) = server.sync_services(&healthcheck_ports) {
            error!("Error syncing healthcheck services: {err}");
        }
        let endpoints_map =
            crate::endpointslice_cache::endpoints_map_from_slices(&self.node_name, "IPv4", slices);
        let local = crate::endpoints_map::local_ready_endpoints(&endpoints_map)
            .into_iter()
            .map(|(nsn, count)| {
                (
                    crate::service_health::NamespacedName::new(nsn.namespace, nsn.name),
                    count,
                )
            })
            .collect();
        if let Err(err) = server.sync_endpoints(&local) {
            error!("Error syncing healthcheck endpoints: {err}");
        }
    }

    /// Sync all services and their endpoints
    pub async fn sync(&mut self) -> Result<()> {
        info!("Starting kube-proxy sync");
        // `start := time.Now()` (iptables/proxier.go:735).
        let start = std::time::Instant::now();

        // iptables/proxier.go forceSyncProxyRules: after an iptables flush the
        // unchanged-state shortcut must not skip the rewrite.
        if self
            .force_sync
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            self.last_full_sync = None;
        }
        // proxier.go:740-742, decided before anything can fail.
        let mut latency = SyncLatency {
            start,
            full: full_sync_due(
                self.last_full_sync.map(|t| t.elapsed()),
                self.large_cluster_mode,
            ),
        };

        // Upstream syncs from the Service and EndpointSlice informers only
        // (cmd/kube-proxy/app/server.go:563-600): it reads no Endpoints.
        let mut services: Vec<Service> = self
            .storage
            .list("/registry/services/")
            .await
            .context("Failed to list services")?;
        // A failed list never empties upstream's EndpointSliceCache, so the
        // sync fails rather than render services without endpoints.
        let mut all_endpointslices: Vec<EndpointSlice> = self
            .storage
            .list("/registry/endpointslices/")
            .await
            .context("Failed to list endpointslices")?;
        // The informers' label selector (server.go:563-579): objects of another
        // service proxy, and of headless services, are not ours to program.
        // The Service informer also selects `spec.clusterIP!=None` (:590-595).
        services.retain(|s| {
            proxied(s.metadata.labels.as_ref()) && s.spec.cluster_ip.as_deref() != Some("None")
        });
        all_endpointslices.retain(|s| proxied(s.metadata.labels.as_ref()));

        debug!(
            "Kube-proxy sync: {} services, {} endpointslices",
            services.len(),
            all_endpointslices.len()
        );

        // Compute an ORDER-INDEPENDENT hash of the current state.
        // Services and slices come back from etcd in arbitrary order,
        // so we must use a commutative hash (XOR of per-item hashes) to
        // avoid false "changed" detections that cause unnecessary flush+rebuild.
        // K8s uses atomic iptables-restore; we skip no-op syncs instead.
        use std::hash::{Hash, Hasher};

        let mut current_hash: u64 = 0;
        current_hash ^= services.len() as u64;
        current_hash ^= (all_endpointslices.len() as u64).wrapping_mul(37);
        // Everything the renderer reads: the Service port map (ClusterIP,
        // ports, affinity, external IPs, LB VIPs and source ranges, traffic
        // policies, health check port) and the endpoint map (readiness,
        // locality), both deterministic BTreeMaps.
        let svc_port_map =
            crate::service_map::service_port_map_from_services(&services, IpFamily::V4);
        let ep_map = crate::endpointslice_cache::endpoints_map_from_slices(
            &self.node_name,
            "IPv4",
            &all_endpointslices,
        );
        let mut maps_hash = std::collections::hash_map::DefaultHasher::new();
        format!("{svc_port_map:?}").hash(&mut maps_hash);
        format!("{ep_map:?}").hash(&mut maps_hash);
        current_hash ^= maps_hash.finish();
        let node = self
            .storage
            .get::<kubernetes_rs_common::resources::Node>(&format!(
                "/registry/nodes/{}",
                self.node_name
            ))
            .await
            .ok();
        let topology_labels: BTreeMap<String, String> = node
            .as_ref()
            .and_then(|n| n.metadata.labels.clone())
            .map(|l| l.into_iter().collect())
            .unwrap_or_default();
        let node_ip = self.bind_ip.or_else(|| {
            node.as_ref()
                .and_then(crate::node_net::internal_ip_for)
                .and_then(crate::service_map::parse_ip_sloppy)
                .filter(|ip| ip.is_ipv4())
        });
        self.iptables.set_node_ip(node_ip);
        {
            let mut h = std::collections::hash_map::DefaultHasher::new();
            topology_labels.hash(&mut h);
            node_ip.hash(&mut h);
            // proxier.go:1389-1427 reads the interface addresses on every
            // sync, so a change to them alone must not be skipped.
            self.iptables.nodeport_jump_destinations().hash(&mut h);
            current_hash ^= h.finish();
        }

        // OnTopologyChange (proxier.go:626-634) asks for a full sync. So does
        // a new node IP, which firewall chains of any service may use.
        let zone = topology_labels.get(LABEL_TOPOLOGY_ZONE).cloned();
        if self
            .last_synced
            .as_ref()
            .is_none_or(|s| s.zone != zone || s.node_ip != node_ip)
        {
            latency.full = true;
        }
        let do_full_sync = latency.full;
        if !do_full_sync && current_hash == self.last_sync_hash {
            debug!("Kube-proxy: state unchanged, skipping sync");
            // The previous sync succeeded; upstream re-reports health state
            // on every sync (iptables/proxier.go:1527-1535).
            self.sync_service_health(&services, &all_endpointslices);
            return Ok(());
        }

        // proxier.go:785-810: the jumps are ensured on a full sync only, and a
        // failure leaves a full sync pending (:769-779).
        if do_full_sync {
            if let Err(e) = self.iptables.ensure_top_level_rules() {
                error!("Failed to ensure iptables chains and jump rules: {}", e);
                self.last_full_sync = None;
                return Err(e);
            }
        }

        if let Err(e) = self.iptables.sync_nodeport_jumps() {
            error!("Failed to sync node port jump rules: {}", e);
            self.last_full_sync = None;
            if !do_full_sync {
                record_partial_restore_failure();
            }
            return Err(e);
        }

        // proxier.go:912-918.
        let total_endpoints: usize = svc_port_map
            .keys()
            .map(|name| ep_map.get(name).map_or(0, |eps| eps.len()))
            .sum();
        self.large_cluster_mode = total_endpoints > LARGE_CLUSTER_ENDPOINTS_THRESHOLD;
        self.iptables
            .set_large_cluster_mode(self.large_cluster_mode);

        // K8s uses iptables-restore to atomically replace all NAT rules.
        // Individual iptables -F + -A creates a gap where no rules exist,
        // causing "connection refused" for any ClusterIP traffic during rebuild.
        // See: pkg/proxy/iptables/proxier.go:1495 — RestoreAll with NoFlushTables
        //
        // Build all rules in memory, then apply atomically.
        info!(
            "Kube-proxy sync: {} services, {} endpoint entries",
            services.len(),
            total_endpoints
        );
        let updated = self
            .last_synced
            .as_ref()
            .filter(|_| !do_full_sync)
            .map(|previous| updated_services(previous, &svc_port_map, &ep_map));
        let input = self.iptables.build_restore_input(
            &svc_port_map,
            &ep_map,
            &topology_labels,
            &self.node_name,
            updated.as_ref(),
        );
        info!("Kube-proxy built {} bytes of NAT rules", input.nat.len());
        record_rule_counts(&input.nat, &input.filter, input.skipped_nat_rules);

        // Apply both tables in ONE iptables-restore --noflush, filter first
        // (RestoreAll, proxier.go:1478-1505), so a failure cannot leave the nat
        // `KUBE-FW-*` chains applied without their filter DROP rules.
        if let Err(e) =
            self.iptables
                .apply_restore_input(&input.nat, &input.filter, &input.skipped_nat_chains)
        {
            // No flush+rebuild fallback: upstream just logs and retries on the
            // next sync (proxier.go:1495-1506). The legacy per-service rebuild
            // flushes every chain and does not render the KUBE-FW-* /
            // KUBE-PROXY-FIREWALL policy, so falling back would drop
            // loadBalancerSourceRanges enforcement for the whole gap.
            error!(
                "Failed iptables-restore of the filter and nat tables: {}",
                e
            );
            // Upstream returns on RestoreAll failure before Healthz.Updated
            // (iptables/proxier.go:1497-1506,1521-1522).
            record_restore_failure();
            // The next sync is a full one (proxier.go:769-779).
            if !do_full_sync {
                record_partial_restore_failure();
            }
            self.last_full_sync = None;
            return Err(e);
        }

        // Upstream returns before Healthz.Updated on restore failure
        // (iptables/proxier.go:1497-1506,1521-1522). Cache only successful
        // state, so a failed retry cannot masquerade as a successful no-op.
        self.last_sync_hash = current_hash;
        if do_full_sync {
            self.last_full_sync = Some(std::time::Instant::now());
        }

        self.last_synced = Some(SyncedState {
            services: svc_port_map,
            endpoints: ep_map,
            zone,
            node_ip,
        });

        // iptables/proxier.go:1519-1524: the no-local-endpoints gauges and the
        // last-sync timestamp are only updated after a successful restore.
        record_sync_success(input.no_local);

        // iptables/proxier.go:1527-1535, after Healthz.Updated.
        self.sync_service_health(&services, &all_endpointslices);

        // iptables/proxier.go:1536-1539.
        self.reconcile_conntrack(&services, &all_endpointslices)
            .await;

        debug!("Kube-proxy sync completed");
        Ok(())
    }
}

impl<S: Storage> Drop for KubeProxy<S> {
    fn drop(&mut self) {
        info!("Shutting down kube-proxy");
    }
}

#[cfg(test)]
mod tests {
    /// The observation is deferred upstream (iptables/proxier.go:752-758), so
    /// a sync that fails on a storage read is observed too.
    #[tokio::test]
    async fn a_sync_failing_on_a_storage_read_is_observed() {
        use kubernetes_rs_storage::Storage;
        let storage = std::sync::Arc::new(kubernetes_rs_storage::memory::MemoryStorage::new());
        storage
            .create(
                "/registry/services/default/bad",
                &serde_json::json!({"spec": 5}),
            )
            .await
            .unwrap();
        let mut proxy = super::KubeProxy {
            storage,
            iptables: crate::iptables::IptablesManager::for_testing(false),
            node_name: "n".into(),
            last_sync_hash: 0,
            force_sync: Default::default(),
            last_full_sync: None,
            large_cluster_mode: false,
            last_synced: None,
            bind_ip: None,
            service_health_server: None,
            conntrack: None,
            last_udp_endpoints: None,
        };
        let latency = crate::serve_metrics::kube_proxy_metrics()
            .sync_proxy_rules_latency
            .with_label_values(&[IP_FAMILY_LABEL]);
        let before = latency.get_sample_count();
        assert!(proxy.sync().await.is_err());
        assert!(latency.get_sample_count() > before);
    }

    /// Upstream kube-proxy has no Endpoints informer (cmd/kube-proxy/app/
    /// server.go, `Run`), and syncs from the EndpointSliceCache, which a
    /// failed list never empties. So a sync reads no Endpoints, and one that
    /// cannot read the slices fails rather than render services without any.
    #[tokio::test]
    async fn a_sync_reads_endpointslices_only_and_fails_without_them() {
        use kubernetes_rs_storage::Storage;
        let storage = std::sync::Arc::new(kubernetes_rs_storage::memory::MemoryStorage::new());
        for key in [
            "/registry/endpoints/default/bad",
            "/registry/endpointslices/default/bad",
        ] {
            storage
                .create(key, &serde_json::json!({"endpoints": 5, "subsets": 5}))
                .await
                .unwrap();
        }
        let mut proxy = super::KubeProxy {
            storage,
            iptables: crate::iptables::IptablesManager::for_testing(false),
            node_name: "n".into(),
            last_sync_hash: 0,
            force_sync: Default::default(),
            last_full_sync: None,
            large_cluster_mode: false,
            last_synced: None,
            bind_ip: None,
            service_health_server: None,
            conntrack: None,
            last_udp_endpoints: None,
        };
        let err = proxy.sync().await.expect_err("unreadable slices");
        assert_eq!(err.to_string(), "Failed to list endpointslices");
    }

    /// proxier.go:740-742: the periodic full sync is skipped in large cluster
    /// mode, a pending one (`needFullSync`) is not.
    #[test]
    fn periodic_full_sync_is_skipped_in_large_cluster_mode() {
        let hour = super::FULL_SYNC_PERIOD;
        let after = hour + std::time::Duration::from_secs(1);
        assert!(super::full_sync_due(None, false));
        assert!(super::full_sync_due(None, true));
        assert!(!super::full_sync_due(Some(hour), false));
        assert!(super::full_sync_due(Some(after), false));
        assert!(!super::full_sync_due(Some(after), true));
    }

    /// `detectNodeIPs`: a specified IPv4 `--bind-address` is the node IP.
    #[test]
    fn a_specified_bind_address_overrides_the_node_ip() {
        let mut proxy = super::KubeProxy {
            storage: std::sync::Arc::new(kubernetes_rs_storage::memory::MemoryStorage::new()),
            iptables: crate::iptables::IptablesManager::for_testing(false),
            node_name: "n".into(),
            last_sync_hash: 0,
            force_sync: Default::default(),
            last_full_sync: None,
            large_cluster_mode: false,
            last_synced: None,
            bind_ip: None,
            service_health_server: None,
            conntrack: None,
            last_udp_endpoints: None,
        };
        for unset in ["", "0.0.0.0", "::", "2001:db8::1"] {
            proxy.set_bind_address(unset);
            assert_eq!(proxy.bind_ip, None, "{unset}");
        }
        proxy.set_bind_address("192.0.2.7");
        assert_eq!(proxy.bind_ip, Some("192.0.2.7".parse().unwrap()));
    }

    use super::{record_restore_failure, record_rule_counts, record_sync_success, IP_FAMILY_LABEL};

    /// The recording hooks of `syncProxyRules` land in the kube-proxy
    /// collectors (pkg/proxy/metrics/metrics.go).
    #[test]
    fn sync_metrics_are_recorded() {
        let m = crate::serve_metrics::kube_proxy_metrics();
        record_rule_counts(
            "*nat\n:A - [0:0]\n-A A -j B\n-A A -j C\nCOMMIT\n",
            "*filter\n-A X -j DROP\nCOMMIT\n",
            3,
        );
        assert_eq!(
            m.iptables_rules_total
                .with_label_values(&["nat", IP_FAMILY_LABEL])
                .get(),
            5.0
        );
        assert_eq!(
            m.iptables_rules_last_sync
                .with_label_values(&["filter", IP_FAMILY_LABEL])
                .get(),
            1.0
        );
        record_sync_success(crate::proxier_rules::NoLocalEndpoints {
            internal: 3,
            external: 4,
        });
        assert_eq!(
            m.sync_proxy_rules_no_local_endpoints_total
                .with_label_values(&["external", IP_FAMILY_LABEL])
                .get(),
            4.0
        );
        assert!(
            m.sync_proxy_rules_last_timestamp
                .with_label_values(&[IP_FAMILY_LABEL])
                .get()
                > 1.0e9
        );
        let before = m
            .iptables_restore_failures_total
            .with_label_values(&[IP_FAMILY_LABEL])
            .get();
        record_restore_failure();
        assert_eq!(
            m.iptables_restore_failures_total
                .with_label_values(&[IP_FAMILY_LABEL])
                .get(),
            before + 1
        );
    }
}

#[cfg(test)]
#[path = "proxy_failure_tests.rs"]
mod failure_tests;

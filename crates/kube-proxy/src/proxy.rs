use anyhow::{Context, Result};
use kubernetes_rs_common::resources::{EndpointSlice, Endpoints, Service};
use kubernetes_rs_storage::Storage;
use std::collections::{BTreeMap, BTreeSet, HashMap};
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
/// reading Services/Endpoints/EndpointSlices from the api-server).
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
    pub fn new(
        storage: Arc<S>,
        cluster_cidr: String,
        nodeport_range: String,
        node_name: String,
    ) -> Result<Self> {
        Self::new_with_nodeport_addresses(
            storage,
            cluster_cidr,
            nodeport_range,
            node_name,
            &[],
            true,
        )
    }

    /// [`Self::new`] with `--nodeport-addresses` / `--iptables-localhost-nodeports`.
    pub fn new_with_nodeport_addresses(
        storage: Arc<S>,
        cluster_cidr: String,
        nodeport_range: String,
        node_name: String,
        nodeport_addresses: &[String],
        localhost_nodeports: bool,
    ) -> Result<Self> {
        let iptables = IptablesManager::new(cluster_cidr, nodeport_range)
            .with_nodeport_addresses(nodeport_addresses, localhost_nodeports);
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

        // Get all services
        let services: Vec<Service> = self
            .storage
            .list("/registry/services/")
            .await
            .context("Failed to list services")?;

        // Get all endpoints (old-style)
        let all_endpoints: Vec<Endpoints> = self
            .storage
            .list("/registry/endpoints/")
            .await
            .context("Failed to list endpoints")?;

        // Build endpoints map for quick lookup
        let endpoints_map: HashMap<String, Endpoints> = all_endpoints
            .into_iter()
            .filter_map(|ep| {
                let namespace = ep.metadata.namespace.as_ref()?;
                let key = format!("{}/{}", namespace, ep.metadata.name);
                Some((key, ep))
            })
            .collect();

        // Get all EndpointSlices (new API) as fallback
        let all_endpointslices: Vec<EndpointSlice> = self
            .storage
            .list("/registry/endpointslices/")
            .await
            .unwrap_or_default();

        // Build EndpointSlice map: key = "namespace/service-name" -> list of (ip, port_name, port_number)
        // This preserves port information from EndpointSlices so kube-proxy can route multi-port services
        let mut endpointslice_map: HashMap<String, Vec<(String, Option<String>, u16)>> =
            HashMap::new();
        for es in &all_endpointslices {
            let namespace = es.metadata.namespace.as_deref().unwrap_or("default");
            // EndpointSlice's label kubernetes.io/service-name tells us which service it belongs to
            let service_name = es
                .metadata
                .labels
                .as_ref()
                .and_then(|l| l.get("kubernetes.io/service-name"))
                .cloned()
                .unwrap_or_else(|| {
                    // Fall back: strip the random suffix from the EndpointSlice name
                    es.metadata
                        .name
                        .rsplit_once('-')
                        .map(|(prefix, _)| prefix.to_string())
                        .unwrap_or_else(|| es.metadata.name.clone())
                });
            let key = format!("{}/{}", namespace, service_name);

            // Collect ready endpoint addresses
            let mut ready_addrs: Vec<String> = Vec::new();
            for endpoint in &es.endpoints {
                if let Some(conditions) = &endpoint.conditions {
                    if conditions.ready == Some(false) {
                        continue; // Skip not-ready endpoints
                    }
                }
                for addr in &endpoint.addresses {
                    ready_addrs.push(addr.clone());
                }
            }

            // For each port in the EndpointSlice, record (ip, port_name, port_number) tuples
            if es.ports.is_empty() {
                // No ports defined - just record IPs with port 0 (will use service target_port)
                for addr in &ready_addrs {
                    endpointslice_map
                        .entry(key.clone())
                        .or_default()
                        .push((addr.clone(), None, 0));
                }
            } else {
                for es_port in &es.ports {
                    let port_num = es_port.port.unwrap_or(0) as u16;
                    let port_name = es_port.name.clone();
                    for addr in &ready_addrs {
                        endpointslice_map.entry(key.clone()).or_default().push((
                            addr.clone(),
                            port_name.clone(),
                            port_num,
                        ));
                    }
                }
            }
        }

        debug!(
            "Kube-proxy sync: {} services, {} endpoints, {} endpointslices",
            services.len(),
            endpoints_map.len(),
            all_endpointslices.len()
        );

        // Compute an ORDER-INDEPENDENT hash of the current state.
        // Services and endpoints come back from etcd in arbitrary order,
        // so we must use a commutative hash (XOR of per-item hashes) to
        // avoid false "changed" detections that cause unnecessary flush+rebuild.
        // K8s uses atomic iptables-restore; we skip no-op syncs instead.
        use std::hash::{Hash, Hasher};

        let mut current_hash: u64 = 0;
        current_hash ^= services.len() as u64;
        current_hash ^= (endpoints_map.len() as u64).wrapping_mul(31);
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
            endpointslice_map.len()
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
    use kubernetes_rs_common::resources::endpointslice::EndpointPort as ESEndpointPort;
    use kubernetes_rs_common::resources::{Endpoint, EndpointConditions, EndpointSlice};
    use kubernetes_rs_common::types::ObjectMeta;
    use std::collections::HashMap;

    #[test]
    fn test_endpointslice_port_aware_map_building() {
        // Build an EndpointSlice with two ports and two ready endpoints.
        // Verify the map correctly produces (IP, port_name, port_number) tuples.
        let mut labels = HashMap::new();
        labels.insert(
            "kubernetes.io/service-name".to_string(),
            "my-svc".to_string(),
        );
        let es = EndpointSlice {
            metadata: ObjectMeta {
                name: "my-svc-abc12".to_string(),
                namespace: Some("default".to_string()),
                labels: Some(labels),
                ..ObjectMeta::default()
            },
            address_type: "IPv4".to_string(),
            endpoints: vec![
                Endpoint {
                    addresses: vec!["10.0.0.1".to_string()],
                    conditions: Some(EndpointConditions {
                        ready: Some(true),
                        serving: None,
                        terminating: None,
                    }),
                    hostname: None,
                    target_ref: None,
                    node_name: None,
                    zone: None,
                    hints: None,
                    deprecated_topology: None,
                },
                Endpoint {
                    addresses: vec!["10.0.0.2".to_string()],
                    conditions: None, // no conditions = assumed ready
                    hostname: None,
                    target_ref: None,
                    node_name: None,
                    zone: None,
                    hints: None,
                    deprecated_topology: None,
                },
            ],
            ports: vec![
                ESEndpointPort {
                    name: Some("http".to_string()),
                    port: Some(8080),
                    protocol: "TCP".to_string(),
                    app_protocol: None,
                },
                ESEndpointPort {
                    name: Some("https".to_string()),
                    port: Some(8443),
                    protocol: "TCP".to_string(),
                    app_protocol: None,
                },
            ],
            ..EndpointSlice::new("my-svc-abc12", "IPv4")
        };

        // Replicate the map-building logic from sync()
        let all_endpointslices = vec![es];
        let mut endpointslice_map: HashMap<String, Vec<(String, Option<String>, u16)>> =
            HashMap::new();
        for es in &all_endpointslices {
            let namespace = es.metadata.namespace.as_deref().unwrap_or("default");
            let service_name = es
                .metadata
                .labels
                .as_ref()
                .and_then(|l| l.get("kubernetes.io/service-name"))
                .cloned()
                .unwrap_or_else(|| es.metadata.name.clone());
            let key = format!("{}/{}", namespace, service_name);

            let mut ready_addrs: Vec<String> = Vec::new();
            for endpoint in &es.endpoints {
                if let Some(conditions) = &endpoint.conditions {
                    if conditions.ready == Some(false) {
                        continue;
                    }
                }
                for addr in &endpoint.addresses {
                    ready_addrs.push(addr.clone());
                }
            }

            if es.ports.is_empty() {
                for addr in &ready_addrs {
                    endpointslice_map
                        .entry(key.clone())
                        .or_default()
                        .push((addr.clone(), None, 0));
                }
            } else {
                for es_port in &es.ports {
                    let port_num = es_port.port.unwrap_or(0) as u16;
                    let port_name = es_port.name.clone();
                    for addr in &ready_addrs {
                        endpointslice_map.entry(key.clone()).or_default().push((
                            addr.clone(),
                            port_name.clone(),
                            port_num,
                        ));
                    }
                }
            }
        }

        let entries = endpointslice_map.get("default/my-svc").unwrap();
        // 2 ports * 2 endpoints = 4 tuples
        assert_eq!(entries.len(), 4, "expected 4 (ip, port_name, port) tuples");

        // Verify http port entries
        let http_entries: Vec<_> = entries
            .iter()
            .filter(|(_, name, _)| name.as_deref() == Some("http"))
            .collect();
        assert_eq!(http_entries.len(), 2);
        assert!(http_entries.iter().all(|(_, _, port)| *port == 8080));

        // Verify https port entries
        let https_entries: Vec<_> = entries
            .iter()
            .filter(|(_, name, _)| name.as_deref() == Some("https"))
            .collect();
        assert_eq!(https_entries.len(), 2);
        assert!(https_entries.iter().all(|(_, _, port)| *port == 8443));

        // Verify both IPs are present
        let ips: Vec<&str> = entries.iter().map(|(ip, _, _)| ip.as_str()).collect();
        assert!(ips.contains(&"10.0.0.1"));
        assert!(ips.contains(&"10.0.0.2"));
    }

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

use anyhow::Result;
use kubernetes_rs_common::resources::{EndpointSlice, Service};
use kubernetes_rs_storage::Storage;
use std::collections::{BTreeMap, BTreeSet};
use std::net::IpAddr;
use std::sync::Arc;
use tracing::{debug, error, info};

use crate::changes::ProxyChanges;
use crate::conntrack::{
    clean_stale_entries, new_conntracker, service_conntrack_infos, ConntrackInterface,
    IpFamily as ConntrackFamily, ServiceConntrackInfo,
};
use crate::endpoints_map::UpdateEndpointsMapResult;
use crate::endpointslice_cache::NamespacedName;
use crate::iptables::{IpFamily, IptablesManager};
use crate::service_health::ServiceHealthServer;

/// The deferred latency observations of `syncProxyRules`
/// (iptables/proxier.go:752-758): made on drop, so every exit of a sync is
/// covered.
struct SyncLatency {
    start: std::time::Instant,
    full: bool,
    family: IpFamily,
}

impl Drop for SyncLatency {
    fn drop(&mut self) {
        let m = crate::serve_metrics::kube_proxy_metrics();
        let secs = self.start.elapsed().as_secs_f64();
        let family = self.family.name();
        m.sync_proxy_rules_latency
            .with_label_values(&[family])
            .observe(secs);
        let kind = if self.full {
            &m.sync_full_proxy_rules_latency
        } else {
            &m.sync_partial_proxy_rules_latency
        };
        kind.with_label_values(&[family]).observe(secs);
    }
}

/// `IPTablesRestoreFailuresTotal` (proxier.go:1505).
fn record_restore_failure(family: IpFamily) {
    crate::serve_metrics::kube_proxy_metrics()
        .iptables_restore_failures_total
        .with_label_values(&[family.name()])
        .inc();
}

/// `IPTablesPartialRestoreFailuresTotal` (proxier.go:771-773).
fn record_partial_restore_failure(family: IpFamily) {
    crate::serve_metrics::kube_proxy_metrics()
        .iptables_partial_restore_failures_total
        .with_label_values(&[family.name()])
        .inc();
}

/// `IPTablesRulesTotal` / `IPTablesRulesLastSync` (proxier.go:1470-1473):
/// the total includes the nat rules a partial sync skipped, the last-sync
/// count only those written.
fn record_rule_counts(family: IpFamily, nat: &str, filter: &str, skipped_nat_rules: usize) {
    let family = family.name();
    let m = crate::serve_metrics::kube_proxy_metrics();
    for (table, text, skipped) in [("filter", filter, 0), ("nat", nat, skipped_nat_rules)] {
        let rules = text.lines().filter(|l| l.starts_with("-A ")).count() as f64;
        m.iptables_rules_total
            .with_label_values(&[table, family])
            .set(rules + skipped as f64);
        m.iptables_rules_last_sync
            .with_label_values(&[table, family])
            .set(rules);
    }
}

/// proxier.go:1519-1524.
fn record_sync_success(family: IpFamily, no_local: crate::proxier_rules::NoLocalEndpoints) {
    let family = family.name();
    let m = crate::serve_metrics::kube_proxy_metrics();
    m.sync_proxy_rules_no_local_endpoints_total
        .with_label_values(&["internal", family])
        .set(no_local.internal as f64);
    m.sync_proxy_rules_no_local_endpoints_total
        .with_label_values(&["external", family])
        .set(no_local.external as f64);
    crate::serve_metrics::set_to_current_time(
        &m.sync_proxy_rules_last_timestamp
            .with_label_values(&[family]),
    );
}

/// `NetworkProgrammingLatency` for every trigger time of the applied changes
/// (iptables/proxier.go:1509-1516).
fn observe_network_programming(family: IpFamily, result: &UpdateEndpointsMapResult) {
    let latency = crate::serve_metrics::kube_proxy_metrics()
        .network_programming_latency
        .with_label_values(&[family.name()]);
    let now = chrono::Utc::now();
    for time in result.last_change_trigger_times.values().flatten() {
        latency.observe((now - *time).num_microseconds().unwrap_or(i64::MAX) as f64 / 1e6);
    }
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

fn is_family(ip: IpAddr, family: IpFamily) -> bool {
    ip.is_ipv4() == (family == IpFamily::V4)
}

/// `proxier.nodeIP` (`s.NodeIPs[family]`, iptables/proxier.go:114).
fn internal_ip_of(
    node: &kubernetes_rs_common::resources::Node,
    family: IpFamily,
) -> Option<IpAddr> {
    node.status
        .as_ref()?
        .addresses
        .iter()
        .flatten()
        .filter(|a| a.address_type == "InternalIP")
        .filter_map(|a| crate::service_map::parse_ip_sloppy(&a.address))
        .find(|ip| is_family(*ip, family))
}

/// `topologyLabels`: the only Node label kube-proxy reads
/// (pkg/proxy/config/config.go:513-516).
const LABEL_TOPOLOGY_ZONE: &str = "topology.kubernetes.io/zone";

/// The Node facts the rules were last restored with: a change to them is a
/// full sync.
struct SyncedState {
    zone: Option<String>,
    node_ip: Option<IpAddr>,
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
    /// What the informers reported (`serviceChanges`, `endpointsChanges`,
    /// `svcPortMap`, `endpointsMap`).
    changes: ProxyChanges,
}

/// A conntrack interface shared with the blocking task that runs the netlink
/// round trips.
type SharedConntrack = Arc<std::sync::Mutex<Box<dyn ConntrackInterface + Send>>>;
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
        Self::new_for_family(
            storage,
            node_name,
            IpFamily::V4,
            nodeport_addresses,
            localhost_nodeports,
        )
    }

    /// `NewProxier` (iptables/proxier.go:217): the proxier of one IP family.
    pub fn new_for_family(
        storage: Arc<S>,
        node_name: String,
        family: IpFamily,
        nodeport_addresses: &[String],
        localhost_nodeports: bool,
    ) -> Result<Self> {
        let iptables = IptablesManager::new_for_family(family)
            .with_nodeport_addresses(nodeport_addresses, localhost_nodeports);
        iptables.initialize();

        Ok(Self {
            storage,
            iptables,
            changes: ProxyChanges::new_for_family(&node_name, family),
            node_name,
            last_sync_hash: 0,
            force_sync: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            last_full_sync: None,
            large_cluster_mode: false,
            last_synced: None,
            bind_ip: None,
            service_health_server: None,
            conntrack: Some(Arc::new(std::sync::Mutex::new(Box::new(new_conntracker())))),
        })
    }

    pub fn family(&self) -> IpFamily {
        self.iptables.family()
    }

    /// Install the local-traffic detector for this proxier's family.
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

    /// The end of `syncProxyRules` (iptables/proxier.go:1536-1539): clear the
    /// stale conntrack entries of UDP Services. Called when a UDP service
    /// port changed endpoints (`ConntrackCleanupRequired`).
    async fn reconcile_conntrack(&mut self) {
        let Some(ct) = self.conntrack.clone() else {
            return;
        };
        let family = match self.family() {
            IpFamily::V4 => ConntrackFamily::IPv4,
            IpFamily::V6 => ConntrackFamily::IPv6,
        };
        let infos = service_conntrack_infos(
            &self.changes.service_map,
            &self.changes.endpoints_map,
            family,
        );
        let run = move |infos: Vec<ServiceConntrackInfo>| {
            // A poisoned lock only means an earlier cleanup panicked.
            let mut ct = ct.lock().unwrap_or_else(|e| e.into_inner());
            clean_stale_entries(ct.as_mut(), family, &infos)
        };
        // The netlink round trips block; keep them off the async workers.
        if let Err(e) = tokio::task::spawn_blocking(move || run(infos)).await {
            error!("conntrack cleanup task failed: {e}");
        }
    }

    /// `--bind-address`: a specified address is the node's primary IP
    /// (`detectNodeIPs`, cmd/kube-proxy/app/server.go) of its own family.
    pub fn set_bind_address(&mut self, address: &str) {
        let family = self.family();
        self.bind_ip = crate::service_map::parse_ip_sloppy(address)
            .filter(|ip| is_family(*ip, family) && !ip.is_unspecified());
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
    fn sync_service_health(&self) {
        let Some(server) = &self.service_health_server else {
            return;
        };
        let healthcheck_ports =
            crate::service_map::health_check_node_ports(&self.changes.service_map)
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
        let local = crate::endpoints_map::local_ready_endpoints(&self.changes.endpoints_map)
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

    /// `OnServiceUpdate`; true when a sync is due.
    pub(crate) fn on_service(&mut self, old: Option<&Service>, new: Option<&Service>) -> bool {
        self.changes.on_service(old, new)
    }

    /// `OnEndpointSliceUpdate`; true when a sync is due.
    pub(crate) fn on_endpoint_slice(
        &mut self,
        old: Option<&EndpointSlice>,
        new: Option<&EndpointSlice>,
    ) -> bool {
        self.changes.on_endpoint_slice(old, new)
    }

    pub(crate) fn on_services_synced(&mut self) {
        self.changes.on_services_synced();
    }

    pub(crate) fn on_endpoint_slices_synced(&mut self) {
        self.changes.on_endpoint_slices_synced();
    }

    pub(crate) fn is_initialized(&self) -> bool {
        self.changes.is_initialized()
    }

    /// `syncProxyRules`: apply the changes the informers reported and program
    /// the rules.
    pub async fn sync_proxy_rules(&mut self) -> Result<()> {
        // proxier.go:752-756: nothing is programmed from a partial view.
        if !self.is_initialized() {
            debug!("Not syncing iptables until Services and EndpointSlices have been received");
            return Ok(());
        }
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
        let family = self.family();
        let mut latency = SyncLatency {
            start,
            family,
            full: full_sync_due(
                self.last_full_sync.map(|t| t.elapsed()),
                self.large_cluster_mode,
            ),
        };

        let (service_update, endpoint_update) = self.changes.apply();

        // Everything the renderer reads from the two maps (both deterministic
        // BTreeMaps); the Node facts are added below.
        use std::hash::{Hash, Hasher};

        let mut current_hash: u64 = {
            let mut h = std::collections::hash_map::DefaultHasher::new();
            format!("{:?}", self.changes.service_map).hash(&mut h);
            format!("{:?}", self.changes.endpoints_map).hash(&mut h);
            h.finish()
        };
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
        let node_ip = self
            .bind_ip
            .or_else(|| node.as_ref().and_then(|n| internal_ip_of(n, family)));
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
            // The previous sync succeeded; upstream still observes the
            // changes and reports health state (iptables/proxier.go:1509-1539).
            observe_network_programming(family, &endpoint_update);
            self.sync_service_health();
            if endpoint_update.conntrack_cleanup_required {
                self.reconcile_conntrack().await;
            }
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
                record_partial_restore_failure(family);
            }
            return Err(e);
        }

        // proxier.go:912-918.
        let total_endpoints: usize = self
            .changes
            .service_map
            .keys()
            .map(|name| {
                self.changes
                    .endpoints_map
                    .get(name)
                    .map_or(0, |eps| eps.len())
            })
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
            "Kube-proxy sync: {} service ports, {} endpoint entries",
            self.changes.service_map.len(),
            total_endpoints
        );
        // `serviceUpdateResult.UpdatedServices` and
        // `endpointUpdateResult.UpdatedServices`, for a partial sync.
        let updated = (!do_full_sync).then(|| {
            service_update
                .updated_services
                .iter()
                .chain(&endpoint_update.updated_services)
                .cloned()
                .collect::<BTreeSet<NamespacedName>>()
        });
        let input = self.iptables.build_restore_input(
            &self.changes.service_map,
            &self.changes.endpoints_map,
            &topology_labels,
            &self.node_name,
            updated.as_ref(),
        );
        info!("Kube-proxy built {} bytes of NAT rules", input.nat.len());
        record_rule_counts(family, &input.nat, &input.filter, input.skipped_nat_rules);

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
            record_restore_failure(family);
            // The next sync is a full one (proxier.go:769-779).
            if !do_full_sync {
                record_partial_restore_failure(family);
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

        self.last_synced = Some(SyncedState { zone, node_ip });

        // iptables/proxier.go:1519-1524: the no-local-endpoints gauges and the
        // last-sync timestamp are only updated after a successful restore.
        observe_network_programming(family, &endpoint_update);
        record_sync_success(family, input.no_local);

        // iptables/proxier.go:1527-1535, after Healthz.Updated.
        self.sync_service_health();

        // iptables/proxier.go:1536-1539.
        if endpoint_update.conntrack_cleanup_required {
            self.reconcile_conntrack().await;
        }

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
    /// `isInitialized` (iptables/proxier.go:752-756): nothing is programmed
    /// until both informers have synced.
    #[tokio::test]
    async fn nothing_is_synced_before_both_informers_have_synced() {
        let storage = std::sync::Arc::new(kubernetes_rs_storage::memory::MemoryStorage::new());
        let mut proxy = super::KubeProxy {
            storage,
            // A sync would fail: there is no such command.
            iptables: crate::iptables::IptablesManager::for_testing(false)
                .with_iptables_command("/nonexistent")
                .with_restore_command("/nonexistent"),
            node_name: "n".into(),
            last_sync_hash: 0,
            force_sync: Default::default(),
            last_full_sync: None,
            large_cluster_mode: false,
            last_synced: None,
            bind_ip: None,
            service_health_server: None,
            conntrack: None,
            changes: crate::changes::ProxyChanges::new("n"),
        };
        proxy.sync_proxy_rules().await.expect("nothing to do");
        proxy.on_services_synced();
        proxy.sync_proxy_rules().await.expect("still waiting");
        proxy.on_endpoint_slices_synced();
        assert!(proxy.sync_proxy_rules().await.is_err());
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

    /// The IPv6 proxier (`NewDualStackProxier`, iptables/proxier.go:94-131)
    /// programs its family's addresses only.
    #[tokio::test]
    async fn the_ipv6_proxier_programs_ipv6_rules_only() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("restore.log");
        let restore = dir.path().join("restore");
        std::fs::write(&restore, format!("#!/bin/sh\ncat >> {}\n", log.display())).unwrap();
        std::fs::set_permissions(
            &restore,
            std::os::unix::fs::PermissionsExt::from_mode(0o755),
        )
        .unwrap();
        let mut proxy = super::KubeProxy::for_testing(
            std::sync::Arc::new(kubernetes_rs_storage::memory::MemoryStorage::new()),
            "n",
            IpFamily::V6,
        );
        proxy.iptables = crate::iptables::IptablesManager::for_testing(false)
            .with_family(IpFamily::V6)
            .with_iptables_command("/bin/true")
            .with_restore_command(restore.to_str().unwrap());
        let service = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Service", "metadata": {"name": "s", "namespace": "d"},
            "spec": {"clusterIP": "10.96.0.1", "clusterIPs": ["10.96.0.1", "fd00:96::1"],
                "ipFamilies": ["IPv4", "IPv6"], "ports": [{"port": 80}]}
        }))
        .unwrap();
        proxy.on_service(None, Some(&service));
        for (name, address_type, address) in [("v4", "IPv4", "10.0.0.5"), ("v6", "IPv6", "fd00::5")]
        {
            let slice = serde_json::from_value(serde_json::json!({
                "apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice",
                "addressType": address_type,
                "metadata": {"name": name, "namespace": "d",
                    "labels": {"kubernetes.io/service-name": "s"}},
                "ports": [{"name": "", "port": 8080, "protocol": "TCP"}],
                "endpoints": [{"addresses": [address]}]
            }))
            .unwrap();
            proxy.on_endpoint_slice(None, Some(&slice));
        }
        proxy.on_services_synced();
        proxy.on_endpoint_slices_synced();
        proxy.sync_proxy_rules().await.unwrap();

        let rules = std::fs::read_to_string(&log).unwrap();
        assert!(rules.contains("-d fd00:96::1"), "{rules}");
        assert!(rules.contains("--to-destination [fd00::5]:8080"), "{rules}");
        assert!(!rules.contains("10.96.0.1"), "{rules}");
        assert!(!rules.contains("10.0.0.5"), "{rules}");
    }

    /// `s.NodeIPs[family]`: each proxier's node IP is of its own family.
    #[test]
    fn the_node_ip_is_of_the_proxiers_family() {
        let node = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Node", "metadata": {"name": "n"},
            "status": {"addresses": [
                {"type": "InternalIP", "address": "192.0.2.1"},
                {"type": "InternalIP", "address": "2001:db8::1"}
            ]}
        }))
        .unwrap();
        assert_eq!(
            super::internal_ip_of(&node, IpFamily::V4),
            Some("192.0.2.1".parse().unwrap())
        );
        assert_eq!(
            super::internal_ip_of(&node, IpFamily::V6),
            Some("2001:db8::1".parse().unwrap())
        );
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
            changes: crate::changes::ProxyChanges::new("n"),
        };
        for unset in ["", "0.0.0.0", "::", "2001:db8::1"] {
            proxy.set_bind_address(unset);
            assert_eq!(proxy.bind_ip, None, "{unset}");
        }
        proxy.set_bind_address("192.0.2.7");
        assert_eq!(proxy.bind_ip, Some("192.0.2.7".parse().unwrap()));
    }

    use super::{record_restore_failure, record_rule_counts, record_sync_success, IpFamily};
    const IP_FAMILY_LABEL: &str = "IPv4";

    /// The recording hooks of `syncProxyRules` land in the kube-proxy
    /// collectors (pkg/proxy/metrics/metrics.go).
    #[test]
    fn sync_metrics_are_recorded() {
        let m = crate::serve_metrics::kube_proxy_metrics();
        record_rule_counts(
            IpFamily::V4,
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
        record_sync_success(
            IpFamily::V4,
            crate::proxier_rules::NoLocalEndpoints {
                internal: 3,
                external: 4,
            },
        );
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
        record_restore_failure(IpFamily::V4);
        assert_eq!(
            m.iptables_restore_failures_total
                .with_label_values(&[IP_FAMILY_LABEL])
                .get(),
            before + 1
        );
    }
}

#[cfg(test)]
impl<S: Storage> KubeProxy<S> {
    /// A proxier of one family that runs no command.
    pub(crate) fn for_testing(storage: Arc<S>, node_name: &str, family: IpFamily) -> Self {
        Self {
            storage,
            iptables: IptablesManager::for_testing(false).with_family(family),
            changes: ProxyChanges::new_for_family(node_name, family),
            node_name: node_name.into(),
            last_sync_hash: 0,
            force_sync: Default::default(),
            last_full_sync: None,
            large_cluster_mode: false,
            last_synced: None,
            bind_ip: None,
            service_health_server: None,
            conntrack: None,
        }
    }

    /// The map update and healthcheck tail of a sync, without the dataplane.
    pub(crate) fn apply_and_sync_service_health(&mut self) {
        self.changes.apply();
        self.sync_service_health();
    }
}

#[cfg(test)]
#[path = "proxy_failure_tests.rs"]
mod failure_tests;

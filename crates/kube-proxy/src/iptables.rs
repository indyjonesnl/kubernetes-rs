use crate::iptables_wait::{iptables_command, IptablesLocks};
use anyhow::{Context, Result};
use std::net::IpAddr;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tracing::{debug, error, info, warn};

/// `kubeExternalServicesChain` (pkg/proxy/iptables/proxier.go:59).
const KUBE_EXTERNAL_SERVICES_CHAIN: &str = "KUBE-EXTERNAL-SERVICES";

/// `--iptables-sync-period` default (pkg/proxy/apis/config/v1alpha1/defaults.go).
const DEFAULT_SYNC_PERIOD: Duration = Duration::from_secs(30);

/// Directories searched after `$PATH`. Upstream kube-proxy execs bare command
/// names (`cmdIPTables = "iptables"`, `cmdIPTablesRestore = "iptables-restore"`,
/// pkg/util/iptables/iptables.go:142-144) and lets the OS resolve them via
/// `$PATH`; the image's iptables-wrapper puts them on it. Our image may not
/// carry a wrapper and container `$PATH`s often omit `sbin` (Alpine installs
/// to `/sbin`, Debian to `/usr/sbin`), so fall back to the usual sbin dirs
/// instead of hardcoding `/usr/sbin` as before (#1581).
const FALLBACK_BIN_DIRS: &[&str] = &[
    "/usr/sbin",
    "/sbin",
    "/usr/local/sbin",
    "/usr/bin",
    "/bin",
    "/usr/local/bin",
];

/// Resolve `name` to an executable path: `$PATH` first (what Go's
/// `exec.LookPath` does for the bare names upstream uses), then the sbin
/// fallbacks. Returns `None` when the binary exists nowhere.
pub(crate) fn resolve_binary(name: &str) -> Option<String> {
    let path_var = std::env::var_os("PATH").unwrap_or_default();
    let dirs: Vec<std::path::PathBuf> = std::env::split_paths(&path_var)
        .chain(FALLBACK_BIN_DIRS.iter().map(std::path::PathBuf::from))
        .collect();
    resolve_binary_in(name, &dirs)
}

fn resolve_binary_in(name: &str, dirs: &[std::path::PathBuf]) -> Option<String> {
    use std::os::unix::fs::PermissionsExt;
    dirs.iter()
        .map(|d| d.join(name))
        .find(|p| {
            std::fs::metadata(p)
                .map(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
                .unwrap_or(false)
        })
        .map(|p| p.to_string_lossy().into_owned())
}

/// Probe one iptables backend. Returns `(has_kube_chains, rule_count)`:
/// whether the `KUBE-` chains kube-proxy/flannel install, or the kubelet's
/// `KUBE-IPTABLES-HINT` / `KUBE-KUBELET-CANARY` hint chains in the mangle
/// table (pkg/kubelet/kubelet_network_linux.go `KubeIPTablesHintChain`: "the
/// chain whose existence in either iptables-legacy or iptables-nft indicates
/// which version of iptables the system is using"), are present, and how many
/// concrete `-A` rule lines the nat table holds. A binary that is missing or
/// errors reports `(false, 0)`.
fn backend_signal(backend: &str) -> (bool, usize) {
    let Ok(out) = Command::new(backend).args(["-t", "nat", "-S"]).output() else {
        return (false, 0);
    };
    if !out.status.success() {
        return (false, 0);
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let mut has_kube = text.lines().any(|l| l.contains("KUBE-"));
    // Count rules (-A ...), not chain declarations (-N/-P).
    let rules = text.lines().filter(|l| l.starts_with("-A")).count();
    if !has_kube {
        if let Ok(m) = Command::new(backend).args(["-t", "mangle", "-S"]).output() {
            if m.status.success() {
                has_kube = String::from_utf8_lossy(&m.stdout)
                    .lines()
                    .any(|l| l.contains("KUBE-IPTABLES-HINT") || l.contains("KUBE-KUBELET-CANARY"));
            }
        }
    }
    (has_kube, rules)
}

/// One probed backend binary: its path and `(kube_chains, rule_count)`.
type Probe = (String, (bool, usize));

/// Pure selection over already-gathered probes, so it is testable without a
/// host iptables. Returns `(iptables_path, restore_binary_name)`, or `None`
/// when no iptables binary exists at all. `default` is plain `iptables`.
fn select_backend(
    nft: Option<Probe>,
    legacy: Option<Probe>,
    default: Option<String>,
) -> Option<(String, &'static str)> {
    const NFT_RESTORE: &str = "iptables-nft-restore";
    const LEGACY_RESTORE: &str = "iptables-legacy-restore";
    let (nft_kube, nft_rules) = nft.as_ref().map(|n| n.1).unwrap_or((false, 0));
    let (legacy_kube, legacy_rules) = legacy.as_ref().map(|l| l.1).unwrap_or((false, 0));
    let decisive = match (nft_kube, legacy_kube) {
        (true, false) => Some(true),
        (false, true) => Some(false),
        // Both or neither show KUBE chains: the busier table wins.
        _ => {
            if nft_rules >= legacy_rules && (nft_rules > 0 || nft_kube) {
                Some(true)
            } else if legacy_rules > 0 || legacy_kube {
                Some(false)
            } else {
                None
            }
        }
    };
    let by_signal = match decisive {
        Some(true) => nft.clone().map(|n| (n.0, NFT_RESTORE)),
        Some(false) => legacy.clone().map(|l| (l.0, LEGACY_RESTORE)),
        None => None,
    };
    by_signal
        // Nothing decisive: the alternatives-managed default.
        .or_else(|| default.map(|d| (d, "iptables-restore")))
        // No plain `iptables` either: any variant binary beats ENOENT.
        .or_else(|| nft.map(|n| (n.0, NFT_RESTORE)))
        .or_else(|| legacy.map(|l| (l.0, LEGACY_RESTORE)))
}

/// Resolve `name` next to the chosen `iptables` binary.
fn resolve_sibling(iptables: &str, name: &str) -> Option<String> {
    let dir = std::path::Path::new(iptables).parent()?;
    resolve_binary_in(name, &[dir.to_path_buf()])
}

/// Detect the iptables binary and its matching `iptables-restore` to use.
/// Returns `(iptables, iptables_restore)`.
///
/// kube-proxy MUST program the same backend (nft vs legacy) that the rest of
/// the netns uses, or its DNAT/MASQUERADE rules land in a ruleset the kernel
/// never evaluates for the traffic in question. The CNI plugin (flannel-rs's
/// ip-masq + portmap) and any other rule-writer in the node must resolve to the
/// SAME backend, or pod/service routing silently breaks.
///
/// We mirror the upstream `iptables-wrapper` heuristic
/// (kubernetes-sigs/iptables-wrappers) — the same logic flannel-rs's
/// `flanneld/src/ipmasq.rs::detect()` uses, so the two always agree:
/// prefer the backend whose tables hold the `KUBE-` / hint chains; failing a
/// clear winner, the busier table; failing that, the alternatives-managed
/// default `iptables`.
///
/// Binaries are resolved through `$PATH` plus sbin fallbacks
/// (`resolve_binary`), not hardcoded `/usr/sbin/...`: on an Alpine node
/// (k0s differential harness, #1581) iptables lives in `/sbin` and the old
/// hardcoded paths all failed with ENOENT, crash-looping the pod.
///
/// Detection runs per IP family (`utiliptables.NewBestEffort` builds one
/// runner per protocol, pkg/util/iptables/iptables.go:268-270 and
/// `newDualStackInternal`): the `ip6tables*` binaries are probed on their own
/// tables, not inferred from the IPv4 result, since the two families can
/// resolve to different backends.
///
/// The result is computed once per family and cached for the process, so every
/// writer in this process (the proxier, `--cleanup`, and `node_net`'s
/// masquerade chain) programs and tears down through the same backend.
pub(crate) fn detect_iptables(family: IpFamily) -> (String, String) {
    static V4: std::sync::OnceLock<(String, String)> = std::sync::OnceLock::new();
    static V6: std::sync::OnceLock<(String, String)> = std::sync::OnceLock::new();
    match family {
        IpFamily::V4 => &V4,
        IpFamily::V6 => &V6,
    }
    .get_or_init(|| detect_iptables_uncached(family))
    .clone()
}

fn detect_iptables_uncached(family: IpFamily) -> (String, String) {
    let probe =
        |name: &str| resolve_binary(&family.binary(name)).map(|p| (p.clone(), backend_signal(&p)));
    let nft = probe("iptables-nft");
    let legacy = probe("iptables-legacy");
    let default = resolve_binary(&family.binary("iptables"));
    debug!(?family, ?nft, ?legacy, ?default, "iptables backend signals");

    let Some((iptables, restore_name)) = select_backend(nft, legacy, default) else {
        warn!(
            "no {} binary found on $PATH or in sbin dirs; using bare name",
            family.binary("iptables")
        );
        return (family.binary("iptables"), family.binary("iptables-restore"));
    };
    // `select_backend` speaks IPv4 binary names; map the restore name to the family.
    let restore_name = family.binary(restore_name);
    // Prefer the restore binary next to the chosen iptables (same family),
    // then any resolvable one, then the family-less `iptables-restore`.
    let restore = resolve_sibling(&iptables, &restore_name)
        .or_else(|| resolve_binary(&restore_name))
        .or_else(|| resolve_binary(&family.binary("iptables-restore")))
        .unwrap_or(restore_name);
    info!("Using {iptables} / {restore} (iptables-wrapper heuristic)");
    (iptables, restore)
}

/// The IP family one proxier instance programs. Upstream creates one proxier
/// per family (`NewDualStackProxier`, pkg/proxy/iptables/proxier.go:93-126)
/// and each only ever sees the Services/Endpoints of its own family.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum IpFamily {
    #[default]
    V4,
    V6,
}

impl IpFamily {
    /// `v1.IPFamily`'s value, the `ip_family` metric and healthz key.
    pub fn name(self) -> &'static str {
        match self {
            Self::V4 => "IPv4",
            Self::V6 => "IPv6",
        }
    }

    /// Family of an IP literal, `None` if it does not parse. Mirrors
    /// `netutils.IsIPv6String` as used by `proxyutil.GetClusterIPByFamily`
    /// (pkg/proxy/util/utils.go:190).
    pub fn of(ip: &str) -> Option<Self> {
        match ip.parse::<std::net::IpAddr>().ok()? {
            std::net::IpAddr::V4(_) => Some(Self::V4),
            std::net::IpAddr::V6(_) => Some(Self::V6),
        }
    }

    /// `ip6tables*` counterpart of an `iptables*` binary, keeping the
    /// directory and backend variant (`iptables-nft-restore` ->
    /// `ip6tables-nft-restore`). Upstream: `cmdIP6Tables = "ip6tables"`,
    /// `cmdIP6TablesRestore = "ip6tables-restore"`
    /// (pkg/util/iptables/iptables.go:142-150, `newInternal` picks per
    /// protocol).
    pub fn binary(self, iptables_binary: &str) -> String {
        if self == Self::V4 {
            return iptables_binary.to_string();
        }
        let path = std::path::Path::new(iptables_binary);
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or(iptables_binary);
        let v6 = name.replacen("iptables", "ip6tables", 1);
        match path.parent().filter(|d| !d.as_os_str().is_empty()) {
            Some(dir) => dir.join(v6).to_string_lossy().into_owned(),
            None => v6,
        }
    }
}

/// The EndpointSlice endpoints serving `svc_port` of `service` for `family`.
///
/// EndpointSlice ports are TARGET ports (container port), not service ports:
/// match by port name, target port number, the service port, or take all when
/// the service has a single port. Shared by the NAT and filter builders so both
/// agree on which services have endpoints (`hasEndpoints`, iptables/proxier.go
/// :1000-1006 gates the `nat` chains and the `filter` REJECT on the same set).
#[allow(clippy::type_complexity)]
fn matching_endpoints(
    service: &kubernetes_rs_common::resources::Service,
    svc_port: &kubernetes_rs_common::resources::ServicePort,
    family: IpFamily,
    endpointslice_map: &std::collections::HashMap<String, Vec<(String, Option<String>, u16)>>,
) -> Vec<(String, u16)> {
    let namespace = service.metadata.namespace.as_deref().unwrap_or("default");
    let svc_key = format!("{}/{}", namespace, service.metadata.name);
    let target_port = svc_port.target_port.as_ref().and_then(|tp| match tp {
        kubernetes_rs_common::resources::IntOrString::Int(p) => Some(*p as u16),
        kubernetes_rs_common::resources::IntOrString::String(s) => s.parse::<u16>().ok(),
    });
    endpointslice_map
        .get(&svc_key)
        .map(|eps| {
            eps.iter()
                // An IPv6 proxier must not see IPv4 endpoints and vice versa
                // (EndpointSlice addressType split).
                .filter(|(ip, _, _)| IpFamily::of(ip) == Some(family))
                .filter(|(_, port_name, ep_port)| {
                    if svc_port.name.is_some() && svc_port.name.as_deref() == port_name.as_deref() {
                        return true;
                    }
                    if target_port == Some(*ep_port) {
                        return true;
                    }
                    if i32::from(*ep_port) == svc_port.port {
                        return true;
                    }
                    service.spec.ports.len() == 1
                })
                .map(|(ip, _, ep_port)| (ip.clone(), *ep_port))
                .collect()
        })
        .unwrap_or_default()
}

/// `portProtoHash` (pkg/proxy/iptables/proxier.go:643-647): the first 16
/// characters of the standard base32 encoding of
/// `sha256(servicePortName + protocol)`, with the protocol lower-cased
/// (`strings.ToLower(string(svcPort.Protocol()))`, proxier.go:345).
pub(crate) fn port_proto_hash(service_port_name: &str, protocol: &str) -> String {
    use sha2::{Digest, Sha256};
    const ALPHABET: &[u8; 32] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
    let digest = Sha256::digest(format!("{service_port_name}{protocol}").as_bytes());
    // 10 bytes = 80 bits = exactly 16 base32 characters, so no padding.
    let bits = digest[..10]
        .iter()
        .fold(0u128, |acc, b| (acc << 8) | u128::from(*b));
    (0..16)
        .map(|i| ALPHABET[((bits >> (75 - 5 * i)) & 31) as usize] as char)
        .collect()
}

/// `servicePortExternalChainName` (proxier.go:649-653 `KUBE-EXT-`).
pub(crate) fn external_chain_name(service_port_name: &str, protocol: &str) -> String {
    format!("KUBE-EXT-{}", port_proto_hash(service_port_name, protocol))
}

/// `servicePortPolicyClusterChainName` (`KUBE-SVC-`).
pub(crate) fn cluster_policy_chain_name(service_port_name: &str, protocol: &str) -> String {
    format!("KUBE-SVC-{}", port_proto_hash(service_port_name, protocol))
}

/// The Service's ClusterIP for `family`, or `None`. Port of
/// `proxyutil.GetClusterIPByFamily` (pkg/proxy/util/utils.go:190-214): with
/// no `ipFamilies` fall back to the single `clusterIP` (skew tolerance),
/// otherwise take `clusterIPs[i]` where `ipFamilies[i]` matches.
pub fn cluster_ip_for_family(
    service: &kubernetes_rs_common::resources::Service,
    family: IpFamily,
) -> Option<String> {
    use kubernetes_rs_common::resources::service::IPFamily;
    let spec = &service.spec;
    let families = spec.ip_families.as_deref().unwrap_or_default();
    if families.is_empty() {
        let ip = spec
            .cluster_ip
            .as_deref()
            .filter(|i| !i.is_empty() && *i != "None")?;
        return (IpFamily::of(ip) == Some(family)).then(|| ip.to_string());
    }
    let want = match family {
        IpFamily::V4 => IPFamily::IPv4,
        IpFamily::V6 => IPFamily::IPv6,
    };
    let idx = families.iter().position(|f| *f == want)?;
    let ip = spec.cluster_ips.as_deref()?.get(idx)?;
    (!ip.is_empty() && ip != "None").then(|| ip.clone())
}

/// `val != 0` of an integer sysctl (proxier.go:252).
fn sysctl_is_set(value: &str) -> bool {
    value.trim().parse::<i64>().is_ok_and(|v| v != 0)
}

/// Comments of the `POSTROUTING` rules older kubernetes-rs versions added.
const LEGACY_MASQ_COMMENTS: [&str; 5] = [
    "kubernetes-rs ClusterIP DNAT masquerade",
    "kubernetes-rs DNAT traffic masquerade",
    "kubernetes-rs NodePort masquerade",
    "kubernetes-rs nodeport masquerade",
    "kubernetes-rs service hairpin masquerade",
];

/// Masquerade mark, matching upstream kube-proxy's `--iptables-masquerade-bit`
/// default of 14 (`1 << 14` = `0x4000`).
/// K8s ref: pkg/proxy/iptables/proxier.go — `masqueradeMark`.
pub const MASQUERADE_MARK: &str = "0x4000";

/// Chain that sets the masquerade mark on a packet.
/// K8s ref: pkg/proxy/iptables/proxier.go — `kubeMarkMasqChain`.
pub const MARK_MASQ_CHAIN: &str = "KUBE-MARK-MASQ";

/// Chain hooked into POSTROUTING that masquerades every marked packet.
/// K8s ref: pkg/proxy/iptables/proxier.go — `kubePostroutingChain`.
pub const POSTROUTING_CHAIN: &str = "KUBE-POSTROUTING";

/// IptablesManager handles iptables rule programming for service networking
pub struct IptablesManager {
    /// Chain names we create
    services_chain: String,
    nodeports_chain: String,
    /// `--nodeport-addresses` for this manager's family
    /// (`proxier.nodePortAddresses`, iptables/proxier.go:201).
    nodeport_addresses: crate::nodeport_addresses::NodePortAddresses,
    /// `--iptables-localhost-nodeports` (proxier.go:195); see
    /// [`Self::localhost_nodeports`] for the effective value.
    localhost_nodeports: bool,
    /// Host interface addresses (`proxier.networkInterfacer`).
    network: std::sync::Arc<dyn crate::nodeport_addresses::NetworkInterfacer + Send + Sync>,
    /// `KUBE-HOSTPORTS`, which earlier releases installed. Only cleanup
    /// touches it: hostPort is the CNI portmap plugin's job.
    hostports_chain: String,
    /// IP family this instance programs (one manager per family, as upstream
    /// runs one proxier per family).
    ip_family: IpFamily,
    /// The iptables command to use (detected at init)
    iptables_cmd: String,
    /// Matching `iptables-restore` (same backend family as `iptables_cmd`).
    restore_cmd: String,
    /// `lockfilePath14x` / `lockfilePath16x`, taken around a restore that has
    /// no `--wait`.
    lock_paths: (String, String),
    /// Track per-endpoint chains (KUBE-SEP-*) so we can clean them up on flush
    sep_chains: std::sync::Mutex<Vec<String>>,
    /// `proxier.largeClusterMode` (iptables/proxier.go:188-191).
    large_cluster_mode: AtomicBool,
    /// `proxier.syncPeriod` (`--iptables-sync-period`).
    sync_period: Duration,
    /// `proxier.lastIPTablesCleanup`: when stale chains were last looked for.
    last_cleanup: std::sync::Mutex<Option<Instant>>,
    /// `proxier.localDetector` (iptables/proxier.go:167): matches traffic from
    /// local pods; the no-op detector until [`Self::with_local_detector`].
    local_detector: crate::localdetector::DetectLocal,
    /// `masqueradeMark` (proxier.go:263-265): `1 << --iptables-masquerade-bit`.
    masquerade_mark: String,
    /// `--masquerade-all`: SNAT all traffic sent via Service cluster IPs
    /// (`proxier.masqueradeAll`).
    masquerade_all: bool,
    /// Whether the xt_recent kernel module is available
    recent_available: bool,
    /// `proxier.nodeIP`: this node's IP of the manager's family (used to allow
    /// the node itself through `loadBalancerSourceRanges`).
    node_ip: Option<IpAddr>,
    /// `conntrackTCPLiberal` (proxier.go:197-198, :251-253): the kernel
    /// accepts out-of-window TCP, so INVALID packets need not be dropped.
    conntrack_tcp_liberal: bool,
    /// `proxier.nfacct`; `None` when the kernel has no nfacct subsystem.
    nfacct: Option<std::sync::Mutex<Box<dyn crate::nfacct::Interface>>>,
    /// The counters `proxier.nfAcctCounters` marks as existing: only these
    /// are referenced by rules.
    nfacct_counters: std::sync::Mutex<std::collections::BTreeSet<&'static str>>,
}

impl Default for IptablesManager {
    fn default() -> Self {
        Self::new()
    }
}

/// `EnsureSysctl` (pkg/proxy/util/utils.go:179, release-1.35): read the
/// current value and write `new_val` only when it differs. A failed read
/// counts as 0 (Go discards the error from `GetSysctl`).
fn ensure_sysctl(path: &str, new_val: i64) -> Result<()> {
    let old_val = std::fs::read_to_string(path)
        .ok()
        .and_then(|s| s.trim().parse::<i64>().ok())
        .unwrap_or(0);
    if old_val != new_val {
        std::fs::write(path, new_val.to_string())
            .map_err(|e| anyhow::anyhow!("can't set sysctl {path} to {new_val}: {e}"))?;
        info!("Changed sysctl {path}: before {old_val}, after {new_val}");
    }
    Ok(())
}

/// Writes `data` to the child's stdin and closes it. A broken pipe is not an
/// error: the child's exit status decides, as with Go's `os/exec`, which
/// ignores EPIPE from the stdin copy (os/exec/exec_unix.go
/// `skipStdinCopyError`), the runner `restoreInternal` uses
/// (pkg/util/iptables/iptables.go:446-448).
fn write_stdin(child: &mut std::process::Child, data: &str) -> std::io::Result<()> {
    use std::io::Write;
    let Some(mut stdin) = child.stdin.take() else {
        return Ok(());
    };
    match stdin.write_all(data.as_bytes()) {
        Err(e) if e.kind() != std::io::ErrorKind::BrokenPipe => Err(e),
        _ => Ok(()),
    }
}

impl IptablesManager {
    /// Construct an IptablesManager with all subprocess detection skipped.
    /// Useful for tests: build_nat_rules() can be exercised in isolation
    /// without invoking the iptables binary. `recent_available` controls the
    /// session-affinity codepath the test wants to exercise.
    ///
    /// Not gated on `#[cfg(test)]` so integration tests in the `tests/`
    /// crate (which compiles separately from the lib) can call it.
    /// Production code MUST use `IptablesManager::new` so xt_recent
    /// availability is detected from the host kernel.
    /// Sysctls kube-proxy enables on start, as procfs paths.
    ///
    /// - `bridge-nf-call-ip[6]tables`: make iptables apply to bridge-forwarded
    ///   traffic, so pod→NodePort traffic on the container bridge still hits
    ///   PREROUTING/OUTPUT DNAT.
    ///   K8s ref: pkg/proxy/iptables/proxier.go — `ensureBridgeNFCallIPTables`.
    /// - `route_localnet`: allow a packet originally addressed to 127.0.0.1 to
    ///   leave a non-loopback interface once DNAT has rewritten it. Required
    ///   for localhost NodePorts.
    ///   K8s ref: pkg/proxy/iptables/proxier.go:240.
    pub fn required_sysctls() -> &'static [&'static str] {
        &[
            "/proc/sys/net/bridge/bridge-nf-call-iptables",
            "/proc/sys/net/bridge/bridge-nf-call-ip6tables",
            "/proc/sys/net/ipv4/conf/all/route_localnet",
        ]
    }

    /// Apply `--nodeport-addresses` and `--iptables-localhost-nodeports`
    /// (`NewProxier`, iptables/proxier.go:234-238): the CIDRs are filtered to
    /// this manager's family, and localhost NodePorts are forced off when
    /// they cannot contain an IPv4 loopback address.
    pub fn with_nodeport_addresses(mut self, cidrs: &[String], localhost_nodeports: bool) -> Self {
        let family = if self.ip_family == IpFamily::V6 {
            crate::nodeport_addresses::IpFamily::IPv6
        } else {
            crate::nodeport_addresses::IpFamily::IPv4
        };
        self.nodeport_addresses = crate::nodeport_addresses::NodePortAddresses::new(family, cidrs);
        self.localhost_nodeports = localhost_nodeports;
        self
    }

    /// Install the local-traffic detector (`getLocalDetectors`' result for this
    /// manager's family, server_linux.go:383).
    pub fn with_local_detector(mut self, detector: crate::localdetector::DetectLocal) -> Self {
        self.set_local_detector(detector);
        self
    }

    /// Record this node's IP (`proxier.nodeIP`).
    pub fn set_node_ip(&mut self, ip: Option<IpAddr>) {
        self.node_ip = ip;
    }

    /// `--iptables-masquerade-bit` (proxier.go:263-264):
    /// `masqueradeValue := 1 << uint(masqueradeBit)`, rendered as hex.
    /// Upstream formats `%#08x`; iptables treats `0x4000` and `0x004000`
    /// identically, and the unpadded form keeps the default rules unchanged.
    pub fn with_masquerade_bit(mut self, bit: u32) -> Self {
        self.set_masquerade_bit(bit);
        self
    }

    /// Callers validate the range first (validation.go:94-116 requires
    /// `[0, 31]`); a bit outside it is clamped to the default 14 here rather
    /// than overflowing the shift.
    pub fn set_masquerade_bit(&mut self, bit: u32) {
        let bit = if bit > 31 { 14 } else { bit };
        self.masquerade_mark = format!("{:#x}", 1u32 << bit);
    }

    /// `--masquerade-all` (iptables/proxier.go:163 `masqueradeAll`).
    pub fn with_masquerade_all(mut self, masquerade_all: bool) -> Self {
        self.masquerade_all = masquerade_all;
        self
    }

    pub fn set_masquerade_all(&mut self, masquerade_all: bool) {
        self.masquerade_all = masquerade_all;
    }

    pub fn set_local_detector(&mut self, detector: crate::localdetector::DetectLocal) {
        self.local_detector = detector;
    }

    /// Replace the host interface lookup (tests).
    pub fn with_network_interfacer(
        mut self,
        nw: std::sync::Arc<dyn crate::nodeport_addresses::NetworkInterfacer + Send + Sync>,
    ) -> Self {
        self.network = nw;
        self
    }

    /// Effective `localhostNodePorts` (proxier.go:236-238).
    pub fn localhost_nodeports(&self) -> bool {
        crate::nodeport_addresses::effective_localhost_nodeports(
            &self.nodeport_addresses,
            self.localhost_nodeports,
        )
    }

    /// Destination matches of the NodePorts tail-call, see
    /// [`crate::nodeport_addresses::nodeport_destinations`].
    pub fn nodeport_jump_destinations(&self) -> Vec<Vec<String>> {
        let family = if self.ip_family == IpFamily::V6 {
            crate::nodeport_addresses::IpFamily::IPv6
        } else {
            crate::nodeport_addresses::IpFamily::IPv4
        };
        let mut errors = Vec::new();
        let rules = crate::nodeport_addresses::nodeport_destinations(
            &self.nodeport_addresses,
            family,
            self.localhost_nodeports(),
            self.network.as_ref(),
            &mut errors,
        );
        for e in errors {
            warn!("{e}");
        }
        rules
    }

    /// Run `command` instead of the detected `iptables` binary.
    #[cfg(test)]
    pub(crate) fn with_iptables_command(mut self, command: &str) -> Self {
        self.iptables_cmd = command.to_string();
        self
    }

    #[cfg(test)]
    pub(crate) fn with_restore_command(mut self, command: &str) -> Self {
        self.restore_cmd = command.to_string();
        self
    }

    /// Set at the beginning of every sync (iptables/proxier.go:912-918).
    pub fn set_large_cluster_mode(&self, large: bool) {
        self.large_cluster_mode.store(large, Ordering::Relaxed);
    }

    /// `--iptables-sync-period`.
    pub fn set_sync_period(&mut self, period: Duration) {
        self.sync_period = period;
    }

    pub fn for_testing(recent_available: bool) -> Self {
        Self {
            services_chain: "KUBERNETES_RS-SERVICES".to_string(),
            nodeports_chain: "KUBERNETES_RS-NODEPORTS".to_string(),
            nodeport_addresses: crate::nodeport_addresses::NodePortAddresses::new(
                crate::nodeport_addresses::IpFamily::IPv4,
                &[],
            ),
            localhost_nodeports: true,
            network: std::sync::Arc::new(crate::nodeport_addresses::ProcNetworkInterfacer),
            hostports_chain: "KUBE-HOSTPORTS".to_string(),
            ip_family: IpFamily::V4,
            iptables_cmd: "/usr/sbin/iptables".to_string(),
            restore_cmd: "iptables-restore".to_string(),
            // Not the host's: tests run unprivileged.
            lock_paths: (
                "@kubernetes-rs-xtables-test".to_string(),
                std::env::temp_dir()
                    .join("kubernetes-rs-xtables-test.lock")
                    .display()
                    .to_string(),
            ),
            sep_chains: std::sync::Mutex::new(Vec::new()),
            large_cluster_mode: AtomicBool::new(false),
            sync_period: DEFAULT_SYNC_PERIOD,
            last_cleanup: std::sync::Mutex::new(None),
            local_detector: crate::localdetector::new_no_op_local_detector(),
            masquerade_mark: MASQUERADE_MARK.to_string(),
            masquerade_all: false,
            recent_available,
            node_ip: None,
            conntrack_tcp_liberal: false,
            nfacct: None,
            nfacct_counters: Default::default(),
        }
    }

    pub fn new() -> Self {
        Self::new_for_family(IpFamily::V4)
    }

    /// `proxier.ipFamily` (iptables/proxier.go:136).
    pub fn family(&self) -> IpFamily {
        self.ip_family
    }

    #[cfg(test)]
    pub(crate) fn with_family(mut self, family: IpFamily) -> Self {
        self.ip_family = family;
        self
    }

    /// Manager for one IP family; `ip6tables*` for IPv6.
    pub fn new_for_family(ip_family: IpFamily) -> Self {
        let (iptables_cmd, restore_cmd) = detect_iptables(ip_family);
        // Probe whether the xt_recent module is available by trying a dummy check rule.
        // If the module is missing, stderr contains "Couldn't load" or "No such file".
        // If the rule just doesn't exist, stderr contains "does a matching rule exist"
        // which means the module loaded fine.
        let recent_available = iptables_command(&iptables_cmd)
            .args([
                "-t",
                "nat",
                "-C",
                "OUTPUT",
                "-m",
                "recent",
                "--name",
                "__probe__",
                "--rcheck",
                "-j",
                "RETURN",
            ])
            .output()
            .map(|o| {
                let stderr = String::from_utf8_lossy(&o.stderr);
                !stderr.contains("Couldn't load") && !stderr.contains("No such file")
            })
            .unwrap_or(false);
        if recent_available {
            info!("xt_recent module is available, session affinity will use it");
        } else {
            warn!(
                "xt_recent module is NOT available, session affinity will fall back to direct DNAT"
            );
        }
        // proxier.go:251-253.
        let conntrack_tcp_liberal =
            std::fs::read_to_string("/proc/sys/net/netfilter/nf_conntrack_tcp_be_liberal")
                .is_ok_and(|v| sysctl_is_set(&v));
        Self {
            services_chain: "KUBERNETES_RS-SERVICES".to_string(),
            nodeports_chain: "KUBERNETES_RS-NODEPORTS".to_string(),
            nodeport_addresses: crate::nodeport_addresses::NodePortAddresses::new(
                if ip_family == IpFamily::V6 {
                    crate::nodeport_addresses::IpFamily::IPv6
                } else {
                    crate::nodeport_addresses::IpFamily::IPv4
                },
                &[],
            ),
            localhost_nodeports: true,
            network: std::sync::Arc::new(crate::nodeport_addresses::ProcNetworkInterfacer),
            hostports_chain: "KUBE-HOSTPORTS".to_string(),
            ip_family,
            iptables_cmd,
            restore_cmd,
            lock_paths: (
                crate::iptables_wait::LOCKFILE_PATH_14X.to_string(),
                crate::iptables_wait::LOCKFILE_PATH_16X.to_string(),
            ),
            sep_chains: std::sync::Mutex::new(Vec::new()),
            large_cluster_mode: AtomicBool::new(false),
            sync_period: DEFAULT_SYNC_PERIOD,
            last_cleanup: std::sync::Mutex::new(None),
            local_detector: crate::localdetector::new_no_op_local_detector(),
            masquerade_mark: MASQUERADE_MARK.to_string(),
            masquerade_all: false,
            recent_available,
            node_ip: None,
            conntrack_tcp_liberal,
            // proxier.go:268-271.
            nfacct: match crate::nfacct::new() {
                Ok(runner) => Some(std::sync::Mutex::new(Box::new(runner))),
                Err(e) => {
                    error!("Failed to create nfacct runner, nfacct based metrics won't be available: {e}");
                    None
                }
            },
            nfacct_counters: Default::default(),
        }
    }

    /// The privileged sysctl setup `NewProxier` performs before it builds any
    /// rules (iptables/proxier.go:236-246 `EnsureSysctl(sysctlRouteLocalnet, 1)`),
    /// plus bridge-nf-call-iptables. `--init-only` runs just this
    /// (proxier.go:257-260 `if initOnly { return nil, nil }`).
    pub fn init_sysctls(&self) {
        // Enable bridge-nf-call-iptables so that iptables rules apply to
        // bridge-forwarded traffic. Without this, pod-to-NodePort traffic
        // within the container bridge bypasses PREROUTING/OUTPUT DNAT rules.
        // K8s ref: k8s.io/kubernetes/pkg/proxy/iptables/proxier.go — ensureBridgeNFCallIPTables
        // route_localnet lets a packet whose original destination was 127.0.0.1
        // leave a non-loopback interface after DNAT, which is what makes
        // localhost NodePorts reachable.
        // K8s ref: pkg/proxy/iptables/proxier.go:240 — EnsureSysctl(sysctlRouteLocalnet, 1)
        for sysctl in Self::required_sysctls() {
            // route_localnet is only set for localhost NodePorts
            // (proxier.go:236-244); with --nodeport-addresses filtering out
            // loopback, or --iptables-localhost-nodeports=false, it stays off.
            if sysctl.ends_with("/route_localnet") && !self.localhost_nodeports() {
                debug!("route_localnet not required: localhost NodePorts disabled");
                continue;
            }
            if std::path::Path::new(sysctl).exists() {
                if let Err(e) = std::fs::write(sysctl, "1") {
                    warn!(
                        "Failed to enable {}: {} (NodePort from pods may not work)",
                        sysctl, e
                    );
                } else {
                    info!("Enabled {}", sysctl);
                }
            } else if sysctl.contains("/bridge/") {
                // Try loading br_netfilter module
                let _ = Command::new("modprobe").arg("br_netfilter").output();
                if std::path::Path::new(sysctl).exists() {
                    let _ = std::fs::write(sysctl, "1");
                    info!("Loaded br_netfilter and enabled {}", sysctl);
                } else {
                    debug!("{} not available (br_netfilter module not loaded)", sysctl);
                }
            } else {
                debug!("{} not available on this kernel", sysctl);
            }
        }
    }

    /// The sysctl work `NewProxier` does before its `initOnly` return
    /// (iptables/proxier.go:236-246): only `route_localnet=1`, and only when
    /// localhost NodePorts are enabled (`EnsureSysctl`, pkg/proxy/util/utils.go).
    /// A write failure is returned, as upstream returns the error, so
    /// `--init-only` exits non-zero. No bridge sysctls and no modprobe: upstream
    /// has neither.
    pub fn init_only_sysctls(&self) -> Result<()> {
        if !self.localhost_nodeports() {
            return Ok(());
        }
        info!("Setting route_localnet=1 to allow node-ports on localhost");
        ensure_sysctl("/proc/sys/net/ipv4/conf/all/route_localnet", 1)
    }

    /// One-time start-up work: remove a previous instance's rules and set the
    /// sysctls. Chains and jump rules are the
    /// sync's job ([`Self::ensure_top_level_rules`]).
    pub fn initialize(&self) {
        info!("Initializing kube-proxy iptables state");

        // Best-effort flush of any KUBERNETES_RS-* chains left over from a
        // previous instance that was force-killed (SIGKILL / OOM) and never
        // ran its Drop. Without this the next run would stack duplicate jump
        // rules onto the host's PREROUTING/OUTPUT and the iptables state
        // diverges from what kube-proxy believes it controls. Errors are
        // ignored — on a clean first run the chains simply don't exist yet.
        let _ = self.cleanup();

        self.init_sysctls();
    }

    /// "ensure the nfacct counters" (proxier.go:812-822), part of a full sync.
    fn ensure_nfacct_counters(&self) {
        let Some(nfacct) = &self.nfacct else {
            return;
        };
        let mut nfacct = nfacct.lock().unwrap_or_else(|e| e.into_inner());
        let mut ensured = self
            .nfacct_counters
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        for name in crate::nfacct::PROXY_COUNTERS {
            match nfacct.ensure(name) {
                Ok(()) => {
                    ensured.insert(name);
                }
                Err(e) => {
                    ensured.remove(name);
                    error!("Failed to create nfacct counter; the corresponding metric will not be updated, counter={name}: {e}");
                }
            }
        }
    }

    fn has_nfacct_counter(&self, name: &str) -> bool {
        self.nfacct_counters
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(name)
    }

    /// Ensure the top-level chains and the jumps into them, the part of a full
    /// `syncProxyRules` that precedes the restore (iptables/proxier.go:785-810).
    /// Every step is check-then-add, so it is safe to repeat.
    pub fn ensure_top_level_rules(&self) -> Result<()> {
        // Create our custom chains if they don't exist
        self.ensure_chain("nat", &self.services_chain)?;
        self.ensure_chain("nat", &self.nodeports_chain)?;

        // filter-table service chains holding the no-endpoints REJECT rules
        // and their jumps (`iptablesJumpChains`, proxier.go:379-383):
        // KUBE-EXTERNAL-SERVICES from INPUT and FORWARD, KUBE-SERVICES from
        // FORWARD and OUTPUT, both for NEW connections only.
        let external_chain = self.external_services_chain();
        self.ensure_chain("filter", &self.services_chain)?;
        self.ensure_chain("filter", &external_chain)?;
        let ct_new: Vec<String> = ["-m", "conntrack", "--ctstate", "NEW"]
            .iter()
            .map(|x| x.to_string())
            .collect();
        for (from, chain, comment) in [
            (
                "INPUT",
                &external_chain,
                "kubernetes externally-visible service portals",
            ),
            (
                "FORWARD",
                &external_chain,
                "kubernetes externally-visible service portals",
            ),
            (
                "FORWARD",
                &self.services_chain,
                "kubernetes service portals",
            ),
            ("OUTPUT", &self.services_chain, "kubernetes service portals"),
        ] {
            self.ensure_jump_rule_with_match("filter", from, chain, comment, &ct_new)?;
        }
        // KUBE-NODEPORTS (health check ports) and KUBE-PROXY-FIREWALL
        // (load-balancer source-range drops) in the filter table
        // (`iptablesJumpChains`, proxier.go:379-387).
        let firewall_chain = self.firewall_chain();
        self.ensure_chain("filter", &self.nodeports_chain)?;
        self.ensure_chain("filter", &firewall_chain)?;
        self.ensure_jump_rule(
            "filter",
            "INPUT",
            &self.nodeports_chain,
            "kubernetes health check service ports",
        )?;
        for from in ["INPUT", "OUTPUT", "FORWARD"] {
            self.ensure_jump_rule_with_match(
                "filter",
                from,
                &firewall_chain,
                "kubernetes load balancer firewall",
                &ct_new,
            )?;
        }

        // Add jump rules from PREROUTING and OUTPUT to our chains
        self.ensure_jump_rule(
            "nat",
            "PREROUTING",
            &self.services_chain,
            "kubernetes service portals",
        )?;

        self.ensure_jump_rule(
            "nat",
            "OUTPUT",
            &self.services_chain,
            "kubernetes service portals",
        )?;

        // Mark-for-masquerade machinery. Service rules mark the packets that
        // need SNAT; this chain pair turns that mark into an actual SNAT in
        // POSTROUTING.
        // ensure_jump_rule prepends, which matters: the container bridge's own
        // MASQUERADE rules would otherwise stomp on ours.
        // K8s ref: pkg/proxy/iptables/proxier.go — kubePostroutingChain /
        // kubeMarkMasqChain.
        self.ensure_chain("nat", MARK_MASQ_CHAIN)?;
        self.ensure_chain("nat", POSTROUTING_CHAIN)?;
        self.ensure_jump_rule(
            "nat",
            "POSTROUTING",
            POSTROUTING_CHAIN,
            "kubernetes postrouting rules",
        )?;

        // filter `KUBE-FORWARD` and its jump (`iptablesJumpChains`,
        // proxier.go:384); its rules are part of every sync's restore.
        self.ensure_chain("filter", "KUBE-FORWARD")?;
        self.ensure_jump_rule(
            "filter",
            "FORWARD",
            "KUBE-FORWARD",
            "kubernetes forwarding rules",
        )?;

        self.ensure_nfacct_counters();

        Ok(())
    }

    /// Tail-call into the NodePorts chain for traffic addressed to a node
    /// address (proxier.go:1389-1427): `--dst-type LOCAL` when
    /// --nodeport-addresses matches all, else one `-d <ip>` rule per node IP.
    /// Upstream rewrites these in every restore, so every sync calls this:
    /// missing rules are added, then rules for addresses that no longer match
    /// are removed, leaving no gap for the ones that stay.
    pub fn sync_nodeport_jumps(&self) -> Result<()> {
        let destinations = self.nodeport_jump_destinations();
        let wanted: Vec<_> = destinations.iter().map(|d| destination_key(d)).collect();
        for from in ["PREROUTING", "OUTPUT"] {
            for dst in &destinations {
                self.ensure_jump_rule_with_match(
                    "nat",
                    from,
                    &self.nodeports_chain,
                    "kubernetes service node ports",
                    dst,
                )?;
            }
            self.remove_jump_rules_unless("nat", from, &self.nodeports_chain, |rule| {
                wanted.contains(&destination_key(rule))
            })?;
        }
        Ok(())
    }

    /// pkg/util/iptables/iptables.go:273-289 `EnsureChain`: only exit status 1
    /// (chain already exists) is tolerated; any other failure (xtables lock,
    /// resource problem status 4, permissions) is an error:
    /// `error creating chain %q: %v: %s`.
    fn ensure_chain(&self, table: &str, chain: &str) -> Result<()> {
        let output = iptables_command(&self.iptables_cmd)
            .args(["-t", table, "-N", chain])
            .output()
            .with_context(|| format!("error creating chain {chain:?}"))?;
        ensure_chain_status(chain, &output)
    }

    /// Ensure a jump rule exists
    fn ensure_jump_rule(
        &self,
        table: &str,
        from_chain: &str,
        to_chain: &str,
        comment: &str,
    ) -> Result<()> {
        // Check if jump rule already exists
        let check = iptables_command(&self.iptables_cmd)
            .args([
                "-t",
                table,
                "-C",
                from_chain,
                "-j",
                to_chain,
                "-m",
                "comment",
                "--comment",
                comment,
            ])
            .output();

        match check {
            Ok(output) if output.status.success() => {
                debug!(
                    "Jump rule from {} to {} already exists",
                    from_chain, to_chain
                );
                return Ok(());
            }
            _ => {}
        }

        // Insert the jump rule at the top of the chain so our rules are
        // evaluated before any Docker/Podman rules that might RETURN early.
        let output = iptables_command(&self.iptables_cmd)
            .args([
                "-t",
                table,
                "-I",
                from_chain,
                "1",
                "-j",
                to_chain,
                "-m",
                "comment",
                "--comment",
                comment,
            ])
            .output()
            .context("Failed to add iptables jump rule")?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            error!("Failed to add jump rule: {}", stderr);
            return Err(anyhow::anyhow!("Failed to add jump rule: {}", stderr));
        }

        debug!("Added jump rule from {} to {}", from_chain, to_chain);
        Ok(())
    }

    /// Flush all rules in our custom chains and clean up per-endpoint chains
    pub fn flush_rules(&self) -> Result<()> {
        debug!("Flushing kube-proxy iptables rules");

        self.flush_chain("nat", &self.services_chain)?;
        self.flush_chain("nat", &self.nodeports_chain)?;
        // KUBE-FORWARD must be flushed too — without this, cleanup()'s
        // the chain deletion in cleanup() fails because the chain
        // still has rules.
        self.flush_chain("filter", "KUBE-FORWARD")?;
        self.flush_chain("filter", &self.services_chain)?;
        self.flush_chain("filter", &self.external_services_chain())?;
        self.flush_chain("filter", &self.nodeports_chain)?;
        self.flush_chain("filter", &self.firewall_chain())?;

        // Clean up all per-endpoint (SEP) chains from previous sync.
        // These must be flushed and deleted, otherwise on resync:
        // - iptables -N fails (chain already exists)
        // - iptables -A appends duplicate rules to the existing chain
        // This causes stale/duplicate DNAT rules that break routing.
        let chains = {
            let mut guard = self.sep_chains.lock().unwrap();
            std::mem::take(&mut *guard)
        };
        for chain in &chains {
            let _ = iptables_command(&self.iptables_cmd)
                .args(["-t", "nat", "-F", chain.as_str()])
                .output();
            let _ = iptables_command(&self.iptables_cmd)
                .args(["-t", "nat", "-X", chain.as_str()])
                .output();
            debug!("Cleaned up SEP chain {}", chain);
        }

        // Also clean up any leftover KUBE-SEP / KUBE-NP-SEP chains that might
        // exist from a previous run (e.g., after a crash or restart).
        if let Ok(output) = iptables_command(&self.iptables_cmd)
            .args(["-t", "nat", "-L", "-n"])
            .output()
        {
            let stdout = String::from_utf8_lossy(&output.stdout);
            for line in stdout.lines() {
                if let Some(rest) = line
                    .strip_prefix("Chain KUBE-SEP-")
                    .or_else(|| line.strip_prefix("Chain KUBE-NP-SEP-"))
                {
                    // Extract chain name: "Chain KUBE-SEP-xxx (N references)"
                    let full_line = if line.starts_with("Chain KUBE-NP-SEP-") {
                        format!(
                            "KUBE-NP-SEP-{}",
                            rest.split_whitespace().next().unwrap_or("")
                        )
                    } else {
                        format!("KUBE-SEP-{}", rest.split_whitespace().next().unwrap_or(""))
                    };
                    let _ = iptables_command(&self.iptables_cmd)
                        .args(["-t", "nat", "-F", full_line.as_str()])
                        .output();
                    let _ = iptables_command(&self.iptables_cmd)
                        .args(["-t", "nat", "-X", full_line.as_str()])
                        .output();
                    debug!("Cleaned up leftover chain {}", full_line);
                }
            }
        }

        // KUBE-SVC-/KUBE-EXT- chains are not tracked; none is active on flush.
        self.delete_stale_service_chains("");

        Ok(())
    }

    /// Flush all rules in a specific chain
    fn flush_chain(&self, table: &str, chain: &str) -> Result<()> {
        // Waits for the xtables lock rather than failing under
        // contention (see apply_nat_rules_atomic). This runs on the fallback
        // rebuild path, so a lock failure here would widen the no-rules gap.
        let output = iptables_command(&self.iptables_cmd)
            .args(["-t", table, "-F", chain])
            .output()
            .context(format!("Failed to flush chain {}", chain))?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            warn!("Failed to flush chain {}: {}", chain, stderr);
        } else {
            debug!("Flushed chain {}", chain);
        }

        Ok(())
    }

    /// Run an iptables command with error logging instead of silently discarding errors
    fn run_iptables_logged(&self, args: &[&str], description: &str) -> bool {
        match iptables_command(&self.iptables_cmd).args(args).output() {
            Ok(output) if output.status.success() => {
                debug!("iptables {}: success", description);
                true
            }
            Ok(output) => {
                let stderr = String::from_utf8_lossy(&output.stderr);
                // "Chain already exists" is expected for -N on existing chains
                if !stderr.contains("Chain already exists") {
                    warn!("iptables {} failed: {}", description, stderr.trim());
                }
                false
            }
            Err(e) => {
                error!("Failed to execute iptables for {}: {}", description, e);
                false
            }
        }
    }

    /// Track a SEP chain name so it can be cleaned up during flush
    fn track_sep_chain(&self, chain: &str) {
        let mut guard = self.sep_chains.lock().unwrap();
        guard.push(chain.to_string());
    }

    /// Add rules for a ClusterIP service.
    ///
    /// Session affinity implementation:
    /// - When `recent_available` is true, uses xt_recent module to track client IPs.
    ///   Each endpoint gets a per-endpoint chain (KUBE-SEP-*) with two separate rules:
    ///     1. `recent --set` to mark the source IP (always matches, does NOT terminate)
    ///     2. `DNAT` to redirect traffic (terminates)
    ///        The main chain has recent-check rules first (sticky routing), then
    ///        probability-based fallback rules for new connections.
    /// - When `recent_available` is false, falls back to direct DNAT rules without
    ///   session affinity (service is still reachable, just not sticky).
    ///
    /// Probability calculation uses the Kubernetes approach: rule i has probability
    /// 1/(N-i) so each endpoint gets an equal share of traffic.
    pub fn add_clusterip_rules(
        &self,
        service_ip: &str,
        port: u16,
        endpoints: &[(String, u16)],
        protocol: &str,
        session_affinity: bool,
        affinity_timeout: i32,
    ) -> Result<()> {
        if endpoints.is_empty() {
            debug!(
                "No endpoints for service {}:{}, skipping rules",
                service_ip, port
            );
            return Ok(());
        }

        debug!(
            "Adding ClusterIP rules for {}:{} ({}) with {} endpoints (affinity={})",
            service_ip,
            port,
            protocol,
            endpoints.len(),
            session_affinity
        );

        let proto = protocol.to_lowercase();
        let n = endpoints.len();

        if session_affinity && self.recent_available {
            // Session affinity with xt_recent module available.
            // Combine recent --set with DNAT in a single rule (K8s pattern) so
            // --set only fires when the rule actually matches (correct protocol
            // and port) rather than every packet that traverses the chain.
            // K8s ref: pkg/proxy/iptables/proxier.go writeServiceToEndpointRules.
            let timeout_str = affinity_timeout.to_string();
            for (idx, (endpoint_ip, endpoint_port)) in endpoints.iter().enumerate() {
                let sep_chain =
                    format!("KUBE-SEP-{}-{}-{}", service_ip.replace('.', ""), port, idx);
                let recent_name =
                    format!("AFFINITY-{}-{}-{}", service_ip.replace('.', ""), port, idx);
                let dnat_target = format!("{}:{}", endpoint_ip, endpoint_port);

                // Create the per-endpoint chain
                self.run_iptables_logged(
                    &["-t", "nat", "-N", &sep_chain],
                    &format!("create SEP chain {}", sep_chain),
                );
                self.track_sep_chain(&sep_chain);

                // Single SEP rule: recent --set + DNAT in one shot.
                self.run_iptables_logged(
                    &[
                        "-t",
                        "nat",
                        "-A",
                        &sep_chain,
                        "-p",
                        &proto,
                        "-m",
                        "recent",
                        "--name",
                        &recent_name,
                        "--set",
                        "-j",
                        "DNAT",
                        "--to-destination",
                        &dnat_target,
                    ],
                    &format!("SEP {} recent-set + DNAT -> {}", sep_chain, dnat_target),
                );

                // In the main services chain: check if source was recently seen
                // for this endpoint -> jump to its SEP chain (sticky routing)
                let port_str = port.to_string();
                self.run_iptables_logged(
                    &[
                        "-t",
                        "nat",
                        "-A",
                        &self.services_chain,
                        "-d",
                        service_ip,
                        "-p",
                        &proto,
                        "--dport",
                        &port_str,
                        "-m",
                        "recent",
                        "--name",
                        &recent_name,
                        "--rcheck",
                        "--seconds",
                        &timeout_str,
                        "--reap",
                        "-j",
                        &sep_chain,
                    ],
                    &format!("affinity recent check for {}", sep_chain),
                );
            }

            // Add probability-based fallback rules for new connections
            // (sources not yet tracked by recent module)
            let port_str = port.to_string();
            for (idx, _) in endpoints.iter().enumerate() {
                let is_last = idx == n - 1;
                let sep_chain =
                    format!("KUBE-SEP-{}-{}-{}", service_ip.replace('.', ""), port, idx);
                let mut args = vec![
                    "-t",
                    "nat",
                    "-A",
                    &self.services_chain,
                    "-d",
                    service_ip,
                    "-p",
                    &proto,
                    "--dport",
                    &port_str,
                ];
                let prob_str;
                if !is_last {
                    // Kubernetes probability: 1/(N-idx) for uniform distribution
                    let prob = 1.0 / (n - idx) as f64;
                    prob_str = format!("{:.10}", prob);
                    args.extend_from_slice(&[
                        "-m",
                        "statistic",
                        "--mode",
                        "random",
                        "--probability",
                        &prob_str,
                    ]);
                }
                args.extend_from_slice(&["-j", &sep_chain]);
                self.run_iptables_logged(
                    &args,
                    &format!("affinity probability fallback for {}", sep_chain),
                );
            }
        } else {
            // No session affinity, or single endpoint, or recent module unavailable.
            // Use direct DNAT rules with proper probability distribution.
            let port_str = port.to_string();
            for (idx, (endpoint_ip, endpoint_port)) in endpoints.iter().enumerate() {
                let is_last = idx == n - 1;
                let dnat_target = format!("{}:{}", endpoint_ip, endpoint_port);

                let mut args = vec![
                    "-t",
                    "nat",
                    "-A",
                    &self.services_chain,
                    "-d",
                    service_ip,
                    "-p",
                    &proto,
                    "--dport",
                    &port_str,
                ];
                let prob_str;
                if !is_last {
                    // Kubernetes probability: 1/(N-idx)
                    let prob = 1.0 / (n - idx) as f64;
                    prob_str = format!("{:.10}", prob);
                    args.extend_from_slice(&[
                        "-m",
                        "statistic",
                        "--mode",
                        "random",
                        "--probability",
                        &prob_str,
                    ]);
                }
                let comment = format!("kubernetes-rs service {}:{}", service_ip, port);
                args.extend_from_slice(&[
                    "-j",
                    "DNAT",
                    "--to-destination",
                    &dnat_target,
                    "-m",
                    "comment",
                    "--comment",
                    &comment,
                ]);
                let output = iptables_command(&self.iptables_cmd)
                    .args(&args)
                    .output()
                    .context("Failed to add iptables DNAT rule")?;
                if !output.status.success() {
                    let stderr = String::from_utf8_lossy(&output.stderr);
                    error!("Failed to add DNAT rule for {}: {}", endpoint_ip, stderr);
                } else {
                    debug!("Added DNAT rule: {} -> {}", service_ip, dnat_target);
                }
            }
        }

        Ok(())
    }

    /// Add rules for a NodePort service.
    ///
    /// Supports session affinity using the same xt_recent approach as ClusterIP rules.
    /// Each endpoint gets a per-endpoint chain (KUBE-NP-SEP-*) with recent-set + DNAT.
    pub fn add_nodeport_rules(
        &self,
        node_port: u16,
        endpoints: &[(String, u16)],
        protocol: &str,
        session_affinity: bool,
        affinity_timeout: i32,
    ) -> Result<()> {
        if endpoints.is_empty() {
            debug!("No endpoints for NodePort {}, skipping rules", node_port);
            return Ok(());
        }

        debug!(
            "Adding NodePort rules for port {} ({}) with {} endpoints (affinity={})",
            node_port,
            protocol,
            endpoints.len(),
            session_affinity
        );

        let proto = protocol.to_lowercase();
        let n = endpoints.len();

        if session_affinity && self.recent_available {
            // Session affinity for NodePort with xt_recent module.
            // Combine --set + DNAT so --set only fires for matching packets.
            let timeout_str = affinity_timeout.to_string();
            for (idx, (endpoint_ip, endpoint_port)) in endpoints.iter().enumerate() {
                let sep_chain = format!("KUBE-NP-SEP-{}-{}", node_port, idx);
                let recent_name = format!("NP-AFFINITY-{}-{}", node_port, idx);
                let dnat_target = format!("{}:{}", endpoint_ip, endpoint_port);

                // Create per-endpoint chain
                self.run_iptables_logged(
                    &["-t", "nat", "-N", &sep_chain],
                    &format!("create NP SEP chain {}", sep_chain),
                );
                self.track_sep_chain(&sep_chain);

                // Single rule: recent --set + DNAT
                self.run_iptables_logged(
                    &[
                        "-t",
                        "nat",
                        "-A",
                        &sep_chain,
                        "-p",
                        &proto,
                        "-m",
                        "recent",
                        "--name",
                        &recent_name,
                        "--set",
                        "-j",
                        "DNAT",
                        "--to-destination",
                        &dnat_target,
                    ],
                    &format!("NP SEP {} recent-set + DNAT -> {}", sep_chain, dnat_target),
                );

                // Recent check in main nodeports chain
                let node_port_str = node_port.to_string();
                self.run_iptables_logged(
                    &[
                        "-t",
                        "nat",
                        "-A",
                        &self.nodeports_chain,
                        "-p",
                        &proto,
                        "--dport",
                        &node_port_str,
                        "-m",
                        "recent",
                        "--name",
                        &recent_name,
                        "--rcheck",
                        "--seconds",
                        &timeout_str,
                        "--reap",
                        "-j",
                        &sep_chain,
                    ],
                    &format!("NP affinity recent check for {}", sep_chain),
                );
            }

            // Probability-based fallback for new connections
            let node_port_str = node_port.to_string();
            for (idx, _) in endpoints.iter().enumerate() {
                let is_last = idx == n - 1;
                let sep_chain = format!("KUBE-NP-SEP-{}-{}", node_port, idx);
                let mut args = vec![
                    "-t",
                    "nat",
                    "-A",
                    &self.nodeports_chain,
                    "-p",
                    &proto,
                    "--dport",
                    &node_port_str,
                ];
                let prob_str;
                if !is_last {
                    let prob = 1.0 / (n - idx) as f64;
                    prob_str = format!("{:.10}", prob);
                    args.extend_from_slice(&[
                        "-m",
                        "statistic",
                        "--mode",
                        "random",
                        "--probability",
                        &prob_str,
                    ]);
                }
                args.extend_from_slice(&["-j", &sep_chain]);
                self.run_iptables_logged(
                    &args,
                    &format!("NP affinity probability fallback for {}", sep_chain),
                );
            }
        } else {
            // No session affinity or single endpoint — direct DNAT rules
            for (idx, (endpoint_ip, endpoint_port)) in endpoints.iter().enumerate() {
                let is_last = idx == n - 1;

                let node_port_str = node_port.to_string();
                let mut args = vec![
                    "-t",
                    "nat",
                    "-A",
                    &self.nodeports_chain,
                    "-p",
                    &proto,
                    "--dport",
                    &node_port_str,
                ];

                // Kubernetes probability: 1/(N-idx)
                let prob_str;
                if !is_last {
                    let prob = 1.0 / (n - idx) as f64;
                    prob_str = format!("{:.10}", prob);
                    args.extend_from_slice(&[
                        "-m",
                        "statistic",
                        "--mode",
                        "random",
                        "--probability",
                        &prob_str,
                    ]);
                }

                // Add DNAT to endpoint
                let dnat_target = format!("{}:{}", endpoint_ip, endpoint_port);
                let comment = format!("kubernetes-rs nodeport {}", node_port);
                args.extend_from_slice(&[
                    "-j",
                    "DNAT",
                    "--to-destination",
                    &dnat_target,
                    "-m",
                    "comment",
                    "--comment",
                    &comment,
                ]);

                let output = iptables_command(&self.iptables_cmd)
                    .args(&args)
                    .output()
                    .context("Failed to add iptables DNAT rule for NodePort")?;

                if !output.status.success() {
                    let stderr = String::from_utf8_lossy(&output.stderr);
                    error!(
                        "Failed to add NodePort DNAT rule for {}: {}",
                        endpoint_ip, stderr
                    );
                } else {
                    debug!("Added NodePort DNAT rule: {} -> {}", node_port, dnat_target);
                }
            }
        }

        Ok(())
    }

    /// `iptables.CleanupLeftovers` (pkg/proxy/iptables/proxier.go:406-412): tear
    /// down the rules of every IP family the host supports
    /// (`utiliptables.NewBestEffort`, pkg/util/iptables/iptables.go:268 skips a
    /// family whose iptables is not `Present()`, `:756-761`) and report whether
    /// any family hit an error (`encounteredError`). Backs
    /// `kube-proxy --cleanup` (`platformCleanup`,
    /// cmd/kube-proxy/app/server_linux.go:427-445).
    pub fn cleanup_leftovers() -> bool {
        let mut encountered_error = false;
        for family in [IpFamily::V4, IpFamily::V6] {
            let mgr = Self::new_for_family(family);
            // `Present()`: `ChainExists(nat, POSTROUTING)`; failure means the
            // family is unsupported here, which is not an error.
            let present = iptables_command(&mgr.iptables_cmd)
                .args(["-t", "nat", "-S", "POSTROUTING"])
                .output()
                .map(|o| o.status.success())
                .unwrap_or(false);
            if !present {
                info!("{family:?} iptables not present, skipping cleanup");
                continue;
            }
            if let Err(e) = mgr.cleanup() {
                error!("Error cleaning up {family:?} iptables rules: {e}");
                encountered_error = true;
            }
        }
        encountered_error
    }

    fn restore_command(&self) -> Result<(Command, Option<IptablesLocks>)> {
        crate::iptables_wait::restore_command(
            &self.iptables_cmd,
            &self.restore_cmd,
            (&self.lock_paths.0, &self.lock_paths.1),
        )
    }

    /// `iptables-save -t <table>` next to the detected restore binary
    /// (`runner.SaveInto`, pkg/util/iptables/iptables.go:369).
    fn save_table(&self, table: &str) -> Result<String> {
        let save = sibling_binary_name(&self.restore_cmd, "restore", "save");
        let out = Command::new(&save)
            .args(["-t", table])
            .output()
            .with_context(|| format!("failed to run {save}"))?;
        if !out.status.success() {
            anyhow::bail!(
                "{save} -t {table}: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            );
        }
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    }

    /// `runner.Restore(table, data, NoFlushTables, RestoreCounters)`
    /// (pkg/util/iptables/iptables.go:394-398, `restoreInternal` `--noflush`
    /// `--counters`).
    fn restore_table(&self, table: &str, data: &str) -> Result<()> {
        let (mut command, _locks) = self.restore_command()?;
        let mut child = command
            .args(["-T", table, "--noflush", "--counters"])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .context("failed to spawn iptables-restore")?;
        write_stdin(&mut child, data).context("failed to write to iptables-restore stdin")?;
        let out = child
            .wait_with_output()
            .context("failed to wait for iptables-restore")?;
        if !out.status.success() {
            anyhow::bail!(
                "iptables-restore -T {table}: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            );
        }
        Ok(())
    }

    /// `cleanupLeftoversForFamily` (pkg/proxy/iptables/proxier.go:414-498):
    /// unlink our chains, flush+delete the `nat` and `filter` chains found by
    /// `iptables-save` (known names plus every service/endpoint chain), then
    /// drop the `mangle` canary chain. Like upstream every step runs even when
    /// an earlier one failed; the errors are collected and returned together
    /// (`encounteredError`).
    pub fn cleanup(&self) -> Result<()> {
        info!("Cleaning up kube-proxy iptables rules");
        let mut errors: Vec<String> = Vec::new();

        // "Unlink our chains": `iptablesJumpChains` + `iptablesCleanupOnlyChains`
        // (proxier.go:379-387, :401), plus the jumps this proxier installs.
        // Each is removed by listing the source chain (`-S`) and deleting the
        // printed rule, so the original match arguments and comment are used
        // (`ipt.DeleteRule(table, src, args...)`, proxier.go:417-428).
        let external_chain = self.external_services_chain();
        let jumps: Vec<(&str, &str, String)> = vec![
            ("filter", "INPUT", external_chain.clone()),
            ("filter", "FORWARD", external_chain.clone()),
            ("filter", "INPUT", self.nodeports_chain.clone()),
            ("filter", "FORWARD", self.services_chain.clone()),
            ("filter", "OUTPUT", self.services_chain.clone()),
            ("filter", "FORWARD", "KUBE-FORWARD".into()),
            // kubernetes-rs only: an older version also jumped from OUTPUT,
            // which would keep the chain from being deleted below.
            ("filter", "OUTPUT", "KUBE-FORWARD".into()),
            ("nat", "OUTPUT", self.services_chain.clone()),
            ("nat", "PREROUTING", self.services_chain.clone()),
            ("nat", "OUTPUT", self.nodeports_chain.clone()),
            ("nat", "PREROUTING", self.nodeports_chain.clone()),
            ("nat", "OUTPUT", self.hostports_chain.clone()),
            ("nat", "PREROUTING", self.hostports_chain.clone()),
            ("nat", "POSTROUTING", POSTROUTING_CHAIN.into()),
            // kubernetes-rs only, not an upstream parity item: node_net.rs
            // `sync_masq_chain` hooks `KUBERNETES_RS-MASQ` from POSTROUTING.
            ("nat", "POSTROUTING", crate::node_net::MASQ_CHAIN.into()),
        ]
        .into_iter()
        .chain(
            UPSTREAM_JUMP_CHAINS
                .iter()
                .map(|(t, s, d)| (*t, *s, d.to_string())),
        )
        .collect();
        for (table, from, to) in &jumps {
            if let Err(e) = self.remove_all_jump_rules(table, from, to) {
                error!("Error removing pure-iptables proxy rule: {e}");
                errors.push(e.to_string());
            }
        }

        // kubernetes-rs only: the `POSTROUTING` rules older versions added
        // survive an upgrade, and are found by their comment.
        if let Err(e) = self.remove_rules("nat", "POSTROUTING", |rule| {
            crate::node_net::split_rule(rule)
                .windows(2)
                .any(|w| w[0] == "--comment" && LEGACY_MASQ_COMMENTS.contains(&w[1].as_str()))
        }) {
            error!("Error removing pure-iptables proxy rule: {e}");
            errors.push(e.to_string());
        }

        // Flush and remove all of our "-t nat" / "-t filter" chains
        // (proxier.go:430-492): save the table, find the chains, flush and
        // delete them in one restore.
        let nat_known: Vec<&str> = vec![
            &self.services_chain,
            &self.nodeports_chain,
            &self.hostports_chain,
            POSTROUTING_CHAIN,
            MARK_MASQ_CHAIN,
            KUBE_PROXY_CANARY_CHAIN,
            "KUBE-SERVICES",
            "KUBE-NODEPORTS",
            // kubernetes-rs only (node_net.rs `sync_masq_chain`); upstream has
            // no such chain, so this is not a parity item.
            crate::node_net::MASQ_CHAIN,
        ];
        let filter_known: Vec<&str> = vec![
            &self.services_chain,
            &external_chain,
            "KUBE-FORWARD",
            &self.nodeports_chain,
            "KUBE-PROXY-FIREWALL",
            KUBE_PROXY_CANARY_CHAIN,
            "KUBE-SERVICES",
            "KUBE-EXTERNAL-SERVICES",
            "KUBE-NODEPORTS",
        ];
        for (table, known, sweep_service_chains) in
            [("nat", &nat_known, true), ("filter", &filter_known, false)]
        {
            match self.save_table(table) {
                Err(e) => {
                    error!("Failed to execute iptables-save for table {table}: {e}");
                    errors.push(e.to_string());
                }
                Ok(save) => {
                    let existing = get_chains_from_table(&save);
                    if let Some(data) =
                        teardown_restore_data(table, &existing, known, sweep_service_chains)
                    {
                        if let Err(e) = self.restore_table(table, &data) {
                            error!("Failed to execute iptables-restore for table {table}: {e}");
                            errors.push(e.to_string());
                        }
                    }
                }
            }
        }

        // Remove our "-t mangle" canary chain; ignore errors since it may not
        // exist (proxier.go:494-495).
        let _ = iptables_command(&self.iptables_cmd)
            .args(["-t", "mangle", "-X", KUBE_PROXY_CANARY_CHAIN])
            .output();

        if errors.is_empty() {
            info!("Kube-proxy iptables cleanup complete");
            Ok(())
        } else {
            anyhow::bail!("{}", errors.join("; "))
        }
    }

    /// `ensure_jump_rule` with extra match arguments (a destination match).
    fn ensure_jump_rule_with_match(
        &self,
        table: &str,
        from_chain: &str,
        to_chain: &str,
        comment: &str,
        matches: &[String],
    ) -> Result<()> {
        let mut spec: Vec<String> = matches.to_vec();
        spec.extend(
            ["-j", to_chain, "-m", "comment", "--comment", comment]
                .iter()
                .map(|x| x.to_string()),
        );
        let check = iptables_command(&self.iptables_cmd)
            .args(["-t", table, "-C", from_chain])
            .args(&spec)
            .output();
        if matches!(check, Ok(ref o) if o.status.success()) {
            return Ok(());
        }
        let out = iptables_command(&self.iptables_cmd)
            .args(["-t", table, "-I", from_chain, "1"])
            .args(&spec)
            .output()
            .context("failed to run iptables -I")?;
        if !out.status.success() {
            anyhow::bail!(
                "failed to add jump rule {from_chain} -> {to_chain}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        }
        Ok(())
    }

    /// Delete every `-j to_chain` rule in `from_chain`, whatever its match
    /// arguments (`iptables -S` then `-D` by the printed spec).
    fn remove_all_jump_rules(&self, table: &str, from_chain: &str, to_chain: &str) -> Result<()> {
        self.remove_jump_rules_unless(table, from_chain, to_chain, |_| false)
    }

    /// [`Self::remove_all_jump_rules`], sparing the rules `keep` accepts.
    fn remove_jump_rules_unless(
        &self,
        table: &str,
        from_chain: &str,
        to_chain: &str,
        keep: impl Fn(&[String]) -> bool,
    ) -> Result<()> {
        self.remove_rules(table, from_chain, |rule| {
            jumps_to(rule, to_chain) && !keep(&crate::node_net::split_rule(rule))
        })
    }

    /// Delete the rules of `from_chain` that `matches` accepts.
    fn remove_rules(
        &self,
        table: &str,
        from_chain: &str,
        matches: impl Fn(&str) -> bool,
    ) -> Result<()> {
        let out = iptables_command(&self.iptables_cmd)
            .args(["-t", table, "-S", from_chain])
            .output()
            .context("failed to run iptables")?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr);
            if is_not_found_error(&stderr) {
                return Ok(());
            }
            anyhow::bail!("listing {from_chain} in {table}: {}", stderr.trim());
        }
        for line in String::from_utf8_lossy(&out.stdout).lines() {
            if !line.starts_with("-A ") || !matches(line) {
                continue;
            }
            let spec = crate::node_net::split_rule(&line.replacen("-A ", "-D ", 1));
            let del = iptables_command(&self.iptables_cmd)
                .args(["-t", table])
                .args(&spec)
                .output()
                .context("failed to run iptables")?;
            let stderr = String::from_utf8_lossy(&del.stderr);
            if !del.status.success() && !is_not_found_error(&stderr) {
                anyhow::bail!("deleting rule `{line}`: {}", stderr.trim());
            }
        }
        Ok(())
    }

    /// Build all NAT rules for iptables-restore format.
    /// Returns the rules as a string ready for `iptables-restore --noflush`.
    /// K8s builds all rules in memory then applies atomically.
    /// See: pkg/proxy/iptables/proxier.go:1495
    ///
    /// Render the `nat` and `filter` restore inputs for the given service and
    /// endpoint maps: `syncProxyRules` (proxier.go:894-1347), see
    /// [`crate::proxier_rules`]. Returns `(nat, filter)`.
    pub fn build_proxier_rules(
        &self,
        svc_port_map: &crate::service_map::ServicePortMap,
        endpoints_map: &crate::endpointslice_cache::EndpointsMap,
        topology_labels: &std::collections::BTreeMap<String, String>,
        node_name: &str,
    ) -> (String, String) {
        let (nat, filter, _) = self.build_proxier_rules_with_stats(
            svc_port_map,
            endpoints_map,
            topology_labels,
            node_name,
        );
        (nat, filter)
    }

    /// [`Self::build_proxier_rules`] plus the counts upstream publishes as
    /// metrics (`serviceNoLocalEndpointsTotal*`, proxier.go:1519-1520).
    pub fn build_proxier_rules_with_stats(
        &self,
        svc_port_map: &crate::service_map::ServicePortMap,
        endpoints_map: &crate::endpointslice_cache::EndpointsMap,
        topology_labels: &std::collections::BTreeMap<String, String>,
        node_name: &str,
    ) -> (String, String, crate::proxier_rules::NoLocalEndpoints) {
        let r = self.build_restore_input(
            svc_port_map,
            endpoints_map,
            topology_labels,
            node_name,
            None,
        );
        (r.nat, r.filter, r.no_local)
    }

    /// The restore input of a sync; with `updated_services` a partial one
    /// (proxier.go:1119-1127).
    pub(crate) fn build_restore_input(
        &self,
        svc_port_map: &crate::service_map::ServicePortMap,
        endpoints_map: &crate::endpointslice_cache::EndpointsMap,
        topology_labels: &std::collections::BTreeMap<String, String>,
        node_name: &str,
        updated_services: Option<
            &std::collections::BTreeSet<crate::endpointslice_cache::NamespacedName>,
        >,
    ) -> RestoreInput {
        let external_chain = self.external_services_chain();
        let firewall_chain = self.firewall_chain();
        let input = crate::proxier_rules::RenderInput {
            services_chain: &self.services_chain,
            external_services_chain: &external_chain,
            nodeports_chain: &self.nodeports_chain,
            firewall_chain: &firewall_chain,
            node_name,
            node_ip: self.node_ip,
            topology_labels,
            local_detector: &self.local_detector,
            masquerade_all: self.masquerade_all,
            recent_available: self.recent_available,
            large_cluster_mode: self.large_cluster_mode.load(Ordering::Relaxed),
            updated_services,
            localhost_nodeports_nfacct: self.localhost_nodeports()
                && self.ip_family == IpFamily::V4
                && self.has_nfacct_counter(crate::nfacct::LOCALHOST_NODEPORT_ACCEPTED_COUNTER),
        };
        let svc = crate::proxier_rules::render_service_rules(&input, svc_port_map, endpoints_map);

        // iptables-restore format: table header, chain definitions, rules, COMMIT
        let mut nat = String::from("*nat\n");
        nat.push_str(&format!(":{} - [0:0]\n", self.services_chain));
        nat.push_str(&format!(":{} - [0:0]\n", self.nodeports_chain));
        nat.push_str(&self.masquerade_chain_block());
        nat.push_str(&svc.nat_chains);
        nat.push_str(&svc.nat_rules);
        nat.push_str("COMMIT\n");

        let mut filter = String::from("*filter\n");
        for chain in [
            self.services_chain.as_str(),
            external_chain.as_str(),
            self.nodeports_chain.as_str(),
            firewall_chain.as_str(),
            "KUBE-FORWARD",
        ] {
            filter.push_str(&format!(":{chain} - [0:0]\n"));
        }
        filter.push_str(&svc.filter_rules);
        filter.push_str(&self.forward_chain_rules());
        filter.push_str("COMMIT\n");
        let stats = crate::proxier_rules::NoLocalEndpoints {
            internal: svc.no_local_endpoints_internal,
            external: svc.no_local_endpoints_external,
        };
        RestoreInput {
            nat,
            filter,
            no_local: stats,
            skipped_nat_chains: svc.skipped_nat_chains,
            skipped_nat_rules: svc.skipped_nat_rules,
        }
    }

    /// The Service and Endpoints maps for a list of Services and the flat
    /// `(ip, port name, port)` endpoint table, treating every endpoint as
    /// ready and remote. A test/fallback adapter: the sync loop builds the
    /// maps from EndpointSlices (`endpoints_map_from_slices`) instead.
    #[allow(clippy::type_complexity)]
    pub fn maps_from_flat(
        &self,
        services: &[kubernetes_rs_common::resources::Service],
        endpointslice_map: &std::collections::HashMap<String, Vec<(String, Option<String>, u16)>>,
    ) -> (
        crate::service_map::ServicePortMap,
        crate::endpointslice_cache::EndpointsMap,
    ) {
        use crate::endpointslice_cache::{EndpointInfo, NamespacedName, ServicePortName};
        let family = self.ip_family;
        let svc_map = crate::service_map::service_port_map_from_services(services, family);
        let mut ep_map = crate::endpointslice_cache::EndpointsMap::new();
        for service in services {
            if cluster_ip_for_family(service, family).is_none() {
                continue;
            }
            let namespace = service.metadata.namespace.clone().unwrap_or_default();
            for svc_port in &service.spec.ports {
                let eps = matching_endpoints(service, svc_port, family, endpointslice_map);
                if eps.is_empty() {
                    continue;
                }
                let key = ServicePortName {
                    namespaced_name: NamespacedName {
                        namespace: namespace.clone(),
                        name: service.metadata.name.clone(),
                    },
                    port: svc_port.name.clone().unwrap_or_default(),
                    protocol: svc_port.protocol.clone(),
                };
                ep_map.insert(
                    key,
                    eps.into_iter()
                        .map(|(ip, port)| EndpointInfo {
                            ip,
                            port,
                            is_local: false,
                            ready: true,
                            serving: true,
                            terminating: false,
                            zone_hints: Default::default(),
                            node_hints: Default::default(),
                        })
                        .collect(),
                );
            }
        }
        (svc_map, ep_map)
    }

    /// `nat` table of [`Self::build_proxier_rules`] over the flat endpoint
    /// table of [`Self::maps_from_flat`].
    #[allow(clippy::type_complexity)]
    pub async fn build_nat_rules(
        &self,
        services: &[kubernetes_rs_common::resources::Service],
        endpointslice_map: &std::collections::HashMap<String, Vec<(String, Option<String>, u16)>>,
        node_name: &str,
    ) -> String {
        let (svc_map, ep_map) = self.maps_from_flat(services, endpointslice_map);
        self.build_proxier_rules(&svc_map, &ep_map, &Default::default(), node_name)
            .0
    }

    /// `filter` table of [`Self::build_proxier_rules`] over the flat endpoint
    /// table of [`Self::maps_from_flat`].
    #[allow(clippy::type_complexity)]
    pub fn build_filter_rules(
        &self,
        services: &[kubernetes_rs_common::resources::Service],
        endpointslice_map: &std::collections::HashMap<String, Vec<(String, Option<String>, u16)>>,
    ) -> String {
        let (svc_map, ep_map) = self.maps_from_flat(services, endpointslice_map);
        self.build_proxier_rules(&svc_map, &ep_map, &Default::default(), "")
            .1
    }

    /// `kubeProxyFirewallChain` (iptables/proxier.go:63), under this
    /// manager's chain prefix.
    fn firewall_chain(&self) -> String {
        match self.services_chain.strip_suffix("-SERVICES") {
            Some(prefix) => format!("{prefix}-PROXY-FIREWALL"),
            None => format!("{}-PROXY-FIREWALL", self.services_chain),
        }
    }

    /// `kubeExternalServicesChain` = `KUBE-EXTERNAL-SERVICES`
    /// (pkg/proxy/iptables/proxier.go:59). Always the upstream name, never
    /// derived from this manager's prefix: `KUBERNETES_RS-EXTERNAL-SERVICES`
    /// is 31 characters and xtables rejects chain names over 28
    /// ("Invalid target name ... (28 chars max)").
    fn external_services_chain(&self) -> String {
        KUBE_EXTERNAL_SERVICES_CHAIN.to_string()
    }

    /// Atomically apply the `filter` rules of [`Self::build_filter_rules`]
    /// with `iptables-restore --noflush` (`RestoreAll`, proxier.go:1495).
    pub fn apply_filter_rules_atomic(&self, rules: &str) -> Result<()> {
        self.restore_noflush(rules)
    }

    /// The `KUBE-FORWARD` rules of `syncProxyRules` (proxier.go:1429-1469).
    fn forward_chain_rules(&self) -> String {
        let mut rules = String::new();
        if !self.conntrack_tcp_liberal {
            rules.push_str("-A KUBE-FORWARD -m conntrack --ctstate INVALID");
            let counter = crate::nfacct::CT_STATE_INVALID_DROPPED_COUNTER;
            if self.has_nfacct_counter(counter) {
                rules.push_str(&format!(" -m nfacct --nfacct-name {counter}"));
            }
            rules.push_str(" -j DROP\n");
        }
        let mark = &self.masquerade_mark;
        rules.push_str(&format!(
            "-A KUBE-FORWARD -m comment --comment \"kubernetes forwarding rules\" -m mark --mark {mark}/{mark} -j ACCEPT\n"
        ));
        rules.push_str(
            "-A KUBE-FORWARD -m comment --comment \"kubernetes forwarding conntrack rule\" -m conntrack --ctstate RELATED,ESTABLISHED -j ACCEPT\n",
        );
        rules
    }

    /// The `KUBE-MARK-MASQ` and `KUBE-POSTROUTING` chains and their rules.
    fn masquerade_chain_block(&self) -> String {
        let mut rules = String::new();
        rules.push_str(&format!(":{} - [0:0]\n", MARK_MASQ_CHAIN));
        rules.push_str(&format!(":{} - [0:0]\n", POSTROUTING_CHAIN));

        // KUBE-MARK-MASQ sets the mark; KUBE-POSTROUTING (hooked into
        // POSTROUTING by ensure_top_level_rules()) turns it into a MASQUERADE and clears it
        // so a packet re-traversing the stack isn't masqueraded twice.
        // K8s ref: pkg/proxy/iptables/proxier.go — the kubePostroutingChain /
        // kubeMarkMasqChain rule block.
        rules.push_str(&format!(
            "-A {} -j MARK --or-mark {}\n",
            MARK_MASQ_CHAIN, self.masquerade_mark
        ));
        rules.push_str(&format!(
            "-A {} -m mark ! --mark {}/{} -j RETURN\n",
            POSTROUTING_CHAIN, self.masquerade_mark, self.masquerade_mark
        ));
        rules.push_str(&format!(
            "-A {} -j MARK --xor-mark {}\n",
            POSTROUTING_CHAIN, self.masquerade_mark
        ));
        rules.push_str(&format!(
            "-A {} -m comment --comment \"kubernetes service traffic requiring SNAT\" -j MASQUERADE\n",
            POSTROUTING_CHAIN
        ));

        rules
    }

    /// Pipe `rules` into `iptables-restore --noflush`.
    fn restore_noflush(&self, rules: &str) -> Result<()> {
        // Without the wait flag or the locks, a restore aborts whenever the
        // kubelet or CNI holds the xtables lock, and ClusterIP traffic is
        // refused while the rules are rebuilt non-atomically.
        let (mut command, _locks) = self.restore_command()?;
        let mut child = command
            .args(["--noflush"])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .context("Failed to spawn iptables-restore")?;

        write_stdin(&mut child, rules).context("Failed to write to iptables-restore stdin")?;

        let output = child
            .wait_with_output()
            .context("Failed to wait for iptables-restore")?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            error!("iptables-restore failed: {}", stderr);
            return Err(anyhow::anyhow!("iptables-restore failed: {}", stderr));
        }

        debug!("iptables-restore applied successfully");
        Ok(())
    }

    /// proxier.go:1560-1580 (`existingNATChains` vs `activeNATChains`): after a
    /// successful restore, delete service chains (`isServiceChainName`) that exist in
    /// the nat table but were not declared in the rules just applied.
    fn delete_stale_service_chains(&self, applied: &str) {
        let Ok(out) = iptables_command(&self.iptables_cmd)
            .args(["-t", "nat", "-S"])
            .output()
        else {
            return;
        };
        // Only a successful listing counts as a cleanup (proxier.go:1381).
        if !out.status.success() {
            return;
        }
        *self.last_cleanup.lock().unwrap() = Some(Instant::now());
        for line in String::from_utf8_lossy(&out.stdout).lines() {
            let Some(chain) = line.strip_prefix("-N ") else {
                continue;
            };
            if !crate::proxier_rules::is_service_chain_name(chain) {
                continue;
            }
            if applied.contains(&format!(":{chain} ")) {
                continue;
            }
            let _ = iptables_command(&self.iptables_cmd)
                .args(["-t", "nat", "-F", chain])
                .output();
            let _ = iptables_command(&self.iptables_cmd)
                .args(["-t", "nat", "-X", chain])
                .output();
            debug!("Deleted stale chain {}", chain);
        }
    }

    /// `RestoreAll` of the `filter` and `nat` tables in ONE `iptables-restore`
    /// (pkg/proxy/iptables/proxier.go:1478-1505): the filter table first, then
    /// nat, in a single input. Two separate restores let a nat success followed
    /// by a filter failure leave a new `KUBE-FW-*` chain without its
    /// `KUBE-PROXY-FIREWALL` DROP rule, i.e. a `loadBalancerSourceRanges`
    /// policy that admits traffic it should reject. Each table is still
    /// committed on its own by iptables-restore, so as upstream this narrows
    /// the window rather than making the two tables atomic together.
    pub fn apply_all_rules_atomic(&self, nat_rules: &str, filter_rules: &str) -> Result<()> {
        self.apply_restore_input(nat_rules, filter_rules, "")
    }

    /// [`Self::apply_all_rules_atomic`] for a partial sync:
    /// `skipped_nat_chains` are not restored but stay active
    /// (`activeNATChains`, proxier.go:1360-1376).
    pub(crate) fn apply_restore_input(
        &self,
        nat_rules: &str,
        filter_rules: &str,
        skipped_nat_chains: &str,
    ) -> Result<()> {
        debug!(
            "Applying {} bytes of NAT and {} bytes of filter rules via one iptables-restore",
            nat_rules.len(),
            filter_rules.len()
        );
        let old_sep_chains = {
            let mut guard = self.sep_chains.lock().unwrap();
            std::mem::take(&mut *guard)
        };
        if let Err(e) = self.restore_noflush(&combine_restore_input(filter_rules, nat_rules)) {
            // The old chains are still referenced by the live rules: keep
            // them for the next successful restore.
            self.sep_chains.lock().unwrap().extend(old_sep_chains);
            return Err(e);
        }
        if skipped_nat_chains.is_empty() {
            self.cleanup_after_nat_restore(&old_sep_chains, nat_rules);
        } else {
            let active = [nat_rules, skipped_nat_chains].concat();
            self.cleanup_after_nat_restore(&old_sep_chains, &active);
        }
        Ok(())
    }

    /// Delete the SEP and service chains the just-restored nat rules no longer
    /// reference (they are unreferenced only after a successful restore).
    fn cleanup_after_nat_restore(&self, old_sep_chains: &[String], nat_rules: &str) {
        if !self.stale_chain_cleanup_due() {
            // Still unreferenced next time: keep them for that cleanup.
            self.sep_chains
                .lock()
                .unwrap()
                .extend_from_slice(old_sep_chains);
            return;
        }
        for chain in old_sep_chains {
            // Endpoint chain names are stable, so a tracked chain may be live.
            if nat_rules.contains(&format!(":{chain} ")) {
                continue;
            }
            let _ = iptables_command(&self.iptables_cmd)
                .args(["-t", "nat", "-F", chain.as_str()])
                .output();
            let _ = iptables_command(&self.iptables_cmd)
                .args(["-t", "nat", "-X", chain.as_str()])
                .output();
        }
        self.delete_stale_service_chains(nat_rules);
    }

    /// "Delete chains no longer in use" (iptables/proxier.go:1360-1364):
    /// `iptables-save` is slow with many rules, so large clusters look for
    /// stale chains once per `syncPeriod` rather than on every sync.
    fn stale_chain_cleanup_due(&self) -> bool {
        !self.large_cluster_mode.load(Ordering::Relaxed)
            || self
                .last_cleanup
                .lock()
                .unwrap()
                .is_none_or(|at| at.elapsed() > self.sync_period)
    }

    /// Atomically apply NAT rules using iptables-restore --noflush.
    /// This replaces our chain rules without any gap.
    pub fn apply_nat_rules_atomic(&self, rules: &str) -> Result<()> {
        debug!(
            "Applying {} bytes of NAT rules via iptables-restore",
            rules.len()
        );

        // DO NOT flush chains before iptables-restore.
        // iptables-restore --noflush with ":CHAIN - [0:0]" atomically
        // resets chain counters and replaces rules within the restore
        // transaction. Manual flush + restore creates a gap where
        // no rules exist (the original kube-proxy bug).
        //
        // Clean up old SEP chains AFTER restore (they're no longer referenced).
        let old_sep_chains = {
            let mut guard = self.sep_chains.lock().unwrap();
            std::mem::take(&mut *guard)
        };

        self.restore_noflush(rules)?;

        // Clean up old SEP chains AFTER successful restore.
        // These chains are no longer referenced by the new rules.
        self.cleanup_after_nat_restore(&old_sep_chains, rules);

        Ok(())
    }
}

impl Drop for IptablesManager {
    fn drop(&mut self) {
        // Best effort cleanup
        let _ = self.cleanup();
    }
}

/// `getLocalDetectors` (cmd/kube-proxy/app/server_linux.go:383): the local
/// traffic detectors `(IPv4, IPv6)` for the configured `--detect-local-mode`.
/// `cluster_cidrs` are `DetectLocal.ClusterCIDRs`, `node_pod_cidrs` the node's
/// `spec.podCIDRs`. The first CIDR of each family wins (`MapCIDRsByIPFamily`).
pub fn get_local_detectors(
    mode: &str,
    cluster_cidrs: &[String],
    node_pod_cidrs: &[String],
    bridge_interface: &str,
    interface_name_prefix: &str,
) -> (
    crate::localdetector::DetectLocal,
    crate::localdetector::DetectLocal,
) {
    use crate::config::{
        LOCAL_MODE_BRIDGE_INTERFACE, LOCAL_MODE_CLUSTER_CIDR, LOCAL_MODE_INTERFACE_NAME_PREFIX,
        LOCAL_MODE_NODE_CIDR,
    };
    use crate::localdetector::*;
    let by_cidr = |cidrs: &[String]| {
        let (mut v4, mut v6) = (new_no_op_local_detector(), new_no_op_local_detector());
        let (mut seen4, mut seen6) = (false, false);
        for c in cidrs {
            let Some(net) = crate::service_map::parse_cidr_sloppy(c) else {
                continue;
            };
            // NewDetectLocalByCIDR keeps the configured string verbatim.
            let text = c.as_str();
            match net.addr {
                std::net::IpAddr::V4(_) if !seen4 => {
                    seen4 = true;
                    v4 = new_detect_local_by_cidr(text);
                }
                std::net::IpAddr::V6(_) if !seen6 => {
                    seen6 = true;
                    v6 = new_detect_local_by_cidr(text);
                }
                _ => {}
            }
        }
        (v4, v6)
    };
    match mode {
        LOCAL_MODE_CLUSTER_CIDR => by_cidr(cluster_cidrs),
        LOCAL_MODE_NODE_CIDR => by_cidr(node_pod_cidrs),
        LOCAL_MODE_BRIDGE_INTERFACE => {
            let d = new_detect_local_by_bridge_interface(bridge_interface);
            (d.clone(), d)
        }
        LOCAL_MODE_INTERFACE_NAME_PREFIX => {
            let d = new_detect_local_by_interface_name_prefix(interface_name_prefix);
            (d.clone(), d)
        }
        _ => (new_no_op_local_detector(), new_no_op_local_detector()),
    }
}

/// Interpret the result of `iptables -N` the way `EnsureChain` does
/// (iptables.go:279-288): success or exit status 1 is fine, the rest is an error.
fn ensure_chain_status(chain: &str, output: &std::process::Output) -> Result<()> {
    if output.status.success() || output.status.code() == Some(1) {
        return Ok(());
    }
    anyhow::bail!(
        "error creating chain {chain:?}: {}: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    )
}

/// The iptables runner operations `Monitor` uses (pkg/util/iptables/iptables.go
/// `EnsureChain`, `ChainExists`, `DeleteChain`).
impl crate::canary::CanaryChains for IptablesManager {
    fn ensure_chain(&self, table: &str, chain: &str) -> Result<()> {
        IptablesManager::ensure_chain(self, table, chain)
    }

    fn chain_exists(&self, table: &str, chain: &str) -> Result<bool> {
        // opListChain `-S` (iptables.go:605-620).
        let out = iptables_command(&self.iptables_cmd)
            .args(["-t", table, "-S", chain])
            .output()
            .context("Failed to list iptables chain")?;
        if out.status.success() {
            return Ok(true);
        }
        let stderr = String::from_utf8_lossy(&out.stderr);
        // iptables.go:641-655: any failure is an error, including exit status 4
        // (the monitor's isResourceError never matches it, see canary.rs).
        // "No chain/target/match" is the ordinary absent case.
        if out.status.code() == Some(1) && stderr.contains("No chain/target/match") {
            return Ok(false);
        }
        anyhow::bail!("error listing chain {chain:?} in table {table:?}: {stderr}")
    }

    fn delete_chain(&self, table: &str, chain: &str) -> Result<()> {
        let out = iptables_command(&self.iptables_cmd)
            .args(["-t", table, "-X", chain])
            .output()
            .context("Failed to delete iptables chain")?;
        if !out.status.success() {
            anyhow::bail!(
                "error deleting chain {chain:?}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        }
        Ok(())
    }
}

/// `utiliptables.IsNotFoundError` (pkg/util/iptables/iptables.go:763-798,
/// `iptablesNotFoundStrings`): the "rule/chain does not exist" messages
/// iptables prints for a missing target.
fn is_not_found_error(stderr: &str) -> bool {
    [
        "No chain/target/match by that name",
        "No such file or directory",
        "does a matching rule exist",
        "does not exist",
    ]
    .iter()
    .any(|m| stderr.contains(m))
}

/// The two rendered tables of one sync.
pub(crate) struct RestoreInput {
    pub nat: String,
    pub filter: String,
    pub no_local: crate::proxier_rules::NoLocalEndpoints,
    /// `skippedNatChains` of a partial sync.
    pub skipped_nat_chains: String,
    /// `skippedNatRules.Lines()`.
    pub skipped_nat_rules: usize,
}

/// `kubeProxyCanaryChain` (pkg/proxy/iptables/proxier.go).
const KUBE_PROXY_CANARY_CHAIN: &str = "KUBE-PROXY-CANARY";

/// The single `iptables-restore` input of `syncProxyRules`: the `*filter`
/// block, then the `*nat` block (proxier.go:1478-1487).
pub(crate) fn combine_restore_input(filter_rules: &str, nat_rules: &str) -> String {
    let mut out = String::with_capacity(filter_rules.len() + nat_rules.len());
    out.push_str(filter_rules);
    out.push_str(nat_rules);
    out
}

/// Jumps upstream's `iptablesJumpChains` installs (proxier.go:379-387), as
/// `(table, source chain, destination chain)`.
const UPSTREAM_JUMP_CHAINS: &[(&str, &str, &str)] = &[
    ("filter", "INPUT", "KUBE-EXTERNAL-SERVICES"),
    ("filter", "FORWARD", "KUBE-EXTERNAL-SERVICES"),
    ("filter", "INPUT", "KUBE-NODEPORTS"),
    ("filter", "FORWARD", "KUBE-SERVICES"),
    ("filter", "OUTPUT", "KUBE-SERVICES"),
    ("filter", "FORWARD", "KUBE-FORWARD"),
    ("filter", "INPUT", "KUBE-PROXY-FIREWALL"),
    ("filter", "OUTPUT", "KUBE-PROXY-FIREWALL"),
    ("filter", "FORWARD", "KUBE-PROXY-FIREWALL"),
    ("nat", "OUTPUT", "KUBE-SERVICES"),
    ("nat", "PREROUTING", "KUBE-SERVICES"),
    ("nat", "POSTROUTING", "KUBE-POSTROUTING"),
];

/// `isServiceChainName` (proxier.go:693-705): the per-service and
/// per-endpoint chains (`KUBE-SVC-`, `KUBE-SVL-`, `KUBE-SEP-`, `KUBE-FW-`,
/// `KUBE-EXT-`). `KUBE-NP-SEP-` is this proxier's older endpoint-chain name.
fn is_service_chain_name(chain: &str) -> bool {
    [
        "KUBE-SVC-",
        "KUBE-SVL-",
        "KUBE-SEP-",
        "KUBE-FW-",
        "KUBE-EXT-",
        "KUBE-NP-SEP-",
    ]
    .iter()
    .any(|p| chain.starts_with(p))
}

/// `utiliptables.GetChainsFromTable` (pkg/util/iptables/save_restore.go:37-57):
/// the chains declared (`:CHAIN POLICY [pkts:bytes]`) in one table's
/// `iptables-save` output.
fn get_chains_from_table(save: &str) -> std::collections::BTreeSet<String> {
    save.lines()
        .filter_map(|l| l.strip_prefix(':'))
        .filter_map(|l| l.split(' ').next())
        .filter(|c| !c.is_empty())
        .map(str::to_string)
        .collect()
}

/// The `iptables-restore` input `cleanupLeftoversForFamily` builds for one
/// table (proxier.go:437-457, :474-486): a `:CHAIN - [0:0]` line (flush) for
/// every known chain that exists (and, for `nat`, every service chain), then a
/// `-X CHAIN` line (delete) for each, then `COMMIT`. `None` when nothing
/// needs removing.
fn teardown_restore_data(
    table: &str,
    existing: &std::collections::BTreeSet<String>,
    known: &[&str],
    sweep_service_chains: bool,
) -> Option<String> {
    let mut doomed: Vec<&str> = known
        .iter()
        .copied()
        .filter(|c| existing.contains(*c))
        .collect();
    if sweep_service_chains {
        doomed.extend(
            existing
                .iter()
                .map(String::as_str)
                .filter(|c| is_service_chain_name(c)),
        );
    }
    doomed.sort_unstable();
    doomed.dedup();
    if doomed.is_empty() {
        return None;
    }
    let mut out = format!("*{table}\n");
    for c in &doomed {
        out.push_str(&format!(":{c} - [0:0]\n"));
    }
    for c in &doomed {
        out.push_str(&format!("-X {c}\n"));
    }
    out.push_str("COMMIT\n");
    Some(out)
}

/// Does an `iptables -S` rule line have `-j <chain>` as its target? Quote
/// aware, so a comment containing "-j" is not mistaken for the target.
fn jumps_to(rule_line: &str, chain: &str) -> bool {
    let toks = crate::node_net::split_rule(rule_line);
    toks.iter()
        .rposition(|t| t == "-j")
        .and_then(|i| toks.get(i + 1))
        .is_some_and(|t| t == chain)
}

/// The destination match of a node port jump, as given to iptables or as
/// printed back by `iptables -S` (which adds the full-length mask):
/// `(negated, -d address, --dst-type)`.
fn destination_key(rule: &[String]) -> (bool, Option<String>, Option<String>) {
    let after = |flag: &str| {
        let i = rule.iter().position(|t| t == flag)?;
        Some((i, rule.get(i + 1)?.clone()))
    };
    let d = after("-d");
    let negated = d
        .as_ref()
        .is_some_and(|(i, _)| *i > 0 && rule[i - 1] == "!");
    let address = d.map(|(_, a)| {
        let full = if a.contains(':') { "/128" } else { "/32" };
        a.strip_suffix(full).map_or(a.clone(), str::to_string)
    });
    (negated, address, after("--dst-type").map(|(_, t)| t))
}

/// `iptables-nft-restore` -> `iptables-nft-save`: swap `from` for `to` in the
/// file name only, keeping the directory.
fn sibling_binary_name(path: &str, from: &str, to: &str) -> String {
    let p = std::path::Path::new(path);
    let Some(name) = p.file_name().and_then(|n| n.to_str()) else {
        return path.to_string();
    };
    let swapped = name.replacen(from, to, 1);
    match p.parent().filter(|d| !d.as_os_str().is_empty()) {
        Some(dir) => dir.join(swapped).to_string_lossy().into_owned(),
        None => swapped,
    }
}

#[cfg(test)]
mod tests {
    /// Go's `os/exec` ignores EPIPE from the stdin copy and lets the exit
    /// status decide (os/exec/exec_unix.go `skipStdinCopyError`), so a restore
    /// that exits without reading is judged by that status (#6645). The input
    /// is larger than a pipe buffer, so the write always breaks.
    #[test]
    fn restore_is_judged_by_its_exit_status_not_by_a_broken_stdin_pipe() {
        let data = "x".repeat(1 << 20);
        let ok = IptablesManager::for_testing(false).with_restore_command("true");
        ok.restore_noflush(&data).unwrap();
        ok.restore_table("nat", &data).unwrap();
        let failing = IptablesManager::for_testing(false).with_restore_command("false");
        let err = failing.restore_noflush(&data).unwrap_err().to_string();
        assert!(err.starts_with("iptables-restore failed"), "{err}");
        let err = failing.restore_table("nat", &data).unwrap_err().to_string();
        assert!(err.starts_with("iptables-restore -T nat"), "{err}");
    }

    #[test]
    fn ensure_sysctl_writes_only_when_value_differs() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("s");
        let ps = p.to_str().unwrap();
        // differs: written
        std::fs::write(&p, "0\n").unwrap();
        super::ensure_sysctl(ps, 1).unwrap();
        assert_eq!(std::fs::read_to_string(&p).unwrap(), "1");
        // already equal: untouched (the trailing newline survives)
        std::fs::write(&p, "1\n").unwrap();
        super::ensure_sysctl(ps, 1).unwrap();
        assert_eq!(std::fs::read_to_string(&p).unwrap(), "1\n");
        // unreadable counts as 0, and a failed write reports upstream's text
        let missing = dir.path().join("no/such");
        let err = super::ensure_sysctl(missing.to_str().unwrap(), 1).unwrap_err();
        assert!(err.to_string().starts_with("can't set sysctl "), "{err}");
        assert!(err.to_string().contains(" to 1: "), "{err}");
    }

    /// xtables `XT_EXTENSION_MAXNAMELEN - 1`: the longest chain/target name.
    const MAX_CHAIN_NAME_LEN: usize = 28;

    /// Regression: `KUBERNETES_RS-EXTERNAL-SERVICES` (31 chars) made kube-proxy
    /// exit at startup with "Invalid target name (28 chars max)" (#5383).
    #[test]
    fn every_chain_name_fits_the_xtables_limit() {
        let m = IptablesManager::for_testing(true);
        for chain in [
            m.services_chain.clone(),
            m.nodeports_chain.clone(),
            m.external_services_chain(),
            m.hostports_chain.clone(),
            crate::node_net::MASQ_CHAIN.to_string(),
        ] {
            assert!(
                chain.len() <= MAX_CHAIN_NAME_LEN,
                "chain {chain} is {} chars (max {MAX_CHAIN_NAME_LEN})",
                chain.len()
            );
        }
        assert_eq!(m.external_services_chain(), "KUBE-EXTERNAL-SERVICES");
    }

    #[test]
    fn out_of_range_masquerade_bit_does_not_overflow() {
        let mut m = IptablesManager::new();
        m.set_masquerade_bit(40);
        assert_eq!(m.masquerade_mark, "0x4000");
        m.set_masquerade_bit(31);
        assert_eq!(m.masquerade_mark, "0x80000000");
    }

    use super::*;

    /// iptables.go:279-288: exit status 4 (resource problem / lock) is not a
    /// successful chain creation; exit 1 (already exists) and 0 are. The call
    /// waits for the xtables lock (`-w 5`, iptables.go:696-705).
    #[test]
    fn ensure_chain_only_tolerates_exit_1() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("kubernetes-rs-ensure-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let mut results = Vec::new();
        for code in [0, 1, 4] {
            let script = dir.join(format!("ipt{code}"));
            let body = format!(
                "#!/bin/sh\n[ \"$1\" = --version ] && echo 'iptables v1.8.7' && exit 0\n\
                 [ \"$1 $2\" = \"-w 5\" ] || exit 2\nexit {code}\n"
            );
            std::fs::write(&script, body).unwrap();
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
            let mut m = IptablesManager::for_testing(false);
            m.iptables_cmd = script.display().to_string();
            results.push(m.ensure_chain("mangle", "KUBE-PROXY-CANARY").is_ok());
        }
        std::fs::remove_dir_all(dir).unwrap();
        assert_eq!(results, [true, true, false]);
    }

    /// proxier.go:1429-1469, expected as in `TestOverallIPTablesRules`
    /// (proxier_test.go:192-197): `KUBE-FORWARD` drops INVALID packets, then
    /// accepts marked and established ones, and nothing else.
    #[test]
    fn kube_forward_rules_are_upstreams() {
        let m = IptablesManager::for_testing(false);
        let filter = m.build_filter_rules(&[], &Default::default());
        assert!(filter.contains(":KUBE-FORWARD - [0:0]\n"), "{filter}");
        let rules: Vec<&str> = filter
            .lines()
            .filter(|l| l.starts_with("-A KUBE-FORWARD "))
            .collect();
        assert_eq!(
            rules,
            [
                "-A KUBE-FORWARD -m conntrack --ctstate INVALID -j DROP",
                "-A KUBE-FORWARD -m comment --comment \"kubernetes forwarding rules\" -m mark --mark 0x4000/0x4000 -j ACCEPT",
                "-A KUBE-FORWARD -m comment --comment \"kubernetes forwarding conntrack rule\" -m conntrack --ctstate RELATED,ESTABLISHED -j ACCEPT",
            ]
        );
    }

    /// A kernel whose nfacct accepts, or refuses, every counter.
    struct FakeNfacct(bool);

    impl crate::nfacct::Interface for FakeNfacct {
        fn ensure(&mut self, _: &str) -> Result<(), crate::nfacct::Error> {
            self.0
                .then_some(())
                .ok_or(crate::nfacct::Error::NotSupported)
        }
        fn add(&mut self, name: &str) -> Result<(), crate::nfacct::Error> {
            self.ensure(name)
        }
        fn get(&mut self, _: &str) -> Result<crate::nfacct::Counter, crate::nfacct::Error> {
            Err(crate::nfacct::Error::ObjectNotFound)
        }
        fn list(
            &mut self,
        ) -> (
            Vec<crate::nfacct::Counter>,
            Result<(), crate::nfacct::Error>,
        ) {
            (Vec::new(), Ok(()))
        }
    }

    /// `TestDropInvalidConntrack` (proxier_test.go:2556): the INVALID drop is
    /// counted only when the counter could be ensured.
    #[test]
    fn invalid_drop_is_counted_when_the_nfacct_counter_exists() {
        for (ensured, want) in [
            (
                true,
                "-A KUBE-FORWARD -m conntrack --ctstate INVALID -m nfacct --nfacct-name ct_state_invalid_dropped_pkts -j DROP",
            ),
            (false, "-A KUBE-FORWARD -m conntrack --ctstate INVALID -j DROP"),
        ] {
            let mut m = IptablesManager::for_testing(false);
            m.nfacct = Some(std::sync::Mutex::new(Box::new(FakeNfacct(ensured))));
            m.ensure_nfacct_counters();
            let filter = m.build_filter_rules(&[], &Default::default());
            assert!(filter.lines().any(|l| l == want), "{filter}");
        }
    }

    /// proxier.go:1128-1139, expected as in `TestOverallIPTablesRules`
    /// (proxier_test.go:1749): localhost NodePort traffic is counted before
    /// the plain NodePort rule, on the IPv4 proxier only and only with the
    /// counter.
    #[test]
    fn localhost_nodeport_accepts_are_counted() {
        let services: Vec<kubernetes_rs_common::resources::Service> =
            vec![serde_json::from_value(serde_json::json!({
                "apiVersion": "v1", "kind": "Service",
                "metadata": {"name": "svc2", "namespace": "ns2"},
                "spec": {"type": "NodePort", "clusterIP": "172.30.0.42",
                    "clusterIPs": ["172.30.0.42"],
                    "ports": [{"name": "p80", "port": 80, "protocol": "TCP",
                        "nodePort": 3001}]},
            }))
            .unwrap()];
        let slices: Vec<kubernetes_rs_common::resources::EndpointSlice> =
            vec![serde_json::from_value(serde_json::json!({
                "apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice",
                "metadata": {"name": "svc2-1", "namespace": "ns2",
                    "labels": {"kubernetes.io/service-name": "svc2"}},
                "addressType": "IPv4",
                "ports": [{"name": "p80", "port": 80, "protocol": "TCP"}],
                "endpoints": [{"addresses": ["10.180.0.1"]}],
            }))
            .unwrap()];
        let svc_map = crate::service_map::service_port_map_from_services(
            &services,
            crate::iptables::IpFamily::V4,
        );
        let ep_map = crate::endpointslice_cache::endpoints_map_from_slices("node", "IPv4", &slices);
        let counted = "-A KUBERNETES_RS-NODEPORTS -m comment --comment ns2/svc2:p80 -m tcp -p tcp -d 127.0.0.0/8 --dport 3001 -m nfacct --nfacct-name localhost_nps_accepted_pkts -j KUBE-EXT-";
        for (counter, localhost, family, want) in [
            (true, true, IpFamily::V4, true),
            (false, true, IpFamily::V4, false),
            (true, false, IpFamily::V4, false),
            (true, true, IpFamily::V6, false),
        ] {
            let mut m = IptablesManager::for_testing(false);
            m.ip_family = family;
            m.localhost_nodeports = localhost;
            m.nfacct = Some(std::sync::Mutex::new(Box::new(FakeNfacct(counter))));
            m.ensure_nfacct_counters();
            let (nat, _) = m.build_proxier_rules(&svc_map, &ep_map, &Default::default(), "node");
            let lines: Vec<&str> = nat.lines().collect();
            let counted_at = lines.iter().position(|l| l.starts_with(counted));
            assert_eq!(counted_at.is_some(), want, "{nat}");
            if let Some(i) = counted_at {
                assert!(
                    lines[i + 1].contains("--dport 3001 -j KUBE-EXT-")
                        && !lines[i + 1].contains("127.0.0.0/8"),
                    "{nat}"
                );
            }
        }
    }

    /// proxier.go:252: any value but 0 counts.
    #[test]
    fn any_nonzero_sysctl_value_is_set() {
        for (value, set) in [("0\n", false), ("1\n", true), ("2\n", true), ("x", false)] {
            assert_eq!(sysctl_is_set(value), set, "{value:?}");
        }
    }

    /// proxier.go:1433: with `nf_conntrack_tcp_be_liberal` there is no INVALID
    /// drop.
    #[test]
    fn liberal_conntrack_keeps_invalid_packets() {
        let mut m = IptablesManager::for_testing(false);
        m.conntrack_tcp_liberal = true;
        let filter = m.build_filter_rules(&[], &Default::default());
        assert!(!filter.contains("INVALID"), "{filter}");
        assert!(filter.contains("-A KUBE-FORWARD "), "{filter}");
    }

    /// Upstream `NewProxier` installs only the `iptablesJumpChains`
    /// (proxier.go:376-389): no rule of its own in `POSTROUTING`, none
    /// appended outside the restore input.
    #[test]
    fn initialize_adds_no_rules_outside_the_jump_chains() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("log");
        let script = dir.path().join("ipt");
        // `-C` reports "rule does not exist", so every ensure inserts.
        let body = format!(
            "#!/bin/sh\necho \"$@\" >> {}\ncase \" $* \" in *\" -C \"*) exit 1;; esac\nexit 0\n",
            log.display()
        );
        std::fs::write(&script, body).unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        let mut m = IptablesManager::for_testing(false);
        m.iptables_cmd = script.display().to_string();
        m.initialize();
        m.ensure_top_level_rules().unwrap();
        let log = std::fs::read_to_string(log).unwrap();
        let added: Vec<&str> = log
            .lines()
            .filter(|l| format!(" {l} ").contains(" -A ") || format!(" {l} ").contains(" -I "))
            .filter(|l| {
                l.contains("MASQUERADE")
                    || l.contains("-j ACCEPT")
                    || l.contains("OUTPUT -j KUBE-FORWARD")
            })
            .collect();
        assert!(added.is_empty(), "{added:#?}");
    }

    /// An upgraded node keeps the `POSTROUTING` rules older versions added,
    /// whatever bridge or ranges they named; `cleanup` deletes each of them,
    /// duplicates included, and nothing else.
    #[test]
    fn cleanup_removes_the_postrouting_rules_of_older_versions() {
        use std::os::unix::fs::PermissionsExt;
        const LEGACY: [&str; 6] = [
            "-A POSTROUTING -m comment --comment \"kubernetes-rs ClusterIP DNAT masquerade\" -m conntrack --ctstate DNAT --ctorigdst 10.96.0.0/12 -j MASQUERADE",
            "-A POSTROUTING -m comment --comment \"kubernetes-rs DNAT traffic masquerade\" -m conntrack --ctstate DNAT -j MASQUERADE",
            "-A POSTROUTING -p tcp -m comment --comment \"kubernetes-rs NodePort masquerade\" -m conntrack --ctstate DNAT --ctorigdstport 30000:32767 -j MASQUERADE",
            "-A POSTROUTING -m comment --comment \"kubernetes-rs nodeport masquerade\" -m addrtype --src-type LOCAL -j MASQUERADE",
            "-A POSTROUTING -s 172.18.0.0/16 -d 172.18.0.0/16 -m comment --comment \"kubernetes-rs service hairpin masquerade\" -j MASQUERADE",
            "-A POSTROUTING -s 172.18.0.0/16 -d 172.18.0.0/16 -m comment --comment \"kubernetes-rs service hairpin masquerade\" -j MASQUERADE",
        ];
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("log");
        let rules = dir.path().join("rules");
        let script = dir.path().join("ipt");
        let foreign = "-A POSTROUTING -s 172.17.0.0/16 ! -o docker0 -j MASQUERADE";
        std::fs::write(&rules, format!("{}\n{foreign}\n", LEGACY.join("\n"))).unwrap();
        let body = format!(
            "#!/bin/sh\necho \"$@\" >> {}\ncase \"$*\" in \"-t nat -S POSTROUTING\") cat {};; esac\nexit 0\n",
            log.display(),
            rules.display()
        );
        std::fs::write(&script, body).unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        let mut m = IptablesManager::for_testing(false);
        m.iptables_cmd = script.display().to_string();
        let _ = m.cleanup();
        let log = std::fs::read_to_string(log).unwrap();
        let deleted: Vec<&str> = log
            .lines()
            .filter(|l| l.contains("-D POSTROUTING") && l.contains("MASQUERADE"))
            .collect();
        assert_eq!(deleted.len(), LEGACY.len(), "{deleted:#?}");
        assert!(
            deleted.iter().all(|l| l.contains("kubernetes-rs ")),
            "{deleted:#?}"
        );
    }

    const NAT_SAVE: &str = "# Generated by iptables-save\n*nat\n:PREROUTING ACCEPT [0:0]\n:POSTROUTING ACCEPT [1:2]\n:KUBE-MARK-MASQ - [0:0]\n:KUBE-POSTROUTING - [0:0]\n:KUBE-SERVICES - [0:0]\n:KUBE-SVC-AAAA - [0:0]\n:KUBE-SVL-BBBB - [0:0]\n:KUBE-SEP-CCCC - [0:0]\n:KUBE-FW-DDDD - [0:0]\n:KUBE-EXT-EEEE - [0:0]\n:KUBE-IPTABLES-HINT - [0:0]\n:DOCKER - [0:0]\n-A PREROUTING -j KUBE-SERVICES\nCOMMIT\n";

    #[test]
    fn chains_from_table_reads_declarations_only() {
        let c = get_chains_from_table(NAT_SAVE);
        assert!(c.contains("PREROUTING") && c.contains("KUBE-SVC-AAAA") && c.contains("DOCKER"));
        assert_eq!(c.len(), 12);
        assert!(!c.contains("-A"));
    }

    #[test]
    fn service_chain_names_follow_is_service_chain_name() {
        for c in [
            "KUBE-SVC-X",
            "KUBE-SVL-X",
            "KUBE-SEP-X",
            "KUBE-FW-X",
            "KUBE-EXT-X",
        ] {
            assert!(is_service_chain_name(c), "{c}");
        }
        for c in [
            "KUBE-SERVICES",
            "KUBE-MARK-MASQ",
            "KUBE-IPTABLES-HINT",
            "DOCKER",
        ] {
            assert!(!is_service_chain_name(c), "{c}");
        }
    }

    #[test]
    fn nat_teardown_sweeps_known_and_service_chains_only() {
        let existing = get_chains_from_table(NAT_SAVE);
        let known = [
            "KUBE-SERVICES",
            "KUBE-POSTROUTING",
            "KUBE-MARK-MASQ",
            "KUBE-PROXY-CANARY",
        ];
        let data = teardown_restore_data("nat", &existing, &known, true).unwrap();
        assert!(data.starts_with("*nat\n") && data.ends_with("COMMIT\n"));
        for c in [
            "KUBE-SERVICES",
            "KUBE-POSTROUTING",
            "KUBE-MARK-MASQ",
            "KUBE-SVC-AAAA",
            "KUBE-SVL-BBBB",
            "KUBE-SEP-CCCC",
            "KUBE-FW-DDDD",
            "KUBE-EXT-EEEE",
        ] {
            assert!(data.contains(&format!(":{c} - [0:0]\n")), "flush {c}");
            assert!(data.contains(&format!("-X {c}\n")), "delete {c}");
        }
        // absent known chain, foreign chains: untouched
        for c in [
            "KUBE-PROXY-CANARY",
            "KUBE-IPTABLES-HINT",
            "DOCKER",
            "PREROUTING",
        ] {
            assert!(!data.contains(c), "{c}");
        }
        // every flush line precedes every delete line (one transaction)
        assert!(data.rfind(" - [0:0]").unwrap() < data.find("-X ").unwrap());
    }

    // node_net's masq chain and --cleanup must use one backend (nft vs legacy).
    #[test]
    fn node_net_uses_the_proxier_backend_detection() {
        let (cmd, _) = detect_iptables(IpFamily::V4);
        assert_eq!(crate::node_net::iptables_binary(), cmd);
        assert_eq!(detect_iptables(IpFamily::V4).0, cmd, "cached, stable");
        assert_eq!(
            IptablesManager::new_for_family(IpFamily::V4).iptables_cmd,
            cmd
        );
    }

    #[test]
    fn nat_teardown_includes_node_net_masq_chain() {
        let existing = get_chains_from_table(
            "*nat\n:POSTROUTING ACCEPT [0:0]\n:KUBERNETES_RS-MASQ - [0:0]\nCOMMIT\n",
        );
        let known = [crate::node_net::MASQ_CHAIN];
        let data = teardown_restore_data("nat", &existing, &known, true).unwrap();
        assert_eq!(
            data,
            "*nat\n:KUBERNETES_RS-MASQ - [0:0]\n-X KUBERNETES_RS-MASQ\nCOMMIT\n"
        );
        // its POSTROUTING hook is matched by target
        let hook = format!(
            "-A POSTROUTING -m addrtype ! --dst-type LOCAL -j {}",
            crate::node_net::MASQ_CHAIN
        );
        assert!(jumps_to(&hook, crate::node_net::MASQ_CHAIN));
    }

    #[test]
    fn filter_teardown_does_not_sweep_service_chains() {
        let existing = get_chains_from_table(
            "*filter\n:INPUT ACCEPT [0:0]\n:KUBE-FORWARD - [0:0]\n:KUBE-SVC-AAAA - [0:0]\n:KUBE-FIREWALL - [0:0]\nCOMMIT\n",
        );
        let data = teardown_restore_data("filter", &existing, &["KUBE-FORWARD"], false).unwrap();
        assert_eq!(
            data,
            "*filter\n:KUBE-FORWARD - [0:0]\n-X KUBE-FORWARD\nCOMMIT\n"
        );
        assert_eq!(
            teardown_restore_data("filter", &existing, &["KUBE-SERVICES"], false),
            None
        );
    }

    #[test]
    fn not_found_classification_matches_upstream_strings() {
        for e in [
            "iptables: No chain/target/match by that name.",
            "iptables: Bad rule (does a matching rule exist in that chain?).",
            "Warning: Extension does not exist",
            "Couldn't load target `X':No such file or directory",
        ] {
            assert!(is_not_found_error(e), "{e}");
        }
        for e in [
            "Another app is currently holding the xtables lock",
            "Permission denied (you must be root)",
        ] {
            assert!(!is_not_found_error(e), "{e}");
        }
    }

    /// proxier.go:1389-1427 rewrites the node port jumps on every sync, so a
    /// jump for an address that no longer matches must go, and the others stay.
    #[test]
    fn stale_node_port_jumps_are_removed() {
        use std::os::unix::fs::PermissionsExt;
        let dir =
            std::env::temp_dir().join(format!("kubernetes-rs-nodeports-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let script = dir.join("ipt");
        let log = dir.join("log");
        let body = format!(
            "#!/bin/sh\ncase \"$3\" in\n-S) echo \"-A $4 -d 10.0.0.9/32 -j KUBERNETES_RS-NODEPORTS\"\n\
             echo \"-A $4 -m addrtype --dst-type LOCAL -j KUBERNETES_RS-NODEPORTS\" ;;\n\
             -D) echo \"$*\" >>{} ;;\nesac\n",
            log.display()
        );
        std::fs::write(&script, body).unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        let mut m = IptablesManager::for_testing(false);
        m.iptables_cmd = script.display().to_string();
        m.sync_nodeport_jumps().unwrap();
        let deleted = std::fs::read_to_string(&log).unwrap();
        std::fs::remove_dir_all(dir).unwrap();
        assert_eq!(
            deleted,
            "-t nat -D PREROUTING -d 10.0.0.9/32 -j KUBERNETES_RS-NODEPORTS\n\
             -t nat -D OUTPUT -d 10.0.0.9/32 -j KUBERNETES_RS-NODEPORTS\n"
        );
    }

    #[test]
    fn destination_keys_match_iptables_output() {
        let key = |r: &str| destination_key(&crate::node_net::split_rule(r));
        assert_eq!(key("-d 10.1.2.3"), key("-A X -d 10.1.2.3/32 -j Y"));
        assert_eq!(key("-d fd00::1"), key("-A X -d fd00::1/128 -j Y"));
        assert_ne!(
            key("-m addrtype --dst-type LOCAL"),
            key("-m addrtype --dst-type LOCAL ! -d 127.0.0.0/8")
        );
    }

    #[test]
    fn jumps_to_matches_target_token_exactly() {
        let l = "-A PREROUTING -m comment --comment \"x -j Y\" -j KUBE-SERVICES";
        assert!(jumps_to(l, "KUBE-SERVICES"));
        assert!(!jumps_to(
            "-A PREROUTING -j KUBE-SERVICES-OLD",
            "KUBE-SERVICES"
        ));
        assert!(!jumps_to("-A PREROUTING -j ACCEPT", "KUBE-SERVICES"));
    }

    #[test]
    fn sibling_binary_name_swaps_file_name_only() {
        assert_eq!(
            sibling_binary_name("/usr/sbin/ip6tables-nft-restore", "restore", "save"),
            "/usr/sbin/ip6tables-nft-save"
        );
        assert_eq!(
            sibling_binary_name("iptables-restore", "restore", "save"),
            "iptables-save"
        );
        assert_eq!(
            sibling_binary_name("/restore/iptables-restore", "restore", "save"),
            "/restore/iptables-save"
        );
    }

    fn probe(path: &str, kube: bool, rules: usize) -> Option<Probe> {
        Some((path.to_string(), (kube, rules)))
    }

    #[test]
    fn select_backend_kube_chains_win() {
        let r = select_backend(
            probe("/sbin/iptables-nft", true, 1),
            probe("/sbin/iptables-legacy", false, 50),
            None,
        );
        assert_eq!(
            r,
            Some(("/sbin/iptables-nft".into(), "iptables-nft-restore"))
        );
        let r = select_backend(
            probe("/sbin/iptables-nft", false, 50),
            probe("/sbin/iptables-legacy", true, 1),
            None,
        );
        assert_eq!(
            r,
            Some(("/sbin/iptables-legacy".into(), "iptables-legacy-restore"))
        );
    }

    #[test]
    fn select_backend_uses_default_when_no_signal() {
        let r = select_backend(
            probe("/sbin/iptables-nft", false, 0),
            probe("/sbin/iptables-legacy", false, 0),
            Some("/sbin/iptables".into()),
        );
        assert_eq!(r, Some(("/sbin/iptables".into(), "iptables-restore")));
    }

    // Alpine (#1581): only plain `iptables` exists, no -nft/-legacy variants.
    #[test]
    fn select_backend_alpine_only_plain_iptables() {
        let r = select_backend(None, None, Some("/sbin/iptables".into()));
        assert_eq!(r, Some(("/sbin/iptables".into(), "iptables-restore")));
    }

    #[test]
    fn select_backend_variant_only_without_signal_or_default() {
        let r = select_backend(None, probe("/usr/sbin/iptables-legacy", false, 0), None);
        assert_eq!(
            r,
            Some((
                "/usr/sbin/iptables-legacy".into(),
                "iptables-legacy-restore"
            ))
        );
        assert_eq!(select_backend(None, None, None), None);
    }

    #[test]
    fn resolve_binary_in_finds_executable_only() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("kp-resolve-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let exe = dir.join("iptables");
        std::fs::write(&exe, "#!/bin/sh\n").unwrap();
        std::fs::set_permissions(&exe, std::fs::Permissions::from_mode(0o755)).unwrap();
        let noexec = dir.join("iptables-nft");
        std::fs::write(&noexec, "x").unwrap();
        std::fs::set_permissions(&noexec, std::fs::Permissions::from_mode(0o644)).unwrap();
        let dirs = vec![std::path::PathBuf::from("/nonexistent"), dir.clone()];
        assert_eq!(
            resolve_binary_in("iptables", &dirs),
            Some(exe.to_string_lossy().into_owned())
        );
        assert_eq!(resolve_binary_in("iptables-nft", &dirs), None);
        assert_eq!(resolve_binary_in("iptables-legacy", &dirs), None);
        assert_eq!(
            resolve_sibling(exe.to_str().unwrap(), "iptables"),
            Some(exe.to_string_lossy().into_owned())
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_probability_calculation_uniform() {
        // Verify that the Kubernetes probability formula 1/(N-idx) produces
        // uniform distribution across all endpoints
        let n = 4;
        let mut remaining = 1.0_f64;
        let mut shares = Vec::new();
        for idx in 0..n {
            let is_last = idx == n - 1;
            if is_last {
                shares.push(remaining);
            } else {
                let prob = 1.0 / (n - idx) as f64;
                let share = remaining * prob;
                shares.push(share);
                remaining -= share;
            }
        }
        // Each endpoint should get ~0.25 (1/4)
        for share in &shares {
            assert!(
                (*share - 0.25).abs() < 1e-10,
                "Expected ~0.25, got {}",
                share
            );
        }
    }

    #[test]
    fn test_probability_calculation_two_endpoints() {
        let n = 2;
        let mut remaining = 1.0_f64;
        let mut shares = Vec::new();
        for idx in 0..n {
            let is_last = idx == n - 1;
            if is_last {
                shares.push(remaining);
            } else {
                let prob = 1.0 / (n - idx) as f64;
                let share = remaining * prob;
                shares.push(share);
                remaining -= share;
            }
        }
        assert!((shares[0] - 0.5).abs() < 1e-10);
        assert!((shares[1] - 0.5).abs() < 1e-10);
    }

    #[test]
    fn test_probability_calculation_three_endpoints() {
        let n = 3;
        let mut remaining = 1.0_f64;
        let mut shares = Vec::new();
        for idx in 0..n {
            let is_last = idx == n - 1;
            if is_last {
                shares.push(remaining);
            } else {
                let prob = 1.0 / (n - idx) as f64;
                let share = remaining * prob;
                shares.push(share);
                remaining -= share;
            }
        }
        let expected = 1.0 / 3.0;
        for (i, share) in shares.iter().enumerate() {
            assert!(
                (*share - expected).abs() < 1e-10,
                "Endpoint {}: expected ~{}, got {}",
                i,
                expected,
                share
            );
        }
    }

    #[test]
    fn test_probability_single_endpoint() {
        // With a single endpoint, no probability module is needed (is_last=true immediately)
        let n = 1;
        let idx = 0;
        let is_last = idx == n - 1;
        assert!(is_last, "Single endpoint should be the last");
    }

    #[test]
    fn test_sep_chain_tracking() {
        // Verify that SEP chains are tracked and can be retrieved
        let chains: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());
        {
            let mut guard = chains.lock().unwrap();
            guard.push("KUBE-SEP-10960001-80-0".to_string());
            guard.push("KUBE-SEP-10960001-80-1".to_string());
        }
        let taken = {
            let mut guard = chains.lock().unwrap();
            std::mem::take(&mut *guard)
        };
        assert_eq!(taken.len(), 2);
        assert_eq!(taken[0], "KUBE-SEP-10960001-80-0");
        assert_eq!(taken[1], "KUBE-SEP-10960001-80-1");

        // After take, the vec should be empty
        let guard = chains.lock().unwrap();
        assert!(guard.is_empty());
    }

    #[test]
    fn test_sep_chain_name_format() {
        // Verify chain name format for ClusterIP
        let service_ip = "10.96.0.1";
        let port: u16 = 80;
        let idx = 0;
        let chain = format!("KUBE-SEP-{}-{}-{}", service_ip.replace('.', ""), port, idx);
        assert_eq!(chain, "KUBE-SEP-109601-80-0");

        // Verify chain name format for NodePort
        let node_port: u16 = 30080;
        let np_chain = format!("KUBE-NP-SEP-{}-{}", node_port, idx);
        assert_eq!(np_chain, "KUBE-NP-SEP-30080-0");
    }

    use super::IptablesManager;
    use kubernetes_rs_common::resources::service::{ClientIPConfig, SessionAffinityConfig};
    use kubernetes_rs_common::resources::{Service, ServicePort, ServiceSpec, ServiceType};
    use kubernetes_rs_common::types::ObjectMeta;
    use std::collections::HashMap;

    fn make_service(
        name: &str,
        namespace: &str,
        cluster_ip: &str,
        service_type: ServiceType,
        ports: Vec<ServicePort>,
        session_affinity: Option<&str>,
        timeout: Option<i32>,
    ) -> Service {
        let session_affinity_config = if session_affinity == Some("ClientIP") {
            Some(SessionAffinityConfig {
                client_ip: Some(ClientIPConfig {
                    timeout_seconds: timeout.or(Some(10800)),
                }),
            })
        } else {
            None
        };
        Service {
            type_meta: kubernetes_rs_common::types::TypeMeta {
                kind: "Service".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: ObjectMeta {
                name: name.to_string(),
                namespace: Some(namespace.to_string()),
                ..ObjectMeta::default()
            },
            spec: ServiceSpec {
                cluster_ip: Some(cluster_ip.to_string()),
                service_type: Some(service_type),
                ports,
                session_affinity: session_affinity.map(String::from),
                session_affinity_config,
                ..ServiceSpec::default()
            },
            status: None,
        }
    }

    fn make_endpointslice_map(
        namespace: &str,
        service: &str,
        endpoints: &[(&str, Option<&str>, u16)],
    ) -> HashMap<String, Vec<(String, Option<String>, u16)>> {
        let mut m = HashMap::new();
        let key = format!("{}/{}", namespace, service);
        let v: Vec<(String, Option<String>, u16)> = endpoints
            .iter()
            .map(|(ip, name, port)| (ip.to_string(), name.map(String::from), *port))
            .collect();
        m.insert(key, v);
        m
    }

    /// proxier_test.go:204 and :773 pin `portProtoHash` outputs.
    #[test]
    fn port_proto_hash_matches_upstream_vectors() {
        use super::{cluster_policy_chain_name, external_chain_name};
        assert_eq!(
            cluster_policy_chain_name("ns1/svc1:p80", "tcp"),
            "KUBE-SVC-XPGD46QRK7WJZT7O"
        );
        assert_eq!(
            external_chain_name("ns2/svc2:p80", "tcp"),
            "KUBE-EXT-GNZBNJ2PO5MGZ6GT"
        );
    }

    /// proxier.go:1056-1121 + :1211-1224: externalIPs and LB ingress jump to
    /// the KUBE-EXT chain, which masquerades and falls through to KUBE-SVC.
    #[tokio::test]
    async fn external_ips_and_lb_ingress_use_ext_and_svc_chains() {
        let mgr = IptablesManager::for_testing(true);
        let mut service = make_service(
            "svc2",
            "ns2",
            "172.30.0.42",
            ServiceType::LoadBalancer,
            vec![ServicePort {
                name: Some("p80".to_string()),
                port: 80,
                target_port: None,
                protocol: "TCP".to_string(),
                node_port: None,
                app_protocol: None,
            }],
            None,
            None,
        );
        service.spec.external_ips = Some(vec!["192.168.99.11".to_string()]);
        service.status = Some(kubernetes_rs_common::resources::ServiceStatus {
            load_balancer: Some(kubernetes_rs_common::resources::LoadBalancerStatus {
                ingress: vec![kubernetes_rs_common::resources::LoadBalancerIngress {
                    ip: Some("1.2.3.4".to_string()),
                    hostname: None,
                    ip_mode: None,
                    ports: None,
                }],
            }),
            conditions: None,
        });
        let ep_map = make_endpointslice_map(
            "ns2",
            "svc2",
            &[
                ("10.180.0.1", Some("p80"), 80),
                ("10.180.2.1", Some("p80"), 80),
            ],
        );
        let rules = mgr.build_nat_rules(&[service], &ep_map, "n").await;
        let sep0 =
            crate::proxier_rules::endpoint_chain_name("ns2/svc2:p80", "tcp", "10.180.0.1:80");
        let sep1 =
            crate::proxier_rules::endpoint_chain_name("ns2/svc2:p80", "tcp", "10.180.2.1:80");
        let expected_lines = [
            ":KUBE-SVC-GNZBNJ2PO5MGZ6GT - [0:0]".to_string(),
            ":KUBE-EXT-GNZBNJ2PO5MGZ6GT - [0:0]".to_string(),
            "-A KUBERNETES_RS-SERVICES -m comment --comment \"ns2/svc2:p80 cluster IP\" -m tcp -p tcp -d 172.30.0.42 --dport 80 -j KUBE-SVC-GNZBNJ2PO5MGZ6GT".to_string(),
            "-A KUBERNETES_RS-SERVICES -m comment --comment \"ns2/svc2:p80 external IP\" -m tcp -p tcp -d 192.168.99.11 --dport 80 -j KUBE-EXT-GNZBNJ2PO5MGZ6GT".to_string(),
            "-A KUBERNETES_RS-SERVICES -m comment --comment \"ns2/svc2:p80 loadbalancer IP\" -m tcp -p tcp -d 1.2.3.4 --dport 80 -j KUBE-EXT-GNZBNJ2PO5MGZ6GT".to_string(),
            "-A KUBE-EXT-GNZBNJ2PO5MGZ6GT -m comment --comment \"masquerade traffic for ns2/svc2:p80 external destinations\" -j KUBE-MARK-MASQ".to_string(),
            "-A KUBE-EXT-GNZBNJ2PO5MGZ6GT -j KUBE-SVC-GNZBNJ2PO5MGZ6GT".to_string(),
            format!("-A KUBE-SVC-GNZBNJ2PO5MGZ6GT -m comment --comment \"ns2/svc2:p80 -> 10.180.0.1:80\" -m statistic --mode random --probability 0.5000000000 -j {sep0}"),
            format!("-A KUBE-SVC-GNZBNJ2PO5MGZ6GT -m comment --comment \"ns2/svc2:p80 -> 10.180.2.1:80\" -j {sep1}"),
            format!("-A {sep0} -m comment --comment ns2/svc2:p80 -m tcp -p tcp -j DNAT --to-destination 10.180.0.1:80"),
        ];
        for expected in expected_lines.iter().map(String::as_str) {
            assert!(rules.contains(expected), "missing {expected:?} in\n{rules}");
        }
    }

    /// No endpoints: no external capture (the REJECT lives in the filter table).
    #[tokio::test]
    async fn external_ips_without_endpoints_get_no_nat_chains() {
        let mgr = IptablesManager::for_testing(true);
        let mut service = make_service(
            "svc2",
            "ns2",
            "172.30.0.42",
            ServiceType::ClusterIP,
            vec![ServicePort {
                name: Some("p80".to_string()),
                port: 80,
                target_port: None,
                protocol: "TCP".to_string(),
                node_port: None,
                app_protocol: None,
            }],
            None,
            None,
        );
        service.spec.external_ips = Some(vec!["192.168.99.11".to_string()]);
        let rules = mgr.build_nat_rules(&[service], &HashMap::new(), "n").await;
        assert!(!rules.contains("KUBE-EXT-"), "{rules}");
    }

    // Dual-stack: one manager per family. Upstream: pkg/proxy/iptables
    // NewDualStackProxier (proxier.go:93) + GetClusterIPByFamily
    // (pkg/proxy/util/utils.go:190, tests in utils_test.go).
    use super::{cluster_ip_for_family, IpFamily};
    use kubernetes_rs_common::resources::service::IPFamily;

    fn dual_stack_service() -> Service {
        let mut svc = make_service(
            "ds",
            "default",
            "10.96.0.7",
            ServiceType::ClusterIP,
            vec![ServicePort {
                name: None,
                protocol: "TCP".to_string(),
                port: 80,
                target_port: None,
                node_port: None,
                app_protocol: None,
            }],
            None,
            None,
        );
        svc.spec.ip_families = Some(vec![IPFamily::IPv4, IPFamily::IPv6]);
        svc.spec.cluster_ips = Some(vec!["10.96.0.7".into(), "fd00:10:96::7".into()]);
        svc
    }

    #[test]
    fn cluster_ip_by_family_matches_upstream() {
        let ds = dual_stack_service();
        assert_eq!(
            cluster_ip_for_family(&ds, IpFamily::V4).as_deref(),
            Some("10.96.0.7")
        );
        assert_eq!(
            cluster_ip_for_family(&ds, IpFamily::V6).as_deref(),
            Some("fd00:10:96::7")
        );
        // Skew: no ipFamilies -> single clusterIP, matched by its own family.
        let mut legacy = dual_stack_service();
        legacy.spec.ip_families = None;
        assert_eq!(cluster_ip_for_family(&legacy, IpFamily::V6), None);
        assert!(cluster_ip_for_family(&legacy, IpFamily::V4).is_some());
        // Headless.
        legacy.spec.cluster_ip = Some("None".into());
        assert_eq!(cluster_ip_for_family(&legacy, IpFamily::V4), None);
    }

    #[test]
    fn ip6tables_binary_names() {
        assert_eq!(
            IpFamily::V6.binary("/usr/sbin/iptables"),
            "/usr/sbin/ip6tables"
        );
        assert_eq!(
            IpFamily::V6.binary("iptables-nft-restore"),
            "ip6tables-nft-restore"
        );
        assert_eq!(IpFamily::V6.binary("iptables-restore"), "ip6tables-restore");
        assert_eq!(IpFamily::V4.binary("iptables-restore"), "iptables-restore");
    }

    #[tokio::test]
    async fn dual_stack_each_family_programs_only_its_own() {
        let svc = dual_stack_service();
        let eps = make_endpointslice_map(
            "default",
            "ds",
            &[("10.244.0.5", None, 8080), ("fd00:244::5", None, 8080)],
        );
        let v4 = IptablesManager::for_testing(false)
            .build_nat_rules(std::slice::from_ref(&svc), &eps, "n")
            .await;
        assert!(v4.contains("-d 10.96.0.7 --dport 80"), "{v4}");
        assert!(v4.contains("--to-destination 10.244.0.5:8080"), "{v4}");
        assert!(!v4.contains("fd00"), "{v4}");

        let mut m6 = IptablesManager::for_testing(false);
        m6.ip_family = IpFamily::V6;
        let v6 = m6.build_nat_rules(&[svc], &eps, "n").await;
        assert!(v6.contains("-d fd00:10:96::7 --dport 80"), "{v6}");
        assert!(v6.contains("--to-destination [fd00:244::5]:8080"), "{v6}");
        assert!(
            !v6.contains("10.96.0.7") && !v6.contains("10.244.0.5"),
            "{v6}"
        );
    }

    #[tokio::test]
    async fn ipv6_affinity_chain_names_fit_iptables_limit() {
        let mut svc = dual_stack_service();
        svc.spec.session_affinity = Some("ClientIP".into());
        let eps = make_endpointslice_map(
            "default",
            "ds",
            &[("fd00:244::5", None, 8080), ("fd00:244::6", None, 8080)],
        );
        let mut m6 = IptablesManager::for_testing(true);
        m6.ip_family = IpFamily::V6;
        let v6 = m6.build_nat_rules(&[svc], &eps, "n").await;
        let chains: Vec<&str> = v6
            .lines()
            .filter_map(|l| l.strip_prefix(":KUBE-SEP-"))
            .collect();
        assert_eq!(chains.len(), 2, "{v6}");
        for c in chains {
            let name = format!("KUBE-SEP-{}", c.split(' ').next().unwrap());
            assert!(name.len() <= 28 && !name.contains(':'), "{name}");
        }
        assert!(v6.contains("--to-destination [fd00:244::5]:8080"), "{v6}");
    }

    #[tokio::test]
    async fn test_build_nat_rules_clusterip_session_affinity() {
        // ClusterIP + ClientIP affinity + 2 endpoints. Generated rules must
        // contain --rcheck rules in the services chain, per-endpoint SEP
        // chain definitions, and the combined --set+DNAT rule.
        let mgr = IptablesManager::for_testing(true);
        let service = make_service(
            "my-svc",
            "default",
            "10.96.0.5",
            ServiceType::ClusterIP,
            vec![ServicePort {
                name: None,
                port: 80,
                target_port: None,
                protocol: "TCP".to_string(),
                node_port: None,
                app_protocol: None,
            }],
            Some("ClientIP"),
            Some(7200),
        );
        let ep_map = make_endpointslice_map(
            "default",
            "my-svc",
            &[("10.0.0.1", None, 80), ("10.0.0.2", None, 80)],
        );

        let rules = mgr.build_nat_rules(&[service], &ep_map, "test-node").await;

        // proxier.go:1545-1586 writeServiceToEndpointRules and :1334-1356.
        let svc_chain = cluster_policy_chain_name("default/my-svc", "tcp");
        for (ip, port) in [("10.0.0.1", 80), ("10.0.0.2", 80)] {
            let ep = format!("{ip}:{port}");
            let sep = crate::proxier_rules::endpoint_chain_name("default/my-svc", "tcp", &ep);
            assert!(
                rules.contains(&format!(":{sep} - [0:0]")),
                "missing SEP chain for {ep}:\n{rules}"
            );
            assert!(
                rules.contains(&format!(
                    "-A {svc_chain} -m comment --comment \"default/my-svc -> {ep}\" -m recent --name {sep} --rcheck --seconds 7200 --reap -j {sep}"
                )),
                "missing --rcheck rule for {ep}:\n{rules}"
            );
            assert!(
                rules.contains(&format!(
                    "-A {sep} -m comment --comment default/my-svc -m recent --name {sep} --set -m tcp -p tcp -j DNAT --to-destination {ep}"
                )),
                "missing set+DNAT for {ep}:\n{rules}"
            );
        }
        assert!(
            rules.contains("-m statistic --mode random --probability 0.5000000000"),
            "missing probability fallback rule:\n{rules}"
        );
    }

    #[tokio::test]
    async fn test_build_nat_rules_clusterip_affinity_single_endpoint() {
        // Single-endpoint ClientIP affinity must still produce a sticky path:
        // SEP chain + --rcheck rule. No probability match for the fallback.
        let mgr = IptablesManager::for_testing(true);
        let service = make_service(
            "solo",
            "default",
            "10.96.0.7",
            ServiceType::ClusterIP,
            vec![ServicePort {
                name: None,
                port: 8080,
                target_port: None,
                protocol: "TCP".to_string(),
                node_port: None,
                app_protocol: None,
            }],
            Some("ClientIP"),
            None,
        );
        let ep_map = make_endpointslice_map("default", "solo", &[("10.0.0.9", None, 8080)]);

        let rules = mgr.build_nat_rules(&[service], &ep_map, "test-node").await;

        let sep = crate::proxier_rules::endpoint_chain_name("default/solo", "tcp", "10.0.0.9:8080");
        assert!(
            rules.contains(&format!(":{sep} - [0:0]")),
            "single-endpoint SEP chain missing:\n{rules}"
        );
        assert!(
            rules.contains(&format!(
                "-A {sep} -m comment --comment default/solo -m recent --name {sep} --set -m tcp -p tcp -j DNAT --to-destination 10.0.0.9:8080"
            )),
            "single-endpoint set+DNAT missing:\n{rules}"
        );
        assert!(
            rules.contains("--rcheck --seconds 10800 --reap"),
            "default 10800 timeout missing:\n{}",
            rules
        );
        assert!(
            !rules.contains("-m statistic"),
            "single-endpoint must not produce probability match:\n{}",
            rules
        );
    }

    #[tokio::test]
    async fn test_build_nat_rules_nodeport_session_affinity() {
        // NodePort + ClientIP affinity must emit --rcheck rules in the
        // nodeports chain that reuse the per-service SEP chains.
        let mgr = IptablesManager::for_testing(true);
        let service = make_service(
            "np-svc",
            "default",
            "10.96.0.11",
            ServiceType::NodePort,
            vec![ServicePort {
                name: None,
                port: 80,
                target_port: None,
                protocol: "TCP".to_string(),
                node_port: Some(30080),
                app_protocol: None,
            }],
            Some("ClientIP"),
            Some(600),
        );
        let ep_map = make_endpointslice_map(
            "default",
            "np-svc",
            &[("10.0.0.3", None, 80), ("10.0.0.4", None, 80)],
        );

        let rules = mgr.build_nat_rules(&[service], &ep_map, "test-node").await;

        // NodePort traffic goes KUBE-NODEPORTS -> KUBE-EXT -> KUBE-SVC, so
        // it shares the service chain's affinity state (proxier.go:1226-1228).
        let ext = external_chain_name("default/np-svc", "tcp");
        let svc_chain = cluster_policy_chain_name("default/np-svc", "tcp");
        assert!(
            rules.contains(&format!(
                "-A KUBERNETES_RS-NODEPORTS -m comment --comment default/np-svc -m tcp -p tcp --dport 30080 -j {ext}"
            )),
            "missing NodePort jump to the EXT chain:\n{rules}"
        );
        assert!(
            rules.contains(&format!("-A {ext} -j {svc_chain}")),
            "{rules}"
        );
        for ep in ["10.0.0.3:80", "10.0.0.4:80"] {
            let sep = crate::proxier_rules::endpoint_chain_name("default/np-svc", "tcp", ep);
            assert!(
                rules.contains(&format!(
                    "-m recent --name {sep} --rcheck --seconds 600 --reap -j {sep}"
                )),
                "missing --rcheck rule for {ep}:\n{rules}"
            );
        }
    }

    #[tokio::test]
    async fn test_build_nat_rules_affinity_off_no_recent() {
        // sessionAffinity=None must NOT emit any --rcheck / recent rules.
        let mgr = IptablesManager::for_testing(true);
        let service = make_service(
            "plain",
            "default",
            "10.96.0.13",
            ServiceType::ClusterIP,
            vec![ServicePort {
                name: None,
                port: 80,
                target_port: None,
                protocol: "TCP".to_string(),
                node_port: None,
                app_protocol: None,
            }],
            Some("None"),
            None,
        );
        let ep_map = make_endpointslice_map(
            "default",
            "plain",
            &[("10.0.0.5", None, 80), ("10.0.0.6", None, 80)],
        );

        let rules = mgr.build_nat_rules(&[service], &ep_map, "test-node").await;
        assert!(
            !rules.contains("-m recent"),
            "no-affinity service should not emit recent rules:\n{}",
            rules
        );
        assert!(
            rules.contains("-j DNAT --to-destination 10.0.0.5:80"),
            "missing direct DNAT for endpoint 0:\n{}",
            rules
        );
        assert!(
            rules.contains("-j DNAT --to-destination 10.0.0.6:80"),
            "missing direct DNAT for endpoint 1:\n{}",
            rules
        );
    }

    #[tokio::test]
    async fn test_build_nat_rules_affinity_recent_unavailable_falls_back() {
        // Without xt_recent, ClientIP affinity must fall back to direct DNAT
        // so the service stays reachable (just not sticky).
        let mgr = IptablesManager::for_testing(false);
        let service = make_service(
            "no-recent",
            "default",
            "10.96.0.15",
            ServiceType::ClusterIP,
            vec![ServicePort {
                name: None,
                port: 80,
                target_port: None,
                protocol: "TCP".to_string(),
                node_port: None,
                app_protocol: None,
            }],
            Some("ClientIP"),
            None,
        );
        let ep_map = make_endpointslice_map("default", "no-recent", &[("10.0.0.7", None, 80)]);
        let rules = mgr.build_nat_rules(&[service], &ep_map, "test-node").await;
        assert!(
            !rules.contains("-m recent"),
            "without xt_recent we must not emit recent rules:\n{}",
            rules
        );
        assert!(
            rules.contains("-j DNAT --to-destination 10.0.0.7:80"),
            "expected direct DNAT fallback:\n{}",
            rules
        );
    }
}

#[cfg(test)]
mod stale_chain_cleanup_tests {
    use super::*;

    #[test]
    fn large_clusters_clean_up_once_per_sync_period() {
        let manager = IptablesManager::for_testing(true);
        assert!(manager.stale_chain_cleanup_due());
        *manager.last_cleanup.lock().unwrap() = Some(Instant::now());
        assert!(manager.stale_chain_cleanup_due());
        manager.set_large_cluster_mode(true);
        assert!(!manager.stale_chain_cleanup_due());
        *manager.last_cleanup.lock().unwrap() =
            Instant::now().checked_sub(DEFAULT_SYNC_PERIOD + Duration::from_secs(1));
        assert!(manager.stale_chain_cleanup_due());
    }

    #[test]
    fn a_tracked_chain_the_restore_declared_is_kept() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("log");
        let script = dir.path().join("iptables");
        std::fs::write(
            &script,
            format!("#!/bin/sh\necho \"$@\" >> {}\n", log.display()),
        )
        .unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        let mut manager = IptablesManager::for_testing(true);
        manager.iptables_cmd = script.display().to_string();
        let tracked = ["KUBE-SEP-LIVE".to_string(), "KUBE-SEP-GONE".to_string()];
        manager.cleanup_after_nat_restore(&tracked, "*nat\n:KUBE-SEP-LIVE - [0:0]\nCOMMIT\n");
        let calls = std::fs::read_to_string(&log).unwrap();
        assert!(calls.contains("-X KUBE-SEP-GONE"), "{calls}");
        assert!(!calls.contains("KUBE-SEP-LIVE"), "{calls}");
    }
}

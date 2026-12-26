//! The kubelet's iptables utility rules: `pkg/kubelet/kubelet_network_linux.go`
//! `initNetworkUtil` / `syncIPTablesRules` (release-1.35), with the parts of
//! `pkg/util/iptables/iptables.go` they call (`Present`, `EnsureChain`,
//! `EnsureRule`, `ChainExists`, `DeleteChain`, `Monitor`).
//!
//! The kubelet needs none of these itself: it installs them for other
//! components.

use std::process::Output;
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};

use anyhow::{anyhow, Result};
use tracing::{debug, error, info, warn};

use kubernetes_rs_common::iptables_wait::iptables_command;

/// `KubeIPTablesHintChain`: the chain whose existence in iptables-legacy or
/// iptables-nft tells which of the two the system uses.
const HINT_CHAIN: &str = "KUBE-IPTABLES-HINT";
/// `KubeFirewallChain`.
const FIREWALL_CHAIN: &str = "KUBE-FIREWALL";
/// The canary chain `initNetworkUtil` hands to `Monitor`.
const CANARY_CHAIN: &str = "KUBE-KUBELET-CANARY";
/// The canary tables, in `initNetworkUtil`'s order.
const CANARY_TABLES: [&str; 3] = ["mangle", "nat", "filter"];
/// `initNetworkUtil`'s `Monitor` interval.
const MONITOR_INTERVAL: Duration = Duration::from_secs(60);
/// `iptablesFlushPollTime`.
const FLUSH_POLL: Duration = Duration::from_millis(100);
/// `iptablesFlushTimeout`.
const FLUSH_TIMEOUT: Duration = Duration::from_secs(5);
/// `iptablesStatusResourceProblem`.
const STATUS_RESOURCE_PROBLEM: i32 = 4;

/// `utiliptables.Interface` for one IP family, as far as the kubelet uses it.
#[derive(Debug, Clone)]
pub struct Iptables {
    command: String,
    ipv6: bool,
}

impl Iptables {
    pub fn new(command: impl Into<String>, ipv6: bool) -> Self {
        Self {
            command: command.into(),
            ipv6,
        }
    }

    fn run(&self, op: &str, chain: &str, table: &str, args: &[&str]) -> Result<Output> {
        iptables_command(&self.command)
            .args([op, chain, "-t", table])
            .args(args)
            .output()
            .map_err(|e| anyhow!("{}: {e}", self.command))
    }

    fn failure(what: String, out: &Output) -> anyhow::Error {
        anyhow!(
            "{what}: {}: {}{}",
            out.status,
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        )
    }

    /// `ChainExists`; `Err` holds the exit status of a failed listing.
    fn chain_exists(&self, table: &str, chain: &str) -> std::result::Result<(), Option<i32>> {
        match self.run("-S", chain, table, &[]) {
            Ok(out) if out.status.success() => Ok(()),
            Ok(out) => Err(out.status.code()),
            Err(_) => Err(None),
        }
    }

    /// `Present`.
    pub fn present(&self) -> bool {
        self.chain_exists("nat", "POSTROUTING").is_ok()
    }

    /// `EnsureChain`: exit status 1 means the chain already exists.
    fn ensure_chain(&self, table: &str, chain: &str) -> Result<()> {
        let out = self.run("-N", chain, table, &[])?;
        if out.status.success() || out.status.code() == Some(1) {
            return Ok(());
        }
        Err(Self::failure(
            format!("error creating chain \"{chain}\""),
            &out,
        ))
    }

    /// `EnsureRule`: `position` is `-I` (prepend) or `-A` (append). `-C` exit
    /// status 1 means the rule does not exist.
    fn ensure_rule(&self, position: &str, table: &str, chain: &str, args: &[&str]) -> Result<()> {
        let check = self.run("-C", chain, table, args)?;
        if check.status.success() {
            return Ok(());
        }
        if check.status.code() != Some(1) {
            return Err(Self::failure("error checking rule".to_string(), &check));
        }
        let out = self.run(position, chain, table, args)?;
        if out.status.success() {
            return Ok(());
        }
        Err(Self::failure("error appending rule".to_string(), &out))
    }

    /// `DeleteChain`, errors ignored.
    fn delete_chain(&self, table: &str, chain: &str) {
        let _ = self.run("-X", chain, table, &[]);
    }

    /// `syncIPTablesRules`: the hint chain and, for IPv4, the martian packet
    /// protection rule. kube-proxy creates the same rule; keep them
    /// compatible.
    pub fn sync_rules(&self) -> bool {
        if let Err(err) = self.ensure_chain("mangle", HINT_CHAIN) {
            error!(%err, "Failed to ensure that iptables hint chain exists");
            return false;
        }
        if self.ipv6 {
            return true;
        }
        if let Err(err) = self.ensure_chain("filter", FIREWALL_CHAIN) {
            error!(%err, "Failed to ensure that filter table KUBE-FIREWALL chain exists");
            return false;
        }
        for chain in ["OUTPUT", "INPUT"] {
            if let Err(err) = self.ensure_rule("-I", "filter", chain, &["-j", FIREWALL_CHAIN]) {
                error!(%err, "Failed to ensure that {chain} chain jumps to KUBE-FIREWALL");
                return false;
            }
        }
        // Mitigates https://issue.k8s.io/90259: kube-proxy's `route_localnet`.
        if let Err(err) = self.ensure_rule(
            "-A",
            "filter",
            FIREWALL_CHAIN,
            &[
                "-m",
                "comment",
                "--comment",
                "block incoming localnet connections",
                "--dst",
                "127.0.0.0/8",
                "!",
                "--src",
                "127.0.0.0/8",
                "-m",
                "conntrack",
                "!",
                "--ctstate",
                "RELATED,ESTABLISHED,DNAT",
                "-j",
                "DROP",
            ],
        ) {
            error!(%err, "Failed to ensure rule to drop invalid localhost packets in filter table KUBE-FIREWALL chain");
            return false;
        }
        true
    }

    /// `Monitor`: create the `canary` chain in each of `tables`, poll for its
    /// deletion (a flush) and call `reload` after one. Returns, deleting the
    /// canaries, once `stop` is signalled or its sender is dropped.
    pub fn monitor(
        &self,
        canary: &str,
        tables: &[&str],
        mut reload: impl FnMut(),
        interval: Duration,
        stop: &Receiver<()>,
    ) {
        let stopped = |wait| stop.recv_timeout(wait) != Err(RecvTimeoutError::Timeout);
        loop {
            // `PollImmediateUntil`: the canaries in every table.
            loop {
                let created = tables.iter().all(|table| {
                    self.ensure_chain(table, canary)
                        .inspect_err(|err| {
                            error!(%err, table, chain = canary, "Could not set up iptables canary")
                        })
                        .is_ok()
                });
                if created || stopped(interval) {
                    break;
                }
            }
            // `PollUntil` until stopped or iptables is flushed.
            loop {
                if stopped(interval) {
                    for table in tables {
                        self.delete_chain(table, canary);
                    }
                    return;
                }
                match self.chain_exists(tables[0], canary) {
                    Ok(()) => continue,
                    Err(Some(STATUS_RESOURCE_PROBLEM)) => {
                        warn!(
                            table = tables[0],
                            chain = canary,
                            "Could not check for iptables canary"
                        );
                        continue;
                    }
                    Err(_) => {}
                }
                debug!(table = tables[0], chain = canary, "IPTables canary deleted");
                // Wait for the other canaries to be deleted too before
                // reloading.
                let deadline = Instant::now() + FLUSH_TIMEOUT;
                while tables[1..].iter().any(|table| {
                    matches!(
                        self.chain_exists(table, canary),
                        Ok(()) | Err(Some(STATUS_RESOURCE_PROBLEM))
                    )
                }) {
                    if Instant::now() >= deadline {
                        info!("Inconsistent iptables state detected");
                        break;
                    }
                    std::thread::sleep(FLUSH_POLL);
                }
                break;
            }
            debug!("Reloading after iptables flush");
            reload();
        }
    }
}

/// `initNetworkUtil` for each family in `families` whose iptables is present
/// (`utiliptables.NewBestEffort`): sync the rules and keep them synced from a
/// thread of their own.
pub fn init_network_util_with(families: Vec<Iptables>) {
    let present: Vec<Iptables> = families.into_iter().filter(Iptables::present).collect();
    if present.is_empty() {
        info!("No iptables support on this system; not creating the KUBE-IPTABLES-HINT chain");
        return;
    }
    for client in present {
        let protocol = if client.ipv6 { "IPv6" } else { "IPv4" };
        if !client.sync_rules() {
            info!(
                protocol,
                "Failed to initialize iptables rules; some functionality may be missing."
            );
            continue;
        }
        info!(protocol, "Initialized iptables rules.");
        std::thread::spawn(move || {
            // `wait.NeverStop`: the sender lives as long as the monitor.
            let (_never_stop, stop) = std::sync::mpsc::channel();
            client.monitor(
                CANARY_CHAIN,
                &CANARY_TABLES,
                || {
                    client.sync_rules();
                },
                MONITOR_INTERVAL,
                &stop,
            );
        });
    }
}

/// `if kl.makeIPTablesUtilChains { kl.initNetworkUtil() }` (kubelet.go).
pub async fn init_network_util() {
    let init = tokio::task::spawn_blocking(|| {
        init_network_util_with(vec![
            Iptables::new("iptables", false),
            Iptables::new("ip6tables", true),
        ])
    });
    if let Err(err) = init.await {
        error!(%err, "Failed to initialize iptables rules");
    }
}

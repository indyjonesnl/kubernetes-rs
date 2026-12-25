//! `CleanupLeftovers` of the ipvs proxier
//! (`pkg/proxy/ipvs/proxier.go:656-754`, release-1.35): the ipvs rules, the
//! `kube-ipvs0` device, the iptables chains and the ipsets an ipvs-mode
//! kube-proxy left behind. The proxier itself is not ported (#4455).

use crate::conntrack::netlink_execute_on;
use crate::iptables::{detect_iptables, IpFamily};
use crate::iptables_wait::iptables_command;
use std::process::Command;

/// `defaultDummyDevice` (proxier.go:96).
const DUMMY_DEVICE: &str = "kube-ipvs0";

/// `iptablesJumpChain` (proxier.go:424-439): table, from, to, comment.
const JUMP_CHAINS: [(&str, &str, &str, &str); 9] = [
    (
        "nat",
        "OUTPUT",
        "KUBE-SERVICES",
        "kubernetes service portals",
    ),
    (
        "nat",
        "PREROUTING",
        "KUBE-SERVICES",
        "kubernetes service portals",
    ),
    (
        "nat",
        "POSTROUTING",
        "KUBE-POSTROUTING",
        "kubernetes postrouting rules",
    ),
    (
        "filter",
        "FORWARD",
        "KUBE-FORWARD",
        "kubernetes forwarding rules",
    ),
    (
        "filter",
        "INPUT",
        "KUBE-NODE-PORT",
        "kubernetes health check rules",
    ),
    (
        "filter",
        "INPUT",
        "KUBE-PROXY-FIREWALL",
        "kube-proxy firewall rules",
    ),
    (
        "filter",
        "FORWARD",
        "KUBE-PROXY-FIREWALL",
        "kube-proxy firewall rules",
    ),
    (
        "filter",
        "INPUT",
        "KUBE-IPVS-FILTER",
        "kubernetes ipvs access filter",
    ),
    (
        "filter",
        "OUTPUT",
        "KUBE-IPVS-OUT-FILTER",
        "kubernetes ipvs access filter",
    ),
];

/// `iptablesCleanupChains` (proxier.go:459-474).
const CLEANUP_CHAINS: [(&str, &str); 11] = [
    ("nat", "KUBE-SERVICES"),
    ("nat", "KUBE-POSTROUTING"),
    ("nat", "KUBE-NODE-PORT"),
    ("nat", "KUBE-LOAD-BALANCER"),
    ("nat", "KUBE-MARK-MASQ"),
    ("filter", "KUBE-FORWARD"),
    ("filter", "KUBE-NODE-PORT"),
    ("filter", "KUBE-PROXY-FIREWALL"),
    ("filter", "KUBE-SOURCE-RANGES-FIREWALL"),
    ("filter", "KUBE-IPVS-FILTER"),
    ("filter", "KUBE-IPVS-OUT-FILTER"),
];

/// The set names of `ipsetInfo` (proxier.go:476-500, ipset.go:36-86).
const IPSETS: [&str; 17] = [
    "KUBE-LOOP-BACK",
    "KUBE-CLUSTER-IP",
    "KUBE-EXTERNAL-IP",
    "KUBE-EXTERNAL-IP-LOCAL",
    "KUBE-LOAD-BALANCER",
    "KUBE-LOAD-BALANCER-FW",
    "KUBE-LOAD-BALANCER-LOCAL",
    "KUBE-LOAD-BALANCER-SOURCE-IP",
    "KUBE-LOAD-BALANCER-SOURCE-CIDR",
    "KUBE-NODE-PORT-TCP",
    "KUBE-NODE-PORT-LOCAL-TCP",
    "KUBE-NODE-PORT-UDP",
    "KUBE-NODE-PORT-LOCAL-UDP",
    "KUBE-NODE-PORT-SCTP-HASH",
    "KUBE-NODE-PORT-LOCAL-SCTP-HASH",
    "KUBE-HEALTH-CHECK-NODE-PORT",
    "KUBE-IPVS-IPS",
];

/// `iptablesNotFoundStrings` (pkg/util/iptables/iptables.go:763-783).
const IPTABLES_NOT_FOUND: [&str; 4] = [
    "No chain/target/match by that name",
    "No such file or directory",
    "does a matching rule exist",
    "does not exist",
];

/// `ipset.IsNotFoundError` (pkg/proxy/ipvs/ipset/ipset.go:476-490).
const IPSET_NOT_FOUND: [&str; 2] = ["does not exist", "element is missing"];

/// Run a command: its stdout, or its combined failure text.
type Run<'a> = dyn FnMut(&str, &[&str]) -> Result<String, String> + 'a;

fn run(program: &str, args: &[&str]) -> Result<String, String> {
    let mut command = if program.contains("iptables") {
        iptables_command(program)
    } else {
        Command::new(program)
    };
    let out = command
        .args(args)
        .output()
        .map_err(|e| format!("could not run {program}: {e}"))?;
    if out.status.success() {
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    } else {
        Err(format!(
            "{program}: {}: {}{}",
            out.status,
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        ))
    }
}

/// Log `result`'s error unless it is one of `not_found`; true when logged.
fn failed(result: Result<String, String>, not_found: &[&str], what: &str) -> bool {
    match result {
        Err(e) if !not_found.iter().any(|s| e.contains(s)) => {
            tracing::error!("{what}: {e}");
            true
        }
        _ => false,
    }
}

/// `cleanupIptablesLeftovers` (proxier.go:656-695).
fn cleanup_iptables(iptables: &str, run: &mut Run<'_>) -> bool {
    const WHAT: &str = "Error removing iptables rules in ipvs proxier";
    let mut encountered = false;
    for (table, from, to, comment) in JUMP_CHAINS {
        let args = [
            "-t",
            table,
            "-D",
            from,
            "-m",
            "comment",
            "--comment",
            comment,
            "-j",
            to,
        ];
        encountered |= failed(run(iptables, &args), &IPTABLES_NOT_FOUND, WHAT);
    }
    // Flush every chain before removing any, which removes the links between them.
    for op in ["-F", "-X"] {
        for (table, chain) in CLEANUP_CHAINS {
            let result = run(iptables, &["-t", table, op, chain]);
            encountered |= failed(result, &IPTABLES_NOT_FOUND, WHAT);
        }
    }
    encountered
}

/// `DeleteDummyDevice` (pkg/proxy/ipvs/netlink_linux.go:97-111).
fn delete_dummy_device(run: &mut Run<'_>) -> Result<(), String> {
    let link = match run("ip", &["-details", "link", "show", "dev", DUMMY_DEVICE]) {
        Ok(link) => link,
        Err(e) if e.contains("does not exist") => return Ok(()),
        Err(e) => return Err(format!("error deleting a non-exist dummy device: {e}")),
    };
    if !link
        .lines()
        .any(|l| l.split_whitespace().next() == Some("dummy"))
    {
        return Err("expect dummy device".to_string());
    }
    run("ip", &["link", "del", "dev", DUMMY_DEVICE]).map(drop)
}

/// `cleanupLeftovers` (proxier.go:716-754). `iptables` lists the binary of each
/// supported family (`utiliptables.NewBestEffort`).
fn cleanup_with(
    flush_ipvs: impl FnOnce() -> Result<(), String>,
    iptables: &[String],
    run: &mut Run<'_>,
) -> bool {
    let mut encountered = false;
    if let Err(e) = flush_ipvs() {
        tracing::error!("Error flushing ipvs rules: {e}");
        encountered = true;
    }
    if let Err(e) = delete_dummy_device(run) {
        tracing::error!("Error deleting dummy device {DUMMY_DEVICE} created by ipvs proxier: {e}");
        encountered = true;
    }
    for binary in iptables {
        encountered |= cleanup_iptables(binary, run);
    }
    // After iptables: a set that a rule refers to cannot be deleted.
    if run("ipset", &["--version"]).is_ok() {
        for set in IPSETS {
            let result = run("ipset", &["destroy", set]);
            encountered |= failed(result, &IPSET_NOT_FOUND, "Error removing ipset");
        }
    }
    encountered
}

const NLM_F_REQUEST: u16 = 1;
const NLM_F_ACK: u16 = 4;
/// `genlCtrlID`, `genlCtrlCmdGetFamily` and the family attributes
/// (vendor/github.com/moby/ipvs/constants_linux.go).
const GENL_ID_CTRL: u16 = 0x10;
const CTRL_CMD_GETFAMILY: u8 = 3;
const CTRL_ATTR_FAMILY_ID: u16 = 1;
const CTRL_ATTR_FAMILY_NAME: u16 = 2;
/// `ipvsCmdFlush` (constants_linux.go).
const IPVS_CMD_FLUSH: u8 = 17;
const NLMSG_HDR: usize = 16;
const GENL_HDR: usize = 4;

/// A generic netlink request: `nlmsghdr`, `genlmsghdr`, attributes.
fn genl_request(kind: u16, cmd: u8, seq: u32, attrs: &[u8]) -> Vec<u8> {
    let len = (NLMSG_HDR + GENL_HDR + attrs.len()) as u32;
    let mut req = Vec::with_capacity(len as usize);
    req.extend_from_slice(&len.to_ne_bytes());
    req.extend_from_slice(&kind.to_ne_bytes());
    req.extend_from_slice(&(NLM_F_REQUEST | NLM_F_ACK).to_ne_bytes());
    req.extend_from_slice(&seq.to_ne_bytes());
    req.extend_from_slice(&0u32.to_ne_bytes());
    // cmd, version, reserved.
    req.extend_from_slice(&[cmd, 1, 0, 0]);
    req.extend_from_slice(attrs);
    req
}

/// The `CTRL_ATTR_FAMILY_ID` of a `GETFAMILY` reply's payload.
fn family_id(payload: &[u8]) -> Option<u16> {
    let mut attrs = payload.get(GENL_HDR..)?;
    while attrs.len() >= 4 {
        let len = usize::from(u16::from_ne_bytes([attrs[0], attrs[1]]));
        let kind = u16::from_ne_bytes([attrs[2], attrs[3]]);
        if len < 4 || len > attrs.len() {
            return None;
        }
        if kind == CTRL_ATTR_FAMILY_ID {
            let value = attrs.get(4..6)?;
            return Some(u16::from_ne_bytes([value[0], value[1]]));
        }
        attrs = attrs.get((len + 3) & !3..).unwrap_or_default();
    }
    None
}

/// `ipvs.Flush` (pkg/proxy/ipvs/util/ipvs_linux.go:130-134): look up the
/// `IPVS` generic netlink family and send it a flush.
fn flush() -> Result<(), String> {
    let errno = |e: i32| std::io::Error::from_raw_os_error(e).to_string();
    let name = b"IPVS\0";
    let mut attr = Vec::new();
    attr.extend_from_slice(&((4 + name.len()) as u16).to_ne_bytes());
    attr.extend_from_slice(&CTRL_ATTR_FAMILY_NAME.to_ne_bytes());
    attr.extend_from_slice(name);
    attr.resize((attr.len() + 3) & !3, 0);
    let request = genl_request(GENL_ID_CTRL, CTRL_CMD_GETFAMILY, 1, &attr);
    let (replies, result) = netlink_execute_on(libc::NETLINK_GENERIC, &request, 1);
    result.map_err(errno)?;
    let family = replies
        .iter()
        .find_map(|reply| family_id(reply))
        .ok_or("no family id in the netlink response")?;
    let request = genl_request(family, IPVS_CMD_FLUSH, 2, &[]);
    netlink_execute_on(libc::NETLINK_GENERIC, &request, 2)
        .1
        .map_err(errno)
}

/// `ipvs.CleanupLeftovers` (proxier.go:699-714): true when an error was
/// encountered.
pub fn cleanup_leftovers() -> bool {
    // Without the module there is nothing to clean up, and saying so would
    // only confuse (:700-707).
    if run("modprobe", &["-va", "ip_vs"]).is_err() {
        return false;
    }
    let iptables: Vec<String> = [IpFamily::V4, IpFamily::V6]
        .into_iter()
        .map(|family| detect_iptables(family).0)
        .filter(|binary| run(binary, &["-t", "nat", "-S", "POSTROUTING"]).is_ok())
        .collect();
    cleanup_with(flush, &iptables, &mut run)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Run the cleanup against commands answered by `answer`.
    fn cleanup(answer: impl Fn(&str) -> Result<String, String>) -> (bool, Vec<String>) {
        let mut calls = Vec::new();
        let failed = cleanup_with(
            || Ok(()),
            &["iptables".to_string()],
            &mut |program, args| {
                let call = format!("{program} {}", args.join(" "));
                calls.push(call.clone());
                answer(&call)
            },
        );
        (failed, calls)
    }

    #[test]
    fn removes_the_device_the_chains_and_then_the_sets() {
        let (failed, calls) = cleanup(|call| {
            Ok(if call.contains("link show") {
                "9: kube-ipvs0: <BROADCAST,NOARP>\n    dummy addrgenmode eui64\n".to_string()
            } else {
                String::new()
            })
        });
        assert!(!failed);
        assert_eq!(calls[1], "ip link del dev kube-ipvs0");
        let at = |call: &str| calls.iter().position(|c| c == call).expect("called");
        assert!(at("iptables -t nat -F KUBE-SERVICES") < at("iptables -t nat -X KUBE-SERVICES"));
        assert!(at("iptables -t nat -X KUBE-SERVICES") < at("ipset destroy KUBE-CLUSTER-IP"));
    }

    #[test]
    fn what_is_already_gone_is_not_an_error() {
        let (failed, _) = cleanup(|call| {
            Err(if call.starts_with("ip ") {
                "Device \"kube-ipvs0\" does not exist.".to_string()
            } else if call.starts_with("iptables") {
                "iptables: No chain/target/match by that name.".to_string()
            } else if call.ends_with("--version") {
                return Ok(String::new());
            } else {
                "ipset v7: The set with the given name does not exist".to_string()
            })
        });
        assert!(!failed);
    }

    #[test]
    fn a_device_of_another_type_is_left_and_reported() {
        let (failed, calls) = cleanup(|_| Ok("9: kube-ipvs0:\n    bridge\n".to_string()));
        assert!(failed);
        assert!(!calls.iter().any(|c| c.starts_with("ip link del")));
    }

    #[test]
    fn reads_the_family_id_of_a_reply() {
        let mut payload = vec![1, 1, 0, 0];
        // Family name, padded, then the id.
        payload.extend_from_slice(&9u16.to_ne_bytes());
        payload.extend_from_slice(&CTRL_ATTR_FAMILY_NAME.to_ne_bytes());
        payload.extend_from_slice(b"IPVS\0\0\0\0");
        payload.extend_from_slice(&6u16.to_ne_bytes());
        payload.extend_from_slice(&CTRL_ATTR_FAMILY_ID.to_ne_bytes());
        payload.extend_from_slice(&[29, 0]);
        assert_eq!(family_id(&payload), Some(u16::from_ne_bytes([29, 0])));
        assert_eq!(family_id(&payload[..4]), None);
    }
}

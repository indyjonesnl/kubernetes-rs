//! Stale UDP conntrack entry cleanup.
//!
//! Ported from upstream `pkg/proxy/conntrack` (release-1.35):
//! `cleanup.go` `CleanStaleEntries` (:46), `filterForIPPortNAT` (:175),
//! `filterForPortNAT` (:192), `filter.go` `conntrackFilter.MatchConntrackFlow`
//! and `fake.go` `FakeInterface`.
//!
//! Kubernetes UDP services can be affected by stale conntrack entries that
//! point to endpoints that no longer exist (e.g. DNS to a CoreDNS ClusterIP
//! after a restart keeps hitting the dead pod for the 30s UDP timeout).
//!
//! Deviations, stated explicitly:
//! - The health-check path builds `ServicePortMap` / `EndpointsMap` from the
//!   full slice listing on every sync, but [`clean_stale_entries`] keeps its
//!   already-flattened per-service-port view ([`ServiceConntrackInfo`]),
//!   holding exactly the fields `CleanStaleEntries` reads from `ServicePort`
//!   and `Endpoint`.
//! - Upstream records the `ReconcileConntrackFlows*` Prometheus metrics; this
//!   function returns the number of deleted entries so the caller can.
//! - The netlink-backed `Interface` ([`Conntracker`], conntrack.go) talks
//!   nfnetlink through a raw `libc` socket ([`LibcNetlink`]) instead of
//!   vishvananda/netlink; the wire format is ported from that library's
//!   `conntrack_linux.go` and `nl/nl_linux.go`.

use std::collections::{HashMap, HashSet};
use std::net::IpAddr;
use tracing::{error, trace, warn};

/// `unix.IPPROTO_*` (IANA protocol numbers).
pub const IPPROTO_TCP: u8 = 6;
pub const IPPROTO_UDP: u8 = 17;
pub const IPPROTO_SCTP: u8 = 132;

/// `v1.IPFamily`, mapped to `unix.AF_INET` / `unix.AF_INET6` by `ipFamilyMap`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IpFamily {
    IPv4,
    IPv6,
}

impl IpFamily {
    /// `string(v1.IPFamily)`, the `ip_family` metric label.
    pub fn label(self) -> &'static str {
        match self {
            IpFamily::IPv4 => "IPv4",
            IpFamily::IPv6 => "IPv6",
        }
    }

    pub fn af(self) -> u8 {
        match self {
            IpFamily::IPv4 => 2,
            IpFamily::IPv6 => 10,
        }
    }
}

/// `protocolMap`: `v1.Protocol` to the assigned protocol number (0 if unknown,
/// like a missing Go map key).
pub fn protocol_number(protocol: &str) -> u8 {
    match protocol {
        "TCP" => IPPROTO_TCP,
        "UDP" => IPPROTO_UDP,
        "SCTP" => IPPROTO_SCTP,
        _ => 0,
    }
}

/// One direction of a conntrack flow (`netlink.IPTuple`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IpTuple {
    pub src_ip: Option<IpAddr>,
    pub src_port: u16,
    pub dst_ip: Option<IpAddr>,
    pub dst_port: u16,
    pub protocol: u8,
}

/// `netlink.ConntrackFlow`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConntrackFlow {
    pub forward: IpTuple,
    pub reverse: IpTuple,
}

/// `connectionTuple` of filter.go: unset IP / zero port means "any".
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConnectionTuple {
    pub src_ip: Option<IpAddr>,
    pub src_port: u16,
    pub dst_ip: Option<IpAddr>,
    pub dst_port: u16,
}

/// `conntrackFilter` (filter.go).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConntrackFilter {
    pub protocol: u8,
    pub original: Option<ConnectionTuple>,
    pub reply: Option<ConnectionTuple>,
}

impl ConntrackFilter {
    /// `MatchConntrackFlow` (filter.go:44).
    pub fn matches(&self, flow: &ConntrackFlow) -> bool {
        // return false in case of empty filter
        if self.protocol == 0 && self.original.is_none() && self.reply.is_none() {
            return false;
        }
        if self.protocol != 0 && self.protocol != flow.forward.protocol {
            return false;
        }
        if let Some(o) = &self.original {
            if o.src_ip.is_some() && o.src_ip != flow.forward.src_ip {
                return false;
            }
            if o.dst_ip.is_some() && o.dst_ip != flow.forward.dst_ip {
                return false;
            }
            if o.src_port != 0 && o.src_port != flow.forward.src_port {
                return false;
            }
            if o.dst_port != 0 && o.dst_port != flow.forward.dst_port {
                return false;
            }
        }
        if let Some(r) = &self.reply {
            if r.src_ip.is_some() && r.src_ip != flow.reverse.src_ip {
                return false;
            }
            if r.dst_ip.is_some() && r.dst_ip != flow.reverse.dst_ip {
                return false;
            }
            if r.src_port != 0 && r.src_port != flow.reverse.src_port {
                return false;
            }
            if r.dst_port != 0 && r.dst_port != flow.reverse.dst_port {
                return false;
            }
        }
        true
    }
}

/// `filterForIPPortNAT` (cleanup.go:175): match connections by original
/// destination IP and port plus reply source IP and port.
pub fn filter_for_ip_port_nat(
    orig_dst: IpAddr,
    orig_port_dst: u16,
    reply_src: IpAddr,
    reply_port_src: u16,
    protocol: &str,
) -> ConntrackFilter {
    trace!(%orig_dst, orig_port_dst, %reply_src, reply_port_src, protocol, "Adding conntrack filter for cleanup");
    ConntrackFilter {
        protocol: protocol_number(protocol),
        original: Some(ConnectionTuple {
            dst_ip: Some(orig_dst),
            dst_port: orig_port_dst,
            ..Default::default()
        }),
        reply: Some(ConnectionTuple {
            src_ip: Some(reply_src),
            src_port: reply_port_src,
            ..Default::default()
        }),
    }
}

/// `filterForPortNAT` (cleanup.go:192): match connections by original
/// destination port plus reply source IP and port.
pub fn filter_for_port_nat(
    orig_port_dst: u16,
    reply_src: IpAddr,
    reply_port_src: u16,
    protocol: &str,
) -> ConntrackFilter {
    trace!(orig_port_dst, %reply_src, reply_port_src, protocol, "Adding conntrack filter for cleanup");
    ConntrackFilter {
        protocol: protocol_number(protocol),
        original: Some(ConnectionTuple {
            dst_port: orig_port_dst,
            ..Default::default()
        }),
        reply: Some(ConnectionTuple {
            src_ip: Some(reply_src),
            src_port: reply_port_src,
            ..Default::default()
        }),
    }
}

/// Failure of `Interface.ListEntries` / `ClearEntries`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConntrackError {
    /// `unix.EINTR`: the dump was interrupted and the result is partial.
    Interrupted,
    Other(String),
}

/// `conntrack.Interface` (conntrack.go).
pub trait ConntrackInterface {
    /// Lists the entries of the family. A partial result may accompany
    /// [`ConntrackError::Interrupted`].
    fn list_entries(
        &mut self,
        family: IpFamily,
    ) -> (Vec<ConntrackFlow>, Result<(), ConntrackError>);
    /// Deletes every entry matching any filter; returns the number deleted.
    fn clear_entries(
        &mut self,
        family: IpFamily,
        filters: &[ConntrackFilter],
    ) -> Result<usize, ConntrackError>;
}

/// `FakeInterface` (fake.go): records entries that have been cleared.
#[derive(Debug, Default)]
pub struct FakeConntrack {
    pub entries: Vec<ConntrackFlow>,
}

impl ConntrackInterface for FakeConntrack {
    fn list_entries(
        &mut self,
        _family: IpFamily,
    ) -> (Vec<ConntrackFlow>, Result<(), ConntrackError>) {
        (self.entries.clone(), Ok(()))
    }

    fn clear_entries(
        &mut self,
        _family: IpFamily,
        filters: &[ConntrackFilter],
    ) -> Result<usize, ConntrackError> {
        let before = self.entries.len();
        self.entries
            .retain(|flow| !filters.iter().any(|f| f.matches(flow)));
        Ok(before - self.entries.len())
    }
}

/// A serving-relevant endpoint (`proxy.Endpoint`: `IsServing`, `IP`, `Port`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndpointInfo {
    pub ip: IpAddr,
    pub port: u16,
    pub serving: bool,
}

/// One Service port as `CleanStaleEntries` reads it from `ServicePortMap` and
/// `EndpointsMap[svcName]`.
#[derive(Debug, Clone)]
pub struct ServiceConntrackInfo {
    /// `svc.Protocol()`: "TCP", "UDP" or "SCTP".
    pub protocol: String,
    pub port: u16,
    pub cluster_ip: IpAddr,
    pub load_balancer_ips: Vec<IpAddr>,
    pub external_ips: Vec<IpAddr>,
    /// 0 when the port has no NodePort.
    pub node_port: u16,
    pub endpoints: Vec<EndpointInfo>,
}

/// `CleanStaleEntries` (cleanup.go:46): scans the conntrack table and removes
/// UDP entries for a service that do not correspond to a serving endpoint.
/// Returns the number of deleted entries (upstream feeds this to
/// `ReconcileConntrackFlowsDeletedEntriesTotal`).
pub fn clean_stale_entries<C: ConntrackInterface + ?Sized>(
    ct: &mut C,
    ip_family: IpFamily,
    services: &[ServiceConntrackInfo],
) -> usize {
    let start = std::time::Instant::now();
    trace!(?ip_family, "Started to reconcile conntrack entries");
    let (entries, list_result) = ct.list_entries(ip_family);
    match list_result {
        Ok(()) => {}
        Err(ConntrackError::Interrupted) => {
            warn!("received a partial result, continuing to clean with partial result");
        }
        Err(e) => {
            error!(error = ?e, "Failed to list conntrack entries");
            return 0;
        }
    }

    // service IPs (ClusterIP, LoadBalancerIPs, ExternalIPs) and Service Port ->
    // serving endpoints (IP and Port).
    let mut service_ip_endpoints: HashMap<(IpAddr, u16), HashSet<(IpAddr, u16)>> = HashMap::new();
    // service NodePort -> serving endpoints.
    let mut service_node_port_endpoints: HashMap<u16, HashSet<(IpAddr, u16)>> = HashMap::new();

    for svc in services {
        // we are only interested in UDP services
        if svc.protocol != "UDP" {
            continue;
        }
        // We map all the serving endpoints of the service and clear all the
        // conntrack entries destined for the service that are not DNATed to
        // these endpoints. Traffic policies, topology and terminating status
        // are deliberately not considered (cleanup.go:71-77).
        let endpoints: HashSet<(IpAddr, u16)> = svc
            .endpoints
            .iter()
            .filter(|e| e.serving)
            .map(|e| (e.ip, e.port))
            .collect();

        // a Service without endpoints does not require cleaning its entries.
        if endpoints.is_empty() {
            continue;
        }

        service_ip_endpoints.insert((svc.cluster_ip, svc.port), endpoints.clone());
        for ip in &svc.load_balancer_ips {
            service_ip_endpoints.insert((*ip, svc.port), endpoints.clone());
        }
        for ip in &svc.external_ips {
            service_ip_endpoints.insert((*ip, svc.port), endpoints.clone());
        }
        if svc.node_port != 0 {
            service_node_port_endpoints.insert(svc.node_port, endpoints);
        }
    }

    let mut filters = Vec::new();
    for entry in &entries {
        // we only deal with UDP protocol entries
        if entry.forward.protocol != IPPROTO_UDP {
            continue;
        }
        let orig_dst = entry.forward.dst_ip; // match Service IP
        let orig_port_dst = entry.forward.dst_port; // match Service Port
        let reply_src = entry.reverse.src_ip; // match Serving Endpoint IP
        let reply_port_src = entry.reverse.src_port; // match Serving Endpoint Port

        // A flow without a reply source IP cannot be attributed to a serving
        // endpoint. Upstream would build a filter with a nil reply IP (which
        // matches any); we skip it instead so that cannot over-delete.
        let Some(reply_src) = reply_src else {
            continue;
        };

        // original destination is a service IP:port and the reply source is not
        // a serving endpoint of the service: clear the entry. (A flow with no
        // original destination IP, as for *:NodePort, never matches here.)
        if let Some(endpoints) =
            orig_dst.and_then(|d| service_ip_endpoints.get(&(d, orig_port_dst)))
        {
            if !endpoints.contains(&(reply_src, reply_port_src)) {
                filters.push(filter_for_ip_port_nat(
                    orig_dst.expect("matched above"),
                    orig_port_dst,
                    reply_src,
                    reply_port_src,
                    "UDP",
                ));
            }
        }
        // original destination port is a NodePort and the reply source is not
        // a serving endpoint of the service: clear the entry.
        if let Some(endpoints) = service_node_port_endpoints.get(&orig_port_dst) {
            if !endpoints.contains(&(reply_src, reply_port_src)) {
                filters.push(filter_for_port_nat(
                    orig_port_dst,
                    reply_src,
                    reply_port_src,
                    "UDP",
                ));
            }
        }
    }

    let n = match ct.clear_entries(ip_family, &filters) {
        Ok(n) => n,
        Err(e) => {
            error!(error = ?e, ?ip_family, "Failed to clear all conntrack entries");
            0
        }
    };
    // ReconcileConntrackFlowsLatency / ...DeletedEntriesTotal
    // (cleanup.go:157-158); not recorded on the early list-failure return.
    let m = crate::serve_metrics::kube_proxy_metrics();
    let label = ip_family.label();
    m.reconcile_conntrack_flows_latency
        .with_label_values(&[label])
        .observe(start.elapsed().as_secs_f64());
    m.reconcile_conntrack_flows_deleted_entries_total
        .with_label_values(&[label])
        .inc_by(n as u64);
    n
}

// ---------------------------------------------------------------------------
// netlink-backed Interface (pkg/proxy/conntrack/conntrack.go)
// ---------------------------------------------------------------------------

/// `unix.EINTR`; vishvananda/netlink's `ErrDumpInterrupted` is this errno.
const EINTR: i32 = 4;
/// `unix.ENOENT` (`fs.ErrNotExist`): the flow was already deleted.
const ENOENT: i32 = 2;
/// `util.MaxAttemptsEINTR` (`wait.Backoff{Steps: 5}`, proxy/util/utils_linux.go:30).
pub const MAX_ATTEMPTS_EINTR: usize = 5;

const NETLINK_NETFILTER: i32 = 12;
const NFNL_SUBSYS_CTNETLINK: u16 = 1;
const IPCTNL_MSG_CT_GET: u16 = 1;
const IPCTNL_MSG_CT_DELETE: u16 = 2;
const NLM_F_REQUEST: u16 = 0x1;
const NLM_F_MULTI: u16 = 0x2;
const NLM_F_ACK: u16 = 0x4;
const NLM_F_DUMP_INTR: u16 = 0x10;
/// `NLM_F_ROOT | NLM_F_MATCH`.
const NLM_F_DUMP: u16 = 0x300;
const NLMSG_ERROR: u16 = 2;
const NLMSG_DONE: u16 = 3;
const NLMSG_HDRLEN: usize = 16;
const NFGENMSG_LEN: usize = 4;
const NLA_HDRLEN: usize = 4;
const NLA_TYPE_MASK: u16 = 0x3fff;

const CTA_TUPLE_ORIG: u16 = 1;
const CTA_TUPLE_REPLY: u16 = 2;
const CTA_TUPLE_IP: u16 = 1;
const CTA_TUPLE_PROTO: u16 = 2;
const CTA_IP_V4_SRC: u16 = 1;
const CTA_IP_V4_DST: u16 = 2;
const CTA_IP_V6_SRC: u16 = 3;
const CTA_IP_V6_DST: u16 = 4;
const CTA_PROTO_NUM: u16 = 1;
const CTA_PROTO_SRC_PORT: u16 = 2;
const CTA_PROTO_DST_PORT: u16 = 3;

fn nl_align(len: usize) -> usize {
    (len + 3) & !3
}

/// `newConntrackRequest` (conntrack_linux.go:198): an nlmsghdr plus the
/// netfilter header, followed by `payload` (the raw attributes of a flow for a
/// delete, nothing for a dump).
pub fn conntrack_request(
    family: IpFamily,
    operation: u16,
    flags: u16,
    seq: u32,
    payload: &[u8],
) -> Vec<u8> {
    let len = NLMSG_HDRLEN + NFGENMSG_LEN + payload.len();
    let mut m = Vec::with_capacity(len);
    m.extend_from_slice(&(len as u32).to_ne_bytes());
    m.extend_from_slice(&((NFNL_SUBSYS_CTNETLINK << 8) | operation).to_ne_bytes());
    m.extend_from_slice(&(NLM_F_REQUEST | flags).to_ne_bytes());
    m.extend_from_slice(&seq.to_ne_bytes());
    m.extend_from_slice(&0u32.to_ne_bytes()); // pid: the kernel
    m.push(family.af()); // nfgen_family
    m.push(0); // NFNETLINK_V0
    m.extend_from_slice(&0u16.to_be_bytes()); // res_id
    m.extend_from_slice(payload);
    m
}

/// Iterate the netlink attributes of `buf` as `(type without flags, value)`.
fn nlas(buf: &[u8]) -> Vec<(u16, &[u8])> {
    let mut out = Vec::new();
    let mut off = 0;
    while off + NLA_HDRLEN <= buf.len() {
        let len = u16::from_ne_bytes([buf[off], buf[off + 1]]) as usize;
        let ty = u16::from_ne_bytes([buf[off + 2], buf[off + 3]]) & NLA_TYPE_MASK;
        if len < NLA_HDRLEN || off + len > buf.len() {
            break;
        }
        out.push((ty, &buf[off + NLA_HDRLEN..off + len]));
        off += nl_align(len);
    }
    out
}

fn ip_from_bytes(v: &[u8]) -> Option<IpAddr> {
    match v.len() {
        4 => Some(IpAddr::from(<[u8; 4]>::try_from(v).ok()?)),
        16 => Some(IpAddr::from(<[u8; 16]>::try_from(v).ok()?)),
        _ => None,
    }
}

/// `parseIpTuple` (conntrack_linux.go:416): one direction of a flow. Ports are
/// only read for TCP and UDP, as upstream does.
fn parse_tuple(buf: &[u8]) -> IpTuple {
    let mut t = IpTuple::default();
    let mut proto_attrs: &[u8] = &[];
    for (ty, v) in nlas(buf) {
        match ty {
            CTA_TUPLE_IP => {
                for (ity, iv) in nlas(v) {
                    match ity {
                        CTA_IP_V4_SRC | CTA_IP_V6_SRC => t.src_ip = ip_from_bytes(iv),
                        CTA_IP_V4_DST | CTA_IP_V6_DST => t.dst_ip = ip_from_bytes(iv),
                        _ => {}
                    }
                }
            }
            CTA_TUPLE_PROTO => proto_attrs = v,
            _ => {}
        }
    }
    let attrs = nlas(proto_attrs);
    if let Some((_, v)) = attrs.iter().find(|(ty, _)| *ty == CTA_PROTO_NUM) {
        t.protocol = v.first().copied().unwrap_or(0);
    }
    if t.protocol == IPPROTO_TCP || t.protocol == IPPROTO_UDP {
        let be16 = |v: &[u8]| v.get(..2).map_or(0, |b| u16::from_be_bytes([b[0], b[1]]));
        for (ty, v) in attrs {
            match ty {
                CTA_PROTO_SRC_PORT => t.src_port = be16(v),
                CTA_PROTO_DST_PORT => t.dst_port = be16(v),
                _ => {}
            }
        }
    }
    t
}

/// `parseRawData` (conntrack_linux.go:624) for the fields kube-proxy reads:
/// the original and reply tuples of a dumped message (`data` starts at the
/// netfilter header).
pub fn parse_flow(data: &[u8]) -> ConntrackFlow {
    let mut flow = ConntrackFlow::default();
    for (ty, v) in nlas(data.get(NFGENMSG_LEN..).unwrap_or(&[])) {
        match ty {
            CTA_TUPLE_ORIG => flow.forward = parse_tuple(v),
            CTA_TUPLE_REPLY => flow.reverse = parse_tuple(v),
            _ => {}
        }
    }
    flow
}

/// Result of feeding one `recv` buffer to [`collect_replies`].
#[derive(Debug, PartialEq, Eq)]
pub enum Replies {
    /// More messages are expected.
    More,
    /// `NLMSG_DONE`, an ACK, or a single non-multipart reply.
    Done,
}

/// The receive loop of `NetlinkRequest.Execute` (nl_linux.go): append each
/// message body (netfilter header included) for `seq` to `msgs`; an
/// `NLMSG_ERROR` carries `-errno` (0 is an ACK); `NLM_F_DUMP_INTR` marks the
/// dump partial.
pub fn collect_replies(
    buf: &[u8],
    seq: u32,
    msgs: &mut Vec<Vec<u8>>,
    dump_intr: &mut bool,
) -> Result<Replies, i32> {
    let mut off = 0;
    while off + NLMSG_HDRLEN <= buf.len() {
        let len = u32::from_ne_bytes(buf[off..off + 4].try_into().unwrap()) as usize;
        let ty = u16::from_ne_bytes(buf[off + 4..off + 6].try_into().unwrap());
        let flags = u16::from_ne_bytes(buf[off + 6..off + 8].try_into().unwrap());
        let msg_seq = u32::from_ne_bytes(buf[off + 8..off + 12].try_into().unwrap());
        if len < NLMSG_HDRLEN || off + len > buf.len() {
            break;
        }
        let body = &buf[off + NLMSG_HDRLEN..off + len];
        off += nl_align(len);
        if msg_seq != seq {
            continue;
        }
        if flags & NLM_F_DUMP_INTR != 0 {
            *dump_intr = true;
        }
        match ty {
            NLMSG_DONE => return Ok(Replies::Done),
            NLMSG_ERROR => {
                let errno = body
                    .get(..4)
                    .map_or(0, |b| i32::from_ne_bytes([b[0], b[1], b[2], b[3]]));
                return if errno == 0 {
                    Ok(Replies::Done)
                } else {
                    Err(-errno)
                };
            }
            _ => {
                msgs.push(body.to_vec());
                if flags & NLM_F_MULTI == 0 {
                    return Ok(Replies::Done);
                }
            }
        }
    }
    Ok(Replies::More)
}

/// `netlinkHandler` (conntrack.go:38): what `Conntracker` needs from netlink.
/// `Err(errno)`; for a dump interrupted by a table change the partial
/// messages accompany `Err(EINTR)` (`ErrDumpInterrupted`).
pub trait NetlinkHandler {
    /// Dump the conntrack table of `family` (`ConntrackTableList`): one raw
    /// message per flow.
    fn dump(&mut self, family: IpFamily) -> (Vec<Vec<u8>>, Result<(), i32>);
    /// Delete the flow whose dumped message is `dumped`.
    fn delete(&mut self, family: IpFamily, dumped: &[u8]) -> Result<(), i32>;
}

/// `conntracker` (conntrack.go:46): `Interface` over a [`NetlinkHandler`].
pub struct Conntracker<H: NetlinkHandler> {
    handler: H,
}

impl<H: NetlinkHandler> Conntracker<H> {
    pub fn with_handler(handler: H) -> Self {
        Self { handler }
    }

    /// The underlying handler (for inspection in tests).
    pub fn handler(&self) -> &H {
        &self.handler
    }
}

/// `New()` (conntrack.go:56): the kernel-backed implementation.
pub fn new_conntracker() -> Conntracker<LibcNetlink> {
    Conntracker::with_handler(LibcNetlink::default())
}

fn to_error(errno: i32) -> ConntrackError {
    if errno == EINTR {
        ConntrackError::Interrupted
    } else {
        ConntrackError::Other(format!("netlink error: errno {errno}"))
    }
}

impl<H: NetlinkHandler> ConntrackInterface for Conntracker<H> {
    /// `ListEntries` (conntrack.go:66): retried on EINTR up to
    /// [`MAX_ATTEMPTS_EINTR`] times; the last (possibly partial) result is
    /// returned with its error.
    fn list_entries(
        &mut self,
        family: IpFamily,
    ) -> (Vec<ConntrackFlow>, Result<(), ConntrackError>) {
        let mut flows = Vec::new();
        let mut result = Ok(());
        for _ in 0..MAX_ATTEMPTS_EINTR {
            let (msgs, r) = self.handler.dump(family);
            flows = msgs.iter().map(|m| parse_flow(m)).collect();
            result = r;
            if !matches!(result, Err(EINTR)) {
                break;
            }
        }
        (flows, result.map_err(to_error))
    }

    /// `ClearEntries` (conntrack.go:77) over `ConntrackDeleteFilters`
    /// (conntrack_linux.go:161): dump, delete every flow matching any filter
    /// (`ENOENT` counts as deleted), retry the whole thing on EINTR with the
    /// count accumulating.
    fn clear_entries(
        &mut self,
        family: IpFamily,
        filters: &[ConntrackFilter],
    ) -> Result<usize, ConntrackError> {
        if filters.is_empty() {
            trace!("no conntrack filters provided");
            return Ok(0);
        }
        let mut n = 0;
        let mut err: Option<ConntrackError> = None;
        for _ in 0..MAX_ATTEMPTS_EINTR {
            let (msgs, dump_result) = self.handler.dump(family);
            let mut attempt_err = match dump_result {
                Ok(()) => None,
                Err(EINTR) => Some(ConntrackError::Interrupted),
                // A hard dump failure: nothing to delete (returns `0, err`).
                Err(e) => {
                    err = Some(to_error(e));
                    break;
                }
            };
            let mut failed = 0;
            for dumped in &msgs {
                let flow = parse_flow(dumped);
                if filters.iter().any(|f| f.matches(&flow)) {
                    match self.handler.delete(family, dumped) {
                        Ok(()) | Err(ENOENT) => n += 1,
                        Err(_) => failed += 1,
                    }
                }
            }
            if failed > 0 {
                attempt_err = Some(ConntrackError::Other(format!(
                    "failed to delete {failed} conntrack flows with {} filters",
                    filters.len()
                )));
            }
            let retry = attempt_err == Some(ConntrackError::Interrupted);
            err = attempt_err;
            if !retry {
                break;
            }
        }
        match err {
            None => Ok(n),
            Some(ConntrackError::Interrupted) => Err(ConntrackError::Interrupted),
            Some(e) => Err(ConntrackError::Other(format!(
                "error deleting conntrack entries ({n} deleted), error: {e:?}"
            ))),
        }
    }
}

/// [`NetlinkHandler`] over a raw `NETLINK_NETFILTER` socket, one socket per
/// request like `NetlinkRequest.Execute`.
#[derive(Debug, Default)]
pub struct LibcNetlink {
    seq: u32,
}

struct Fd(i32);

impl Drop for Fd {
    fn drop(&mut self) {
        // SAFETY: `self.0` is a descriptor this struct owns and closes once.
        unsafe { libc::close(self.0) };
    }
}

impl LibcNetlink {
    fn execute(
        &mut self,
        family: IpFamily,
        op: u16,
        flags: u16,
        payload: &[u8],
    ) -> (Vec<Vec<u8>>, Result<(), i32>) {
        self.seq = self.seq.wrapping_add(1);
        let seq = self.seq;
        netlink_execute(&conntrack_request(family, op, flags, seq, payload), seq)
    }
}

/// One `NETLINK_NETFILTER` round trip (`NetlinkRequest.Execute`,
/// nl_linux.go): send `req` on a fresh socket and collect the replies to
/// `seq`.
pub(crate) fn netlink_execute(req: &[u8], seq: u32) -> (Vec<Vec<u8>>, Result<(), i32>) {
    netlink_execute_on(NETLINK_NETFILTER, req, seq)
}

/// [`netlink_execute`] on a socket of the given netlink `protocol`.
pub(crate) fn netlink_execute_on(
    protocol: i32,
    req: &[u8],
    seq: u32,
) -> (Vec<Vec<u8>>, Result<(), i32>) {
    let mut msgs = Vec::new();
    let last_errno = || {
        std::io::Error::last_os_error()
            .raw_os_error()
            .unwrap_or(libc::EIO)
    };
    // SAFETY: plain socket(2); the descriptor is wrapped in `Fd` below.
    let raw = unsafe {
        libc::socket(
            libc::AF_NETLINK,
            libc::SOCK_RAW | libc::SOCK_CLOEXEC,
            protocol,
        )
    };
    if raw < 0 {
        return (msgs, Err(last_errno()));
    }
    let fd = Fd(raw);
    let timeout = libc::timeval {
        tv_sec: 10,
        tv_usec: 0,
    };
    // SAFETY: `timeout` outlives the call and the length matches its type.
    unsafe {
        libc::setsockopt(
            fd.0,
            libc::SOL_SOCKET,
            libc::SO_RCVTIMEO,
            &timeout as *const libc::timeval as *const libc::c_void,
            std::mem::size_of::<libc::timeval>() as libc::socklen_t,
        );
    }
    // SAFETY: sockaddr_nl is plain old data; zero is a valid "any pid,
    // no groups" address once the family is set.
    let mut addr: libc::sockaddr_nl = unsafe { std::mem::zeroed() };
    addr.nl_family = libc::AF_NETLINK as libc::sa_family_t;
    // SAFETY: `addr` is a valid sockaddr_nl of the given size.
    let rc = unsafe {
        libc::bind(
            fd.0,
            &addr as *const libc::sockaddr_nl as *const libc::sockaddr,
            std::mem::size_of::<libc::sockaddr_nl>() as libc::socklen_t,
        )
    };
    if rc < 0 {
        return (msgs, Err(last_errno()));
    }
    // SAFETY: `req` is a live buffer of `req.len()` bytes; `addr` is the
    // kernel address (pid 0).
    let sent = unsafe {
        libc::sendto(
            fd.0,
            req.as_ptr() as *const libc::c_void,
            req.len(),
            0,
            &addr as *const libc::sockaddr_nl as *const libc::sockaddr,
            std::mem::size_of::<libc::sockaddr_nl>() as libc::socklen_t,
        )
    };
    if sent < 0 {
        return (msgs, Err(last_errno()));
    }
    let mut buf = vec![0u8; 64 * 1024];
    let mut dump_intr = false;
    loop {
        // SAFETY: `buf` is a live writable buffer of `buf.len()` bytes.
        let n = unsafe { libc::recv(fd.0, buf.as_mut_ptr() as *mut libc::c_void, buf.len(), 0) };
        if n < 0 {
            return (msgs, Err(last_errno()));
        }
        match collect_replies(&buf[..n as usize], seq, &mut msgs, &mut dump_intr) {
            Ok(Replies::More) => {}
            Ok(Replies::Done) => {
                return (msgs, if dump_intr { Err(EINTR) } else { Ok(()) });
            }
            Err(errno) => return (msgs, Err(errno)),
        }
    }
}

impl NetlinkHandler for LibcNetlink {
    fn dump(&mut self, family: IpFamily) -> (Vec<Vec<u8>>, Result<(), i32>) {
        self.execute(family, IPCTNL_MSG_CT_GET, NLM_F_DUMP, &[])
    }

    fn delete(&mut self, family: IpFamily, dumped: &[u8]) -> Result<(), i32> {
        let attrs = dumped.get(NFGENMSG_LEN..).unwrap_or(&[]);
        self.execute(family, IPCTNL_MSG_CT_DELETE, NLM_F_ACK, attrs)
            .1
    }
}

// ---------------------------------------------------------------------------
// ServicePortMap / EndpointsMap view for CleanStaleEntries
// ---------------------------------------------------------------------------

fn parse_ips(ips: &[String], family: IpFamily) -> Vec<IpAddr> {
    ips.iter()
        .filter_map(|s| s.trim().parse::<IpAddr>().ok())
        .filter(|ip| ip.is_ipv4() == (family == IpFamily::IPv4))
        .collect()
}

/// The per-service-port view [`clean_stale_entries`] reads, computed from the
/// listed objects the way `ServicePortMap` (`newBaseServiceInfo`,
/// serviceport.go:176-253) and `EndpointsMap` (`addEndpoints`,
/// endpointslicecache.go:204-243) would hold it for `family`.
pub fn service_conntrack_infos(
    services: &[kubernetes_rs_common::resources::Service],
    slices: &[kubernetes_rs_common::resources::EndpointSlice],
    family: IpFamily,
) -> Vec<ServiceConntrackInfo> {
    use crate::iptables::{cluster_ip_for_family, IpFamily as IptFamily};
    use kubernetes_rs_common::resources::ServiceType;
    let ipt_family = match family {
        IpFamily::IPv4 => IptFamily::V4,
        IpFamily::IPv6 => IptFamily::V6,
    };
    let address_type = family.label();
    let mut out = Vec::new();
    for svc in services {
        // ShouldSkipService (proxy/util/utils.go:55-67) and the per-family
        // ClusterIP lookup (a Service without one is not tracked).
        if svc.spec.service_type == Some(ServiceType::ExternalName) {
            continue;
        }
        let Some(cluster_ip) =
            cluster_ip_for_family(svc, ipt_family).and_then(|ip| ip.parse::<IpAddr>().ok())
        else {
            continue;
        };
        let namespace = svc.metadata.namespace.as_deref().unwrap_or("");
        let external_ips = parse_ips(svc.spec.external_ips.as_deref().unwrap_or(&[]), family);
        // IsVIPMode: ipMode unset or "VIP"; only `ip` entries count.
        let lb_ips: Vec<String> = svc
            .status
            .as_ref()
            .and_then(|s| s.load_balancer.as_ref())
            .map(|lb| {
                lb.ingress
                    .iter()
                    .filter(|i| i.ip_mode.as_deref().is_none_or(|m| m == "VIP"))
                    .filter_map(|i| i.ip.clone())
                    .collect()
            })
            .unwrap_or_default();
        let load_balancer_ips = parse_ips(&lb_ips, family);
        for port in &svc.spec.ports {
            let port_name = port.name.as_deref().unwrap_or("");
            let mut endpoints: Vec<EndpointInfo> = Vec::new();
            for slice in slices {
                if slice.address_type != address_type
                    || slice.metadata.namespace.as_deref().unwrap_or("") != namespace
                    || slice
                        .metadata
                        .labels
                        .as_ref()
                        .and_then(|l| l.get("kubernetes.io/service-name"))
                        .map(String::as_str)
                        != Some(svc.metadata.name.as_str())
                {
                    continue;
                }
                for sp in &slice.ports {
                    // endpointInfoByServicePort: name + protocol key, a zero
                    // port number is ignored.
                    let Some(num) = sp.port.filter(|n| *n > 0 && *n <= i32::from(u16::MAX)) else {
                        continue;
                    };
                    if sp.name.as_deref().unwrap_or("") != port_name || sp.protocol != port.protocol
                    {
                        continue;
                    }
                    for ep in &slice.endpoints {
                        let Some(addr) =
                            ep.addresses.first().and_then(|a| a.parse::<IpAddr>().ok())
                        else {
                            continue;
                        };
                        let info = EndpointInfo {
                            ip: addr,
                            port: num as u16,
                            // serving := Conditions.Serving == nil || *Serving
                            serving: ep
                                .conditions
                                .as_ref()
                                .and_then(|c| c.serving)
                                .unwrap_or(true),
                        };
                        if !endpoints
                            .iter()
                            .any(|e| e.ip == info.ip && e.port == info.port)
                        {
                            endpoints.push(info);
                        }
                    }
                }
            }
            // Validation bounds `port` to 1-65535; anything else cannot have
            // a conntrack entry.
            let Ok(service_port) = u16::try_from(port.port) else {
                continue;
            };
            out.push(ServiceConntrackInfo {
                protocol: port.protocol.clone(),
                port: service_port,
                cluster_ip,
                load_balancer_ips: load_balancer_ips.clone(),
                external_ips: external_ips.clone(),
                node_port: u16::try_from(port.node_port.unwrap_or(0)).unwrap_or(0),
                endpoints,
            });
        }
    }
    out
}

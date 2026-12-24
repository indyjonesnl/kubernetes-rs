//! Port of `pkg/proxy/util/nfacct` (release-1.35): the netfilter accounting
//! (`NFNL_SUBSYS_ACCT`) counters behind the two `kubeproxy_iptables_*_packets_total`
//! metrics. Upstream builds its requests with vishvananda/netlink; here they
//! go over the same raw `libc` socket as conntrack.rs.

use crate::conntrack::netlink_execute;

/// `MaxLength` (nfacct_linux.go:37): the longest counter name.
pub const MAX_LENGTH: usize = 31;

/// `NFNL_MSG_ACCT_NEW` / `NFNL_MSG_ACCT_GET` (nfacct_linux.go:42-47).
pub const CMD_NEW: u16 = 0;
pub const CMD_GET: u16 = 1;

/// `NFACCT_NAME` / `NFACCT_PKTS` / `NFACCT_BYTES` (nfacct_linux.go:52-59).
const ATTR_NAME: u16 = 1;
const ATTR_PACKETS: u16 = 2;
const ATTR_BYTES: u16 = 3;

const NFNL_SUBSYS_ACCT: u16 = 7;
const NLM_F_REQUEST: u16 = 0x1;
const NLM_F_ACK: u16 = 0x4;
const NLM_F_DUMP: u16 = 0x300;
const NLM_F_CREATE: u16 = 0x400;
const AF_NETLINK: u8 = 16;
const NLMSG_HDRLEN: usize = 16;
const NFGENMSG_LEN: usize = 4;
const NLA_HDRLEN: usize = 4;

const ENOENT: i32 = 2;
const EINTR: i32 = 4;
const EBUSY: i32 = 16;

/// `IPTablesCTStateInvalidDroppedNFAcctCounter` (metrics.go:155).
pub const CT_STATE_INVALID_DROPPED_COUNTER: &str = "ct_state_invalid_dropped_pkts";
/// `LocalhostNodePortAcceptedNFAcctCounter` (metrics.go:285).
pub const LOCALHOST_NODEPORT_ACCEPTED_COUNTER: &str = "localhost_nps_accepted_pkts";
/// The keys of `proxier.nfAcctCounters` (proxier.go:303-306).
pub const PROXY_COUNTERS: [&str; 2] = [
    CT_STATE_INVALID_DROPPED_COUNTER,
    LOCALHOST_NODEPORT_ACCEPTED_COUNTER,
];

/// `Counter` (nfacct.go:20).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Counter {
    pub name: String,
    pub packets: u64,
    pub bytes: u64,
}

/// The errors of nfacct_linux.go:165-184.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    ObjectNotFound,
    ObjectAlreadyExists,
    NameExceedsMaxLength,
    EmptyName,
    NotSupported,
    Unexpected(String),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ObjectNotFound => f.write_str("object not found"),
            Self::ObjectAlreadyExists => f.write_str("object already exists"),
            Self::NameExceedsMaxLength => write!(
                f,
                "object name exceeds the maximum allowed length of {MAX_LENGTH} characters"
            ),
            Self::EmptyName => f.write_str("object name cannot be empty"),
            Self::NotSupported => f.write_str("nfacct sub-system not available"),
            Self::Unexpected(cause) => write!(f, "unexpected error: {cause}"),
        }
    }
}

impl std::error::Error for Error {}

/// `handleError` (nfacct_linux.go:173).
fn handle_errno(errno: i32) -> Error {
    match errno {
        ENOENT => Error::ObjectNotFound,
        EBUSY => Error::ObjectAlreadyExists,
        _ => Error::Unexpected(std::io::Error::from_raw_os_error(errno).to_string()),
    }
}

/// `Interface` (nfacct.go:27).
pub trait Interface: Send {
    /// Create the counter `name` unless it exists.
    fn ensure(&mut self, name: &str) -> Result<(), Error>;
    /// Create the counter `name`; an existing one is an error.
    fn add(&mut self, name: &str) -> Result<(), Error>;
    fn get(&mut self, name: &str) -> Result<Counter, Error>;
    /// All counters; after an interrupted dump, those received plus the
    /// error.
    fn list(&mut self) -> (Vec<Counter>, Result<(), Error>);
}

/// `handler` (handler.go:28): one `NFNL_SUBSYS_ACCT` request. `attrs` are the
/// netlink attributes after the netfilter header; the replies start at that
/// header.
pub trait Handler: Send {
    fn execute(&mut self, cmd: u16, flags: u16, attrs: &[u8]) -> Reply;
}

/// The replies and the errno of a request; an interrupted dump has both.
pub type Reply = (Vec<Vec<u8>>, Result<(), i32>);

/// `netlinkHandler` (handler.go:43).
#[derive(Debug, Default)]
pub struct NetlinkHandler {
    seq: u32,
}

/// `newRequest` (handler.go:61): the nlmsghdr, the netfilter generic header
/// and the attributes.
fn request(cmd: u16, flags: u16, seq: u32, attrs: &[u8]) -> Vec<u8> {
    let len = NLMSG_HDRLEN + NFGENMSG_LEN + attrs.len();
    let mut m = Vec::with_capacity(len);
    m.extend_from_slice(&(len as u32).to_ne_bytes());
    m.extend_from_slice(&((NFNL_SUBSYS_ACCT << 8) | cmd).to_ne_bytes());
    m.extend_from_slice(&flags.to_ne_bytes());
    m.extend_from_slice(&seq.to_ne_bytes());
    m.extend_from_slice(&0u32.to_ne_bytes()); // pid: the kernel
    m.extend_from_slice(&[AF_NETLINK, 0, 0, 0]); // family, version, res_id
    m.extend_from_slice(attrs);
    m
}

impl Handler for NetlinkHandler {
    fn execute(&mut self, cmd: u16, flags: u16, attrs: &[u8]) -> Reply {
        self.seq = self.seq.wrapping_add(1);
        netlink_execute(&request(cmd, flags, self.seq, attrs), self.seq)
    }
}

/// `NFACCT_NAME` as a zero-terminated, 4-byte aligned attribute.
fn name_attr(name: &str) -> Vec<u8> {
    let len = NLA_HDRLEN + name.len() + 1;
    let mut a = Vec::with_capacity((len + 3) & !3);
    a.extend_from_slice(&(len as u16).to_ne_bytes());
    a.extend_from_slice(&ATTR_NAME.to_ne_bytes());
    a.extend_from_slice(name.as_bytes());
    a.resize((len + 3) & !3, 0);
    a
}

/// `runner` (nfacct_linux.go:62).
#[derive(Debug)]
pub struct Runner<H> {
    handler: H,
}

/// `New` (nfacct_linux.go:69): fails when the kernel has no nfacct subsystem.
pub fn new() -> Result<Runner<NetlinkHandler>, Error> {
    let mut runner = Runner::with_handler(NetlinkHandler::default());
    match runner.get("IMayExist") {
        Ok(_) | Err(Error::ObjectNotFound) => Ok(runner),
        Err(_) => Err(Error::NotSupported),
    }
}

impl<H: Handler> Runner<H> {
    /// `newInternal` (nfacct_linux.go:89).
    pub fn with_handler(handler: H) -> Self {
        Self { handler }
    }
}

impl<H: Handler> Interface for Runner<H> {
    fn ensure(&mut self, name: &str) -> Result<(), Error> {
        match self.get(name) {
            Ok(_) => Ok(()),
            Err(Error::ObjectNotFound) => self.add(name),
            Err(e) => Err(e),
        }
    }

    fn add(&mut self, name: &str) -> Result<(), Error> {
        if name.is_empty() {
            return Err(Error::EmptyName);
        }
        if name.len() > MAX_LENGTH {
            return Err(Error::NameExceedsMaxLength);
        }
        let (_, result) = self.handler.execute(
            CMD_NEW,
            NLM_F_REQUEST | NLM_F_CREATE | NLM_F_ACK,
            &name_attr(name),
        );
        result.map_err(handle_errno)
    }

    fn get(&mut self, name: &str) -> Result<Counter, Error> {
        if name.len() > MAX_LENGTH {
            return Err(Error::NameExceedsMaxLength);
        }
        let (msgs, result) =
            self.handler
                .execute(CMD_GET, NLM_F_REQUEST | NLM_F_ACK, &name_attr(name));
        result.map_err(handle_errno)?;
        let mut counter = None;
        for msg in &msgs {
            counter = Some(decode(msg, true)?);
        }
        // `Ensure` (:95) calls a reply with neither counter nor error unexpected.
        counter.ok_or_else(|| Error::Unexpected("no counter in the reply".to_string()))
    }

    fn list(&mut self) -> (Vec<Counter>, Result<(), Error>) {
        // `retry.OnError(util.MaxAttemptsEINTR, ...)` (nfacct_linux.go:148).
        let mut attempt = 1;
        let (msgs, result) = loop {
            let reply = self
                .handler
                .execute(CMD_GET, NLM_F_REQUEST | NLM_F_DUMP, &[]);
            if reply.1 != Err(EINTR) || attempt == crate::conntrack::MAX_ATTEMPTS_EINTR {
                break reply;
            }
            attempt += 1;
        };
        if !matches!(result, Ok(()) | Err(EINTR)) {
            return (Vec::new(), result.map_err(handle_errno));
        }
        match msgs.iter().map(|msg| decode(msg, true)).collect() {
            Ok(counters) => (counters, result.map_err(handle_errno)),
            Err(e) => (Vec::new(), Err(e)),
        }
    }
}

/// `decode` (nfacct_linux.go:240): skip the netfilter header, then read the
/// attributes. `strict` requires the name, packet and byte counts.
fn decode(msg: &[u8], strict: bool) -> Result<Counter, Error> {
    let failed = || Error::Unexpected("failed to decode byte-stream".to_string());
    let mut counter = Counter::default();
    let mut processed = 0;
    let mut rest = msg.get(NFGENMSG_LEN..).ok_or_else(failed)?;
    while !rest.is_empty() {
        let header = rest.get(..NLA_HDRLEN).ok_or_else(failed)?;
        let len = usize::from(u16::from_ne_bytes([header[0], header[1]]));
        let kind = u16::from_ne_bytes([header[2], header[3]]);
        let data = rest.get(NLA_HDRLEN..len).ok_or_else(failed)?;
        let be64 = || {
            data.try_into()
                .map(u64::from_be_bytes)
                .map_err(|_| failed())
        };
        match kind {
            ATTR_NAME => {
                let name = data.split_last().map_or(data, |(_, name)| name);
                counter.name = String::from_utf8_lossy(name).into_owned();
                processed += 1;
            }
            ATTR_PACKETS => {
                counter.packets = be64()?;
                processed += 1;
            }
            ATTR_BYTES => {
                counter.bytes = be64()?;
                processed += 1;
            }
            _ => {}
        }
        rest = rest.get((len + 3) & !3..).unwrap_or_default();
    }
    if strict && processed != 3 {
        return Err(failed());
    }
    Ok(counter)
}

#[cfg(test)]
#[path = "nfacct_tests.rs"]
mod tests;

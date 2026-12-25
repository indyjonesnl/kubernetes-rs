//! Go's `net/url` (go1.26, the toolchain of kubernetes release-1.35):
//! `getScheme`, `parse`, `parseAuthority`, `parseHost`, `setPath`,
//! `unescape`, `escape`/`shouldEscape`, `EscapedPath`, `splitHostPort`,
//! `ParseQuery` and `URL.String`. The grammar is not WHATWG, so the `url`
//! crate cannot stand in where upstream behaviour depends on it.

/// `url.Userinfo`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Userinfo {
    username: Vec<u8>,
    password: Option<Vec<u8>>,
}

/// `url.URL` (only the fields `net/url.parse` populates).
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct GoUrl {
    pub scheme: String,
    pub opaque: String,
    pub user: Option<Userinfo>,
    pub host: Vec<u8>,
    pub path: Vec<u8>,
    pub raw_path: String,
    pub omit_host: bool,
    pub force_query: bool,
    pub raw_query: String,
    pub fragment: Vec<u8>,
    pub raw_fragment: String,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Encoding {
    Path,
    Host,
    Zone,
    UserPassword,
    QueryComponent,
    Fragment,
}

fn ishex(c: u8) -> bool {
    c.is_ascii_hexdigit()
}

fn unhex(c: u8) -> u8 {
    match c {
        b'0'..=b'9' => c - b'0',
        b'a'..=b'f' => c - b'a' + 10,
        b'A'..=b'F' => c - b'A' + 10,
        _ => 0,
    }
}

/// `net/url.shouldEscape`.
fn should_escape(c: u8, mode: Encoding) -> bool {
    if c.is_ascii_alphanumeric() {
        return false;
    }
    if matches!(mode, Encoding::Host | Encoding::Zone)
        && matches!(
            c,
            b'!' | b'$'
                | b'&'
                | b'\''
                | b'('
                | b')'
                | b'*'
                | b'+'
                | b','
                | b';'
                | b'='
                | b':'
                | b'['
                | b']'
                | b'<'
                | b'>'
                | b'"'
        )
    {
        return false;
    }
    match c {
        b'-' | b'_' | b'.' | b'~' => return false,
        b'$' | b'&' | b'+' | b',' | b'/' | b':' | b';' | b'=' | b'?' | b'@' => match mode {
            Encoding::Path => return c == b'?',
            Encoding::UserPassword => return matches!(c, b'@' | b'/' | b'?' | b':'),
            Encoding::QueryComponent => return true,
            Encoding::Fragment => return false,
            _ => {}
        },
        _ => {}
    }
    !(mode == Encoding::Fragment && matches!(c, b'!' | b'(' | b')' | b'*'))
}

/// `net/url.unescape`; the error text follows `EscapeError` /
/// `InvalidHostError`.
fn unescape(s: &[u8], mode: Encoding) -> Result<Vec<u8>, String> {
    let lossy = |b: &[u8]| String::from_utf8_lossy(b).into_owned();
    let mut i = 0;
    while i < s.len() {
        match s[i] {
            b'%' => {
                if i + 2 >= s.len() || !ishex(s[i + 1]) || !ishex(s[i + 2]) {
                    let rest = &s[i..];
                    let rest = &rest[..rest.len().min(3)];
                    return Err(format!("invalid URL escape {:?}", lossy(rest)));
                }
                if mode == Encoding::Host && unhex(s[i + 1]) < 8 && &s[i..i + 3] != b"%25" {
                    return Err(format!("invalid URL escape {:?}", lossy(&s[i..i + 3])));
                }
                if mode == Encoding::Zone {
                    let v = unhex(s[i + 1]) << 4 | unhex(s[i + 2]);
                    if &s[i..i + 3] != b"%25" && v != b' ' && should_escape(v, Encoding::Host) {
                        return Err(format!("invalid URL escape {:?}", lossy(&s[i..i + 3])));
                    }
                }
                i += 3;
            }
            c => {
                if matches!(mode, Encoding::Host | Encoding::Zone)
                    && c < 0x80
                    && should_escape(c, mode)
                {
                    return Err(format!(
                        "invalid character {} in host name",
                        go_quote_ascii(c)
                    ));
                }
                i += 1;
            }
        }
    }
    let mut out = Vec::with_capacity(s.len());
    let mut i = 0;
    while i < s.len() {
        match s[i] {
            b'%' => {
                out.push(unhex(s[i + 1]) << 4 | unhex(s[i + 2]));
                i += 3;
            }
            b'+' if mode == Encoding::QueryComponent => {
                out.push(b' ');
                i += 1;
            }
            c => {
                out.push(c);
                i += 1;
            }
        }
    }
    Ok(out)
}

/// `net/url.escape`.
fn escape(s: &[u8], mode: Encoding) -> String {
    const UPPERHEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = Vec::with_capacity(s.len());
    for &c in s {
        if c == b' ' && mode == Encoding::QueryComponent {
            out.push(b'+');
        } else if should_escape(c, mode) {
            out.extend_from_slice(&[
                b'%',
                UPPERHEX[(c >> 4) as usize],
                UPPERHEX[(c & 15) as usize],
            ]);
        } else {
            out.push(c);
        }
    }
    // Only ASCII is ever added, and non-ASCII bytes are percent-escaped, so
    // the result is valid UTF-8.
    String::from_utf8(out).unwrap_or_default()
}

/// `net/url.getScheme`.
fn get_scheme(raw: &str) -> Result<(String, &str), String> {
    for (i, c) in raw.bytes().enumerate() {
        match c {
            b'a'..=b'z' | b'A'..=b'Z' => {}
            b'0'..=b'9' | b'+' | b'-' | b'.' => {
                if i == 0 {
                    return Ok((String::new(), raw));
                }
            }
            b':' => {
                if i == 0 {
                    return Err("missing protocol scheme".to_string());
                }
                return Ok((raw[..i].to_string(), &raw[i + 1..]));
            }
            _ => return Ok((String::new(), raw)),
        }
    }
    Ok((String::new(), raw))
}

/// `net/url.validOptionalPort`.
fn valid_optional_port(port: &[u8]) -> bool {
    match port.split_first() {
        None => true,
        Some((b':', rest)) => rest.iter().all(u8::is_ascii_digit),
        Some(_) => false,
    }
}

fn rfind(s: &[u8], c: u8) -> Option<usize> {
    s.iter().rposition(|&b| b == c)
}

fn find_sub(s: &[u8], pat: &[u8]) -> Option<usize> {
    s.windows(pat.len()).position(|w| w == pat)
}

/// `strconv.Quote(string(c))` for one ASCII byte (`InvalidHostError.Error`,
/// net/url/url.go:95): double quotes, `\a\b\f\n\r\t\v`, `\"`, `\\` and `\xNN` for
/// the other non-printable ASCII (strconv/quote.go appendEscapedRune).
fn go_quote_ascii(c: u8) -> String {
    match c {
        b'"' => "\"\\\"\"".into(),
        b'\\' => "\"\\\\\"".into(),
        0x07 => "\"\\a\"".into(),
        0x08 => "\"\\b\"".into(),
        0x0c => "\"\\f\"".into(),
        b'\n' => "\"\\n\"".into(),
        b'\r' => "\"\\r\"".into(),
        b'\t' => "\"\\t\"".into(),
        0x0b => "\"\\v\"".into(),
        0x20..=0x7e => format!("\"{}\"", c as char),
        _ => format!("\"\\x{c:02x}\""),
    }
}

/// `net/url.parseHost` (go1.26). Kubernetes builds with `godebug
/// default=go1.25` (go.mod), so `urlstrictcolons` is off and the last colon
/// starts the port for every scheme.
fn parse_host(host: &[u8]) -> Result<Vec<u8>, String> {
    match rfind(host, b'[') {
        Some(0) => return parse_ip_literal(host),
        Some(_) => return Err("invalid IP-literal".to_string()),
        None => {}
    }
    if let Some(i) = rfind(host, b':') {
        check_port(&host[i..])?;
    }
    unescape(host, Encoding::Host)
}

fn check_port(colon_port: &[u8]) -> Result<(), String> {
    if valid_optional_port(colon_port) {
        return Ok(());
    }
    Err(format!(
        "invalid port {:?} after host",
        String::from_utf8_lossy(colon_port)
    ))
}

/// The bracketed branch of `parseHost`: only an IPv6 address may be enclosed.
fn parse_ip_literal(host: &[u8]) -> Result<Vec<u8>, String> {
    let close = rfind(host, b']').ok_or_else(|| "missing ']' in host".to_string())?;
    let colon_port = &host[close + 1..];
    check_port(colon_port)?;
    let port = unescape(colon_port, Encoding::Host)?;
    let hostname = &host[1..close];
    let address = match find_sub(hostname, b"%25") {
        Some(zone) => {
            let mut out = unescape(&hostname[..zone], Encoding::Host)?;
            out.extend(unescape(&hostname[zone..], Encoding::Zone)?);
            out
        }
        None => unescape(hostname, Encoding::Host)?,
    };
    let (ip, _) = crate::go_netip::parse_addr(&String::from_utf8_lossy(&address))
        .map_err(|e| format!("invalid host: {e}"))?;
    if ip.is_ipv4() {
        return Err("invalid IP-literal".to_string());
    }
    let mut out = vec![b'['];
    out.extend(address);
    out.push(b']');
    out.extend(port);
    Ok(out)
}

/// `net/url.validUserinfo`.
fn valid_userinfo(s: &[u8]) -> bool {
    s.iter().all(|&c| {
        c.is_ascii_alphanumeric()
            || matches!(
                c,
                b'-' | b'.'
                    | b'_'
                    | b':'
                    | b'~'
                    | b'!'
                    | b'$'
                    | b'&'
                    | b'\''
                    | b'('
                    | b')'
                    | b'*'
                    | b'+'
                    | b','
                    | b';'
                    | b'='
                    | b'%'
                    | b'@'
            )
    })
}

/// `net/url.parseAuthority`.
fn parse_authority(authority: &[u8]) -> Result<(Option<Userinfo>, Vec<u8>), String> {
    let i = rfind(authority, b'@');
    let host = parse_host(match i {
        None => authority,
        Some(i) => &authority[i + 1..],
    })?;
    let Some(i) = i else {
        return Ok((None, host));
    };
    let userinfo = &authority[..i];
    if !valid_userinfo(userinfo) {
        return Err("net/url: invalid userinfo".to_string());
    }
    let user = match userinfo.iter().position(|&b| b == b':') {
        None => Userinfo {
            username: unescape(userinfo, Encoding::UserPassword)?,
            password: None,
        },
        Some(c) => Userinfo {
            username: unescape(&userinfo[..c], Encoding::UserPassword)?,
            password: Some(unescape(&userinfo[c + 1..], Encoding::UserPassword)?),
        },
    };
    Ok((Some(user), host))
}

impl GoUrl {
    /// `URL.setPath`.
    fn set_path(&mut self, p: &str) -> Result<(), String> {
        let path = unescape(p.as_bytes(), Encoding::Path)?;
        self.raw_path = if escape(&path, Encoding::Path) == p {
            String::new()
        } else {
            p.to_string()
        };
        self.path = path;
        Ok(())
    }

    /// `URL.setFragment`.
    fn set_fragment(&mut self, f: &str) -> Result<(), String> {
        let frag = unescape(f.as_bytes(), Encoding::Fragment)?;
        self.raw_fragment = if escape(&frag, Encoding::Fragment) == f {
            String::new()
        } else {
            f.to_string()
        };
        self.fragment = frag;
        Ok(())
    }

    /// `URL.EscapedPath`.
    pub fn escaped_path(&self) -> String {
        if !self.raw_path.is_empty() && valid_encoded(self.raw_path.as_bytes(), Encoding::Path) {
            if let Ok(p) = unescape(self.raw_path.as_bytes(), Encoding::Path) {
                if p == self.path {
                    return self.raw_path.clone();
                }
            }
        }
        if self.path == b"*" {
            return "*".to_string();
        }
        escape(&self.path, Encoding::Path)
    }

    /// `URL.EscapedFragment`.
    fn escaped_fragment(&self) -> String {
        if !self.raw_fragment.is_empty()
            && valid_encoded(self.raw_fragment.as_bytes(), Encoding::Fragment)
        {
            if let Ok(f) = unescape(self.raw_fragment.as_bytes(), Encoding::Fragment) {
                if f == self.fragment {
                    return self.raw_fragment.clone();
                }
            }
        }
        escape(&self.fragment, Encoding::Fragment)
    }

    /// `URL.String`.
    pub fn to_go_string(&self) -> String {
        let mut buf = String::new();
        if !self.scheme.is_empty() {
            buf.push_str(&self.scheme);
            buf.push(':');
        }
        if !self.opaque.is_empty() {
            buf.push_str(&self.opaque);
        } else {
            if !self.scheme.is_empty() || !self.host.is_empty() || self.user.is_some() {
                if self.omit_host && self.host.is_empty() && self.user.is_none() {
                    // omit empty host
                } else {
                    if !self.host.is_empty() || !self.path.is_empty() || self.user.is_some() {
                        buf.push_str("//");
                    }
                    if let Some(ui) = &self.user {
                        buf.push_str(&escape(&ui.username, Encoding::UserPassword));
                        if let Some(p) = &ui.password {
                            buf.push(':');
                            buf.push_str(&escape(p, Encoding::UserPassword));
                        }
                        buf.push('@');
                    }
                    if !self.host.is_empty() {
                        buf.push_str(&escape(&self.host, Encoding::Host));
                    }
                }
            }
            let path = self.escaped_path();
            if !path.is_empty() && !path.starts_with('/') && !self.host.is_empty() {
                buf.push('/');
            }
            if buf.is_empty() {
                let segment = path.split('/').next().unwrap_or("");
                if segment.contains(':') {
                    buf.push_str("./");
                }
            }
            buf.push_str(&path);
        }
        if self.force_query || !self.raw_query.is_empty() {
            buf.push('?');
            buf.push_str(&self.raw_query);
        }
        if !self.fragment.is_empty() {
            buf.push('#');
            buf.push_str(&self.escaped_fragment());
        }
        buf
    }

    /// `splitHostPort`, shared by `Hostname` and `Port`.
    pub fn split_host_port(&self) -> (Vec<u8>, Vec<u8>) {
        let mut host = self.host.as_slice();
        let mut port: &[u8] = &[];
        if let Some(colon) = rfind(host, b':') {
            if valid_optional_port(&host[colon..]) {
                port = &host[colon + 1..];
                host = &host[..colon];
            }
        }
        if host.len() >= 2 && host.first() == Some(&b'[') && host.last() == Some(&b']') {
            host = &host[1..host.len() - 1];
        }
        (host.to_vec(), port.to_vec())
    }

    /// `URL.Query()`: `ParseQuery` with the error discarded, keeping every
    /// pair that did parse.
    pub fn query(&self) -> Vec<(Vec<u8>, Vec<Vec<u8>>)> {
        let mut m: Vec<(Vec<u8>, Vec<Vec<u8>>)> = Vec::new();
        let mut query = self.raw_query.as_bytes();
        while !query.is_empty() {
            let (key, rest) = match query.iter().position(|&b| b == b'&') {
                Some(i) => (&query[..i], &query[i + 1..]),
                None => (query, &query[query.len()..]),
            };
            query = rest;
            if key.contains(&b';') || key.is_empty() {
                continue;
            }
            let (k, v) = match key.iter().position(|&b| b == b'=') {
                Some(i) => (&key[..i], &key[i + 1..]),
                None => (key, &key[key.len()..]),
            };
            let (Ok(k), Ok(v)) = (
                unescape(k, Encoding::QueryComponent),
                unescape(v, Encoding::QueryComponent),
            ) else {
                continue;
            };
            match m.iter_mut().find(|(ek, _)| *ek == k) {
                Some((_, vs)) => vs.push(v),
                None => m.push((k, vec![v])),
            }
        }
        m
    }
}

/// `net/url.validEncoded`.
fn valid_encoded(s: &[u8], mode: Encoding) -> bool {
    s.iter().all(|&c| match c {
        b'!' | b'$' | b'&' | b'\'' | b'(' | b')' | b'*' | b'+' | b',' | b';' | b'=' | b':'
        | b'@' | b'[' | b']' | b'%' => true,
        c => !should_escape(c, mode),
    })
}

/// `net/url.parse`.
fn parse(raw: &str, via_request: bool) -> Result<GoUrl, String> {
    if raw.bytes().any(|b| b < b' ' || b == 0x7f) {
        return Err("net/url: invalid control character in URL".to_string());
    }
    if raw.is_empty() && via_request {
        return Err("empty url".to_string());
    }
    let mut url = GoUrl::default();
    if raw == "*" {
        url.path = b"*".to_vec();
        return Ok(url);
    }
    let (scheme, mut rest) = get_scheme(raw)?;
    url.scheme = scheme.to_ascii_lowercase();
    let rest_owned: String;
    if rest.ends_with('?') && rest.matches('?').count() == 1 {
        url.force_query = true;
        rest = &rest[..rest.len() - 1];
    } else if let Some(i) = rest.find('?') {
        url.raw_query = rest[i + 1..].to_string();
        rest_owned = rest[..i].to_string();
        rest = &rest_owned;
    }
    if !rest.starts_with('/') {
        if !url.scheme.is_empty() {
            // Rootless paths are opaque (RFC 3986).
            url.opaque = rest.to_string();
            return Ok(url);
        }
        if via_request {
            return Err("invalid URI for request".to_string());
        }
        let segment = rest.split('/').next().unwrap_or("");
        if segment.contains(':') {
            return Err("first path segment in URL cannot contain colon".to_string());
        }
    }
    if (!url.scheme.is_empty() || !via_request && !rest.starts_with("///"))
        && rest.starts_with("//")
    {
        let after = &rest[2..];
        let (authority, tail) = match after.find('/') {
            Some(i) => (&after[..i], &after[i..]),
            None => (after, ""),
        };
        let (user, host) = parse_authority(authority.as_bytes())?;
        url.user = user;
        url.host = host;
        rest = tail;
    } else if !url.scheme.is_empty() && rest.starts_with('/') {
        url.omit_host = true;
    }
    url.set_path(rest)?;
    Ok(url)
}

/// `url.ParseRequestURI`.
pub fn parse_request_uri(raw: &str) -> Result<GoUrl, String> {
    parse(raw, true).map_err(|e| format!("parse {raw:?}: {e}"))
}

/// `url.Parse`.
pub fn go_parse(raw: &str) -> Result<GoUrl, String> {
    let (u, frag) = match raw.find('#') {
        Some(i) => (&raw[..i], Some(&raw[i + 1..])),
        None => (raw, None),
    };
    let mut url = parse(u, false).map_err(|e| format!("parse {u:?}: {e}"))?;
    if let Some(frag) = frag.filter(|f| !f.is_empty()) {
        url.set_fragment(frag)
            .map_err(|e| format!("parse {raw:?}: {e}"))?;
    }
    Ok(url)
}

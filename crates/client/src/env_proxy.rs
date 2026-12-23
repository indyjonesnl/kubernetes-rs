//! `http.ProxyFromEnvironment`: a port of golang.org/x/net/http/httpproxy
//! (proxy.go), which client-go uses when the kubeconfig names no `proxy-url`
//! (transport/cache.go:129). reqwest's own reading of these variables differs
//! (`NO_PROXY` matching, `ALL_PROXY`, loopback), so it is not used.

use std::net::IpAddr;

use reqwest::Url;

#[derive(Debug, Clone)]
enum Rule {
    All,
    Cidr(IpAddr, u32),
    Ip(IpAddr, Option<u16>),
    Domain {
        /// Always starts with a dot.
        suffix: String,
        port: Option<String>,
        /// The entry had no leading dot: the domain itself matches too.
        apex: bool,
    },
}

#[derive(Debug, Clone, Default)]
pub(crate) struct EnvProxy {
    http: Option<Url>,
    https: Option<Url>,
    no_proxy: Vec<Rule>,
    /// `REQUEST_METHOD` is set.
    cgi: bool,
}

/// `parseProxy`: a URL, or `host[:port]` with the `http` scheme assumed.
/// `socks5` becomes reqwest's `socks5h`: Go lets the proxy resolve names.
fn parse_proxy(value: &str) -> Option<Url> {
    if value.is_empty() {
        return None;
    }
    let mut url = Url::parse(value)
        .ok()
        .filter(Url::has_host)
        .or_else(|| Url::parse(&format!("http://{value}")).ok())?;
    if url.scheme() == "socks5" {
        url.set_scheme("socks5h").ok()?;
    }
    Some(url)
}

/// `net.ParseCIDR`.
fn parse_cidr(value: &str) -> Option<(IpAddr, u32)> {
    let (ip, bits) = value.split_once('/')?;
    let ip: IpAddr = ip.parse().ok()?;
    let bits: u32 = bits.parse().ok()?;
    (bits <= if ip.is_ipv4() { 32 } else { 128 }).then_some((ip, bits))
}

fn in_network(ip: IpAddr, network: IpAddr, bits: u32) -> bool {
    let same = |a: u128, b: u128, width: u32| bits == 0 || (a ^ b) >> (width - bits) == 0;
    match (ip.to_canonical(), network) {
        (IpAddr::V4(a), IpAddr::V4(b)) => same(u32::from(a).into(), u32::from(b).into(), 32),
        (IpAddr::V6(a), IpAddr::V6(b)) => same(a.into(), b.into(), 128),
        _ => false,
    }
}

/// `net.SplitHostPort`: `None` for an entry without a port.
fn split_host_port(value: &str) -> Option<(&str, &str)> {
    let (host, port) = value.rsplit_once(':')?;
    if let Some(inner) = host.strip_prefix('[') {
        return inner.strip_suffix(']').map(|h| (h, port));
    }
    (!host.contains(':')).then_some((host, port))
}

/// `config.init`'s `NoProxy` parsing.
fn parse_no_proxy(value: &str) -> Vec<Rule> {
    let mut rules = Vec::new();
    for entry in value.split(',') {
        let entry = entry.trim().to_lowercase();
        if entry.is_empty() {
            continue;
        }
        if entry == "*" {
            return vec![Rule::All];
        }
        if let Some((ip, bits)) = parse_cidr(&entry) {
            rules.push(Rule::Cidr(ip, bits));
            continue;
        }
        let (host, port) = match split_host_port(&entry) {
            Some((host, port)) => (host, (!port.is_empty()).then_some(port)),
            None => (entry.as_str(), None),
        };
        if host.is_empty() {
            continue;
        }
        if let Ok(ip) = host.parse::<IpAddr>() {
            // Go compares port strings: a non-number never matches.
            if let Ok(port) = port.map(str::parse).transpose() {
                rules.push(Rule::Ip(ip.to_canonical(), port));
            }
            continue;
        }
        // `*.domain` is `.domain`.
        let host = match host.strip_prefix('*') {
            Some(rest) if rest.starts_with('.') => rest,
            _ => host,
        };
        let apex = !host.starts_with('.');
        let bare = host.strip_prefix('.').unwrap_or(host);
        // `idnaASCII`.
        let ascii = if bare.is_ascii() {
            bare.to_string()
        } else {
            url::Host::parse(bare).map_or_else(|_| bare.to_string(), |h| h.to_string())
        };
        rules.push(Rule::Domain {
            suffix: format!(".{ascii}"),
            port: port.map(str::to_string),
            apex,
        });
    }
    rules
}

impl EnvProxy {
    /// `httpproxy.FromEnvironment`.
    pub(crate) fn from_env() -> Self {
        Self::from_variables(|name| std::env::var(name).ok())
    }

    fn from_variables(variable: impl Fn(&str) -> Option<String>) -> Self {
        // `getEnvAny`: the first non-empty one.
        let any = |names: [&str; 2]| {
            names
                .iter()
                .find_map(|n| variable(n).filter(|v| !v.is_empty()))
                .unwrap_or_default()
        };
        Self {
            http: parse_proxy(&any(["HTTP_PROXY", "http_proxy"])),
            https: parse_proxy(&any(["HTTPS_PROXY", "https_proxy"])),
            no_proxy: parse_no_proxy(&any(["NO_PROXY", "no_proxy"])),
            cgi: variable("REQUEST_METHOD").is_some_and(|v| !v.is_empty()),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.http.is_none() && self.https.is_none()
    }

    /// `config.proxyForURL`.
    pub(crate) fn proxy_for(&self, url: &Url) -> Result<Option<Url>, &'static str> {
        let proxy = match url.scheme() {
            "https" => &self.https,
            "http" => {
                if self.cgi && self.http.is_some() {
                    return Err("refusing to use HTTP_PROXY value in CGI environment; see golang.org/s/cgihttpproxy");
                }
                &self.http
            }
            _ => return Ok(None),
        };
        Ok(proxy.clone().filter(|_| self.use_proxy(url)))
    }

    /// `config.useProxy` of the URL's `canonicalAddr`.
    fn use_proxy(&self, url: &Url) -> bool {
        let Some(host) = url.host_str() else {
            return true;
        };
        let host = host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .to_lowercase();
        let port = url.port_or_known_default().unwrap_or_default();
        if host == "localhost" {
            return false;
        }
        let ip = host.parse::<IpAddr>().ok();
        if ip.is_some_and(|ip| ip.is_loopback()) {
            return false;
        }
        !self.no_proxy.iter().any(|rule| match rule {
            Rule::All => true,
            Rule::Cidr(network, bits) => ip.is_some_and(|ip| in_network(ip, *network, *bits)),
            Rule::Ip(address, wanted) => {
                ip.is_some_and(|ip| ip.to_canonical() == *address)
                    && wanted.is_none_or(|p| p == port)
            }
            Rule::Domain {
                suffix,
                port: wanted,
                apex,
            } => {
                ip.is_none()
                    && (host.ends_with(suffix.as_str()) || (*apex && host == suffix[1..]))
                    && wanted.as_ref().is_none_or(|p| *p == port.to_string())
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env(pairs: &[(&str, &str)]) -> EnvProxy {
        EnvProxy::from_variables(|name| {
            pairs
                .iter()
                .find(|(n, _)| *n == name)
                .map(|(_, v)| v.to_string())
        })
    }

    fn proxy_of(env: &EnvProxy, url: &str) -> Option<String> {
        env.proxy_for(&Url::parse(url).unwrap())
            .unwrap()
            .map(|u| u.to_string())
    }

    /// httpproxy proxy_test.go `UseProxyTests`.
    #[test]
    fn no_proxy_matches_as_httpproxy_does() {
        let e = env(&[
            ("HTTPS_PROXY", "proxy:3128"),
            ("NO_PROXY", "foobar.com, .barbaz.net, *.wildcard.io, 192.168.1.1, 192.168.1.2:81, 192.168.1.3:80, 10.0.0.0/30, 2001:db8::52:0:1, [2001:db8::52:0:2]:443, [2001:db8::52:0:3]:80, 2002:db8:a::45/64"),
        ]);
        for (host, proxied) in [
            ("localhost", false),
            ("127.0.0.1", false),
            ("127.0.0.2", false),
            ("[::1]", false),
            ("[::2]", true),
            ("192.168.1.1", false),
            ("192.168.1.2", true),
            ("192.168.1.3", false),
            ("192.168.1.4", true),
            ("10.0.0.2", false),
            ("[2001:db8::52:0:1]", false),
            ("[2001:db8::52:0:2]", true),
            ("[2001:db8::52:0:3]", false),
            ("[2002:db8:a::123]", false),
            ("[fe80::424b:c8be:1643:a1b6]", true),
            ("barbaz.net", true),
            ("www.barbaz.net", false),
            ("foobar.com", false),
            ("www.foobar.com", false),
            ("foofoobar.com", true),
            ("baz.com", true),
            ("localhost.net", true),
            ("local.localhost", true),
            ("barbarbaz.net", true),
            ("wildcard.io", true),
            ("nested.wildcard.io", false),
            ("awildcard.io", true),
        ] {
            let url = Url::parse(&format!("https://{host}:80")).unwrap();
            assert_eq!(e.proxy_for(&url).unwrap().is_some(), proxied, "{host}");
        }
        let all = env(&[("HTTPS_PROXY", "proxy:3128"), ("NO_PROXY", "*")]);
        assert_eq!(proxy_of(&all, "https://example.com"), None);
    }

    #[test]
    fn variables_and_proxy_values_are_read_as_httpproxy_does() {
        let e = env(&[
            ("HTTPS_PROXY", "socks5://user:pw@upper:1"),
            ("https_proxy", "http://lower:2"),
            ("http_proxy", "127.0.0.1:3"),
            ("ALL_PROXY", "http://all:4"),
        ]);
        assert_eq!(
            proxy_of(&e, "https://h").as_deref(),
            Some("socks5h://user:pw@upper:1")
        );
        assert_eq!(
            proxy_of(&e, "http://h").as_deref(),
            Some("http://127.0.0.1:3/")
        );
        assert!(env(&[("ALL_PROXY", "http://all:4")]).is_empty());
        // CGI refuses HTTP_PROXY, for http requests only.
        let cgi = env(&[
            ("REQUEST_METHOD", "GET"),
            ("HTTP_PROXY", "http://p"),
            ("HTTPS_PROXY", "http://p"),
        ]);
        assert!(cgi.proxy_for(&Url::parse("http://h").unwrap()).is_err());
        assert!(proxy_of(&cgi, "https://h").is_some());
    }
}

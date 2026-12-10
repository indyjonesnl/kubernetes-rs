//! `--tracing-config-file`: load and validate the apiserver tracing
//! configuration.
//!
//! Ported from:
//! * `staging/src/k8s.io/apiserver/pkg/server/options/tracing.go`
//!   (`TracingOptions.Validate`, `ApplyTo`, `ReadTracingConfiguration`)
//! * `staging/src/k8s.io/component-base/tracing/api/v1/config.go`
//!   (`ValidateTracingConfiguration`, `validateSamplingRate`, `validateEndpoint`)
//! * `staging/src/k8s.io/apiserver/pkg/apis/apiserver/v1/types.go` (and the
//!   field-for-field identical `v1alpha1`/`v1beta1`): `TracingConfiguration`,
//!   registered by `apiserver/install` for all three versions
//! * `net/url.Parse` (Go `src/net/url/url.go`), see [`go_url_parse`]
//!
//! Slice 1 of the tracing gap: the file is read, strictly decoded and
//! validated, and a bad file fails startup exactly as upstream's `ApplyTo`
//! does. Exporting spans over OTLP (`tracing.NewProvider`, the loopback client
//! wrapper, the request/etcd/webhook spans) is not part of this slice: the
//! flag is validation-only here, and `--help` says so. The provider and sampler
//! (`NewProvider`) are the follow-up slice stacked on this one.
//! `APIServerTracing` is GA and locked on at 1.35 (kube_features.go:320), so
//! `ApplyTo`'s "feature is not enabled" check cannot fail and is omitted.

use serde::Deserialize;

const MAX_SAMPLING_RATE_PER_MILLION: i32 = 1_000_000;

/// `apiserver.TracingConfiguration` (TypeMeta inline + component-base
/// `TracingConfiguration` inline). Unknown fields are rejected before
/// deserialisation by [`strict_errors`] (`serializer.EnableStrict`).
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TracingConfiguration {
    pub api_version: Option<String>,
    pub kind: Option<String>,
    /// Collector endpoint; unset means the OTLP gRPC default `localhost:4317`.
    pub endpoint: Option<String>,
    /// Samples per million spans; unset means respect the parent's sampling.
    pub sampling_rate_per_million: Option<i32>,
}

const GROUP: &str = "apiserver.config.k8s.io";
const VERSIONS: [&str; 3] = ["v1alpha1", "v1beta1", "v1"];
const KIND: &str = "TracingConfiguration";
const KNOWN_KEYS: [&str; 4] = ["apiVersion", "kind", "endpoint", "samplingRatePerMillion"];
/// Scheme name as printed in kube-apiserver builds: the `runtime.NewScheme()`
/// call site (`options/tracing.go:49`, `cfgScheme`).
const SCHEME_NAME: &str = "k8s.io/apiserver/pkg/server/options/tracing.go:49";

fn strict_errors(doc: &serde_yaml::Value) -> Vec<String> {
    let mut out = Vec::new();
    crate::authorization_config::unknown_fields(doc, "", &KNOWN_KEYS, &mut out, |_, _, _, _| {});
    out
}

/// `ReadTracingConfiguration` (tracing.go:152): an empty path or an unreadable
/// file is an error, then the strict universal decoder.
pub fn read_tracing_configuration(path: &str) -> Result<TracingConfiguration, String> {
    if path.is_empty() {
        return Err("tracing config file was empty".to_string());
    }
    let data = std::fs::read(path).map_err(|e| {
        format!(
            "unable to read tracing configuration from {path:?}: open {path}: {}",
            crate::authorization_config::go_io_error(&e)
        )
    })?;
    decode(&data).map_err(|e| format!("unable to decode tracing configuration data: {e}"))
}

pub fn parse_tracing_configuration(data: &str) -> Result<TracingConfiguration, String> {
    decode(data.as_bytes()).map_err(|e| format!("unable to decode tracing configuration data: {e}"))
}

/// `runtime.DecodeInto(codecs.UniversalDecoder(), data, internalConfig)` with
/// `serializer.EnableStrict` (tracing.go:50,162): YAML is converted to JSON
/// first so an empty document reads as `null`; kind and apiVersion are
/// required (kind first), the (group, version, kind) must be registered by
/// `install.Install` (v1alpha1, v1beta1, v1), and unknown or duplicate fields
/// are a `strict decoding error`. Same pipeline as `egress_selector::decode`
/// and `authentication_config::load_from_data`.
fn decode(data: &[u8]) -> Result<TracingConfiguration, String> {
    let text = String::from_utf8_lossy(data);
    let doc = crate::egress_selector::parse_yaml_strict(&text)?;
    let field = |name: &str| {
        doc.get(name)
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string()
    };
    let (kind, api_version) = (field("kind"), field("apiVersion"));
    let shown = if doc.is_null() {
        "null".to_string()
    } else {
        text.to_string()
    };
    if kind.is_empty() {
        return Err(format!("Object 'Kind' is missing in '{shown}'"));
    }
    if api_version.is_empty() {
        return Err(format!("Object 'apiVersion' is missing in '{shown}'"));
    }
    let registered = kind == KIND
        && VERSIONS
            .iter()
            .any(|v| api_version == format!("{GROUP}/{v}"));
    if !registered {
        return Err(format!(
            "no kind {kind:?} is registered for version {api_version:?} in scheme {SCHEME_NAME:?}"
        ));
    }
    let unknown = strict_errors(&doc);
    if !unknown.is_empty() {
        return Err(format!("strict decoding error: {}", unknown.join(", ")));
    }
    serde_yaml::from_value(doc)
        .map_err(|e| format!("couldn't get version/kind; json parse error: {e}"))
}

/// `ValidateTracingConfiguration` (config.go:33). Each error reads like
/// `field.Invalid`: `<path>: Invalid value: <value>: <detail>`.
pub fn validate_tracing_configuration(cfg: &TracingConfiguration) -> Vec<String> {
    let mut errs = Vec::new();
    if let Some(rate) = cfg.sampling_rate_per_million {
        errs.extend(validate_sampling_rate(rate, "samplingRatePerMillion"));
    }
    if let Some(endpoint) = &cfg.endpoint {
        errs.extend(validate_endpoint(endpoint, "endpoint"));
    }
    errs
}

/// `validateSamplingRate` (config.go:48).
fn validate_sampling_rate(rate: i32, path: &str) -> Vec<String> {
    let mut errs = Vec::new();
    if rate < 0 {
        errs.push(format!(
            "{path}: Invalid value: {rate}: sampling rate must be positive"
        ));
    }
    if rate > MAX_SAMPLING_RATE_PER_MILLION {
        errs.push(format!(
            "{path}: Invalid value: {rate}: sampling rate per million must be less than or equal to one million"
        ));
    }
    errs
}

/// `validateEndpoint` (config.go:65): a bare endpoint is a `dns://` target;
/// only the `dns`, `unix` and `unix-abstract` gRPC naming schemes are valid.
fn validate_endpoint(endpoint: &str, path: &str) -> Vec<String> {
    let endpoint = if endpoint.contains("//") {
        endpoint.to_string()
    } else {
        format!("dns://{endpoint}")
    };
    let scheme = match go_url_parse(&endpoint) {
        Ok(u) => u.scheme,
        Err(e) => return vec![format!("{path}: Invalid value: {endpoint:?}: {e}")],
    };
    match scheme.as_str() {
        "dns" | "unix" | "unix-abstract" => Vec::new(),
        other => vec![format!(
            "{path}: Invalid value: {endpoint:?}: unsupported scheme: {other}.  Options are none, dns, unix, or unix-abstract.  See https://github.com/grpc/grpc/blob/master/doc/naming.md"
        )],
    }
}

fn unhex(c: u8) -> Option<u8> {
    (c as char).to_digit(16).map(|d| d as u8)
}

/// `net/url.unescape` error checks: every `%` needs two hex digits; in a host,
/// escapes of ASCII other than `%25` are rejected and raw characters that
/// `shouldEscape(c, encodeHost)` flags are invalid.
fn go_unescape_check(s: &str, host: bool) -> Result<(), String> {
    go_unescape_mode(s, host, false)
}

/// `net/url.unescape` with `mode == encodeZone` (IPv6 zone identifier).
fn go_unescape_zone(s: &str) -> Result<(), String> {
    go_unescape_mode(s, false, true)
}

fn go_unescape_mode(s: &str, host: bool, zone: bool) -> Result<(), String> {
    let b = s.as_bytes();
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'%' => {
                let ok = i + 2 < b.len() && unhex(b[i + 1]).is_some() && unhex(b[i + 2]).is_some();
                if !ok {
                    let e: String = s[i..].chars().take(3).collect();
                    return Err(format!("invalid URL escape {e:?}"));
                }
                if host && unhex(b[i + 1]).is_some_and(|h| h < 8) && &s[i + 1..i + 3] != "25" {
                    return Err(format!("invalid URL escape {:?}", &s[i..i + 3]));
                }
                if zone && &s[i + 1..i + 3] != "25" {
                    // `unescape` mode == encodeZone: an escaped byte must be
                    // `%25`, a space (Windows), or a byte that is valid
                    // unescaped in a host (`!shouldEscape(v, encodeHost)`).
                    let v = unhex(b[i + 1]).unwrap_or(0) << 4 | unhex(b[i + 2]).unwrap_or(0);
                    if v != b' ' && !(v < 0x80 && host_char_ok(v)) {
                        return Err(format!("invalid URL escape {:?}", &s[i..i + 3]));
                    }
                }
                i += 3;
            }
            // `shouldEscape(c, encodeHost)` and `(c, encodeZone)` flag the same
            // raw bytes, so a raw space in a zone is an InvalidHostError.
            c if (host || zone) && c < 0x80 && !host_char_ok(c) => {
                return Err(format!("invalid character {:?} in host name", c as char));
            }
            _ => i += 1,
        }
    }
    Ok(())
}

/// `!shouldEscape(c, encodeHost)`.
fn host_char_ok(c: u8) -> bool {
    c.is_ascii_alphanumeric() || b"-_.~!$&'()*+,;=:[]<>\"".contains(&c)
}

fn valid_optional_port(port: &str) -> bool {
    match port.strip_prefix(':') {
        None => port.is_empty(),
        Some(d) => d.bytes().all(|c| c.is_ascii_digit()),
    }
}

/// Percent-decode an already validated string (`unescape`'s second loop).
fn go_unescape_bytes(s: &str) -> Vec<u8> {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            out.push(unhex(b[i + 1]).unwrap_or(0) << 4 | unhex(b[i + 2]).unwrap_or(0));
            i += 3;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    out
}

/// The `netip.ParseAddr` tail of `net/url.parseHost` (go1.25.9 url.go): the
/// bracketed contents must parse as an address and `addr.Is4()` is rejected
/// ("invalid IP-literal"). `ParseAddr` (netip.go) dispatches on the first of
/// `.` (IPv4), `:` (IPv6) or `%` (missing address); `parseIPv6` splits the zone
/// at the first `%` and requires it to be non-empty. `Is4()` is false for
/// 4in6 (`::ffff:1.2.3.4`), which Go therefore accepts.
fn go_check_ip_literal(addr: &[u8]) -> Result<(), String> {
    let s = String::from_utf8_lossy(addr);
    match s.bytes().find(|c| matches!(c, b'.' | b':' | b'%')) {
        None => Err(format!(
            "invalid host: ParseAddr({s:?}): unable to parse IP"
        )),
        Some(b'%') => Err(format!(
            "invalid host: ParseAddr({s:?}): missing IPv6 address"
        )),
        // parseIPv4 either fails or yields an Is4 address, both rejected
        Some(b'.') => Err("invalid IP-literal".to_string()),
        Some(_) => {
            let (ip, zone) = match s.split_once('%') {
                Some((ip, z)) => (ip, Some(z)),
                None => (&*s, None),
            };
            if zone == Some("") {
                return Err(format!(
                    "invalid host: ParseAddr({s:?}): zone must be a non-empty string"
                ));
            }
            ip.parse::<std::net::Ipv6Addr>()
                .map(|_| ())
                .map_err(|e| format!("invalid host: ParseAddr({s:?}): {e}"))
        }
    }
}

/// `net/url.parseHost`: bracketed IPv6 literal with optional port, or
/// `host[:port]` where the port must be numeric, then host escape checks.
fn go_parse_host(host: &str) -> Result<(), String> {
    // parseHost: `LastIndex(host, "[")`: > 0 is "invalid IP-literal"; == 0
    // takes the bracketed path; absent falls through to the host:port path.
    match host.rfind('[') {
        Some(o) if o > 0 => return Err("invalid IP-literal".to_string()),
        Some(_) => {}
        None => return go_parse_plain_host(host),
    }
    let Some(i) = host.rfind(']') else {
        return Err("missing ']' in host".to_string());
    };
    let colon_port = &host[i + 1..];
    if !valid_optional_port(colon_port) {
        return Err(format!("invalid port {colon_port:?} after host"));
    }
    // parseHost: host and zone are unescaped separately (the zone with
    // encodeZone), concatenated, then parsed with netip.ParseAddr.
    let hostname = &host[1..i];
    let unescaped = match hostname.find("%25") {
        Some(z) => {
            go_unescape_check(&hostname[..z], true)?;
            go_unescape_zone(&hostname[z..])?;
            let mut v = go_unescape_bytes(&hostname[..z]);
            v.extend(go_unescape_bytes(&hostname[z..]));
            v
        }
        None => {
            go_unescape_check(hostname, true)?;
            go_unescape_bytes(hostname)
        }
    };
    go_check_ip_literal(&unescaped)
}

/// `parseHost` when the host contains no `[`: optional numeric `:port`, then
/// `unescape(host, encodeHost)` (which allows a stray `]`).
fn go_parse_plain_host(host: &str) -> Result<(), String> {
    if let Some(i) = host.rfind(':') {
        let colon_port = &host[i..];
        if !valid_optional_port(colon_port) {
            return Err(format!("invalid port {colon_port:?} after host"));
        }
    }
    go_unescape_check(host, true)
}

/// The parts of a `net/url.URL` that callers of `url.Parse` observe here:
/// `Scheme`, whether `User != nil`, `RawQuery` and the (unescaped, only its
/// emptiness is meaningful) `Fragment`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GoUrl {
    pub scheme: String,
    pub has_user: bool,
    pub raw_query: String,
    pub fragment: String,
}

/// `net/url.Parse` (url.go `parse`, `viaRequest=false`) reduced to what
/// `validateEndpoint` and `validateURL` observe (see [`GoUrl`]), and every
/// error `Parse` can return (`parse "<url>": <reason>`). Path, query and
/// fragment contents are only checked for the errors Go raises (bad `%`
/// escapes, control bytes).
pub fn go_url_parse(raw: &str) -> Result<GoUrl, String> {
    let wrap = |e: String| format!("parse {raw:?}: {e}");
    if raw.bytes().any(|c| c < 0x20 || c == 0x7f) {
        return Err(wrap(
            "net/url: invalid control character in URL".to_string(),
        ));
    }
    let (u, frag) = match raw.split_once('#') {
        Some((u, f)) => (u, Some(f)),
        None => (raw, None),
    };
    // getScheme
    let mut scheme = "";
    let mut rest = u;
    for (i, c) in u.char_indices() {
        match c {
            'a'..='z' | 'A'..='Z' => {}
            '0'..='9' | '+' | '-' | '.' => {
                if i == 0 {
                    break;
                }
            }
            ':' => {
                if i == 0 {
                    return Err(wrap("missing protocol scheme".to_string()));
                }
                scheme = &u[..i];
                rest = &u[i + 1..];
                break;
            }
            _ => break,
        }
    }
    let scheme = scheme.to_ascii_lowercase();
    let mut raw_query = String::new();
    let mut has_user = false;
    let mut check = || -> Result<(), String> {
        let rest = if rest.ends_with('?') && rest.matches('?').count() == 1 {
            &rest[..rest.len() - 1]
        } else {
            match rest.split_once('?') {
                Some((r, q)) => {
                    raw_query = q.to_string();
                    r
                }
                None => rest,
            }
        };
        if !rest.starts_with('/') {
            if !scheme.is_empty() {
                // opaque URL: nothing more is validated
                return Ok(());
            }
            if rest.split('/').next().is_some_and(|seg| seg.contains(':')) {
                return Err("first path segment in URL cannot contain colon".to_string());
            }
        }
        let mut path = rest;
        if (!scheme.is_empty() || !rest.starts_with("///")) && rest.starts_with("//") {
            let after = &rest[2..];
            let (authority, p) = after.split_at(after.find('/').unwrap_or(after.len()));
            path = p;
            let host = match authority.rfind('@') {
                Some(i) => {
                    let ui = &authority[..i];
                    if !ui
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || b"-._:~!$&'()*+,;=%@".contains(&c))
                    {
                        return Err("net/url: invalid userinfo".to_string());
                    }
                    go_unescape_check(ui, false)?;
                    has_user = true;
                    &authority[i + 1..]
                }
                None => authority,
            };
            go_parse_host(host)?;
        }
        go_unescape_check(path, false)
    };
    check().map_err(wrap)?;
    if let Some(f) = frag {
        go_unescape_check(f, false).map_err(wrap)?;
    }
    Ok(GoUrl {
        scheme,
        has_user,
        raw_query,
        fragment: frag.unwrap_or("").to_string(),
    })
}

/// `TracingOptions.Validate` (tracing.go:136): the file must exist.
pub fn validate_tracing_config_file(path: &str) -> Result<(), String> {
    if path.is_empty() {
        return Ok(());
    }
    match std::fs::metadata(path) {
        Ok(_) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            Err(format!("tracing-config-file {path} does not exist"))
        }
        Err(e) => Err(format!(
            "error checking if tracing-config-file {path} exists: {e}"
        )),
    }
}

/// `TracingOptions.ApplyTo` without the exporter (see the module docs): read,
/// validate, and fail startup on an invalid file.
pub fn load_tracing_config(path: &str) -> Result<TracingConfiguration, String> {
    let cfg = read_tracing_configuration(path)
        .map_err(|e| format!("failed to read tracing config: {e}"))?;
    let errs = validate_tracing_configuration(&cfg);
    if !errs.is_empty() {
        return Err(format!(
            "failed to validate tracing configuration: {}",
            if errs.len() == 1 {
                errs[0].clone()
            } else {
                format!("[{}]", errs.join(", "))
            }
        ));
    }
    Ok(cfg)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `net/url.parseHost` + `unescape(encodeZone)` for IPv6 zone identifiers.
    #[test]
    fn ipv6_zone_follows_go_encode_zone() {
        for ok in [
            "dns://[fe80::1%25eth0]:4317",
            "dns://[fe80::1%25eth%250]:4317",
            "dns://[fe80::1%25eth%200]:4317", // escaped space allowed (Windows)
            "dns://[fe80::1%25eth%2D0]:4317", // escaped '-' is a valid host byte
        ] {
            assert!(validate_endpoint(ok, "e").is_empty(), "{ok}");
        }
        for bad in [
            "dns://[fe80::1%25eth 0]:4317",   // raw space
            "dns://[fe80::1%25eth\\0]:4317",  // raw backslash
            "dns://[fe80::1%25eth%000]:4317", // escaped NUL
            "dns://[fe80::1%25eth%0A0]:4317", // escaped newline
            "dns://[fe80::1%25eth%2F0]:4317", // escaped '/'
            "dns://[fe80::1%25eth%E90]:4317", // escaped non-ASCII byte
            "dns://[fe80::1%25eth%2]:4317",   // truncated escape
        ] {
            assert!(!validate_endpoint(bad, "e").is_empty(), "{bad}");
        }
    }

    /// `net/url.parseHost` runs `netip.ParseAddr` on the bracketed host and
    /// rejects only `addr.Is4()` (url.go "invalid IP-literal"). `Is4()` is false
    /// for 4in6, so go1.25.9 ACCEPTS `[::ffff:192.168.1.1]` (the PR reviewer's
    /// claim that it is rejected does not match the Go source).
    #[test]
    fn ipv6_literal_follows_go_parse_addr() {
        for ok in [
            "dns://[fe80::1%25eth0]:4317",
            "dns://[fe80::1%25eth%200]:4317",
            "dns://[::1]:4317",
            "dns://[::ffff:192.168.1.1]:4317",
        ] {
            assert!(validate_endpoint(ok, "e").is_empty(), "{ok}");
        }
        for bad in [
            "dns://[not-ipv6%25eth0]:4317",
            "dns://[192.168.1.1]:4317",
            "dns://[192.168.1.1%25eth0]:4317",
            "dns://[fe80::1%25]:4317", // empty zone
            "dns://[%25eth0]:4317",    // missing address
            "dns://[]:4317",
            "dns://[:::1]:4317",
        ] {
            assert!(!validate_endpoint(bad, "e").is_empty(), "{bad}");
        }
    }

    /// `parseHost`: `LastIndex(host, "[") > 0` is "invalid IP-literal".
    #[test]
    fn misplaced_brackets_follow_go_parse_host() {
        for bad in [
            "dns://foo[bar]:4317",
            "dns://foo[::1]:4317",
            "dns://[::1][::1]:4317",
            "dns://[::1]x[:4317",
            "dns://[:4317", // missing ']'
        ] {
            assert!(!validate_endpoint(bad, "e").is_empty(), "{bad}");
        }
        // no '[': stray ']' passes encodeHost escaping like Go
        for ok in ["dns://foo]bar:4317", "dns://]:4317"] {
            assert!(validate_endpoint(ok, "e").is_empty(), "{ok}");
        }
    }

    fn cfg(endpoint: Option<&str>, rate: Option<i32>) -> TracingConfiguration {
        TracingConfiguration {
            endpoint: endpoint.map(str::to_string),
            sampling_rate_per_million: rate,
            ..Default::default()
        }
    }

    /// `TestValidateTracingConfiguration` (component-base config_test.go:25).
    #[test]
    fn validate_tracing_configuration_cases() {
        let cases = [
            ("sampling-rate-valid", cfg(None, Some(12378)), false),
            ("sampling-rate-negative", cfg(None, Some(-1)), true),
            ("sampling-rate-too-high", cfg(None, Some(1_000_001)), true),
            ("default Endpoint", cfg(Some("localhost:4317"), None), false),
            (
                "dns Endpoint",
                cfg(Some("dns://google.com:4317"), None),
                false,
            ),
            (
                "unix Endpoint",
                cfg(Some("unix://path/to/socket"), None),
                false,
            ),
            (
                "invalid Endpoint",
                cfg(Some("http://localhost:4317"), None),
                true,
            ),
            (
                "invalid url",
                cfg(Some("dn%2s://localhost:4317"), None),
                true,
            ),
        ];
        for (name, c, want_err) in cases {
            assert_eq!(
                !validate_tracing_configuration(&c).is_empty(),
                want_err,
                "{name}"
            );
        }
    }

    fn doc(api: &str, extra: &str) -> String {
        format!("apiVersion: apiserver.config.k8s.io/{api}\nkind: TracingConfiguration\n{extra}")
    }

    #[test]
    fn parses_every_registered_version() {
        for v in ["v1alpha1", "v1beta1", "v1"] {
            let c = parse_tracing_configuration(&doc(
                v,
                "endpoint: localhost:4317\nsamplingRatePerMillion: 100\n",
            ))
            .unwrap();
            assert_eq!(c.endpoint.as_deref(), Some("localhost:4317"), "{v}");
            assert_eq!(c.sampling_rate_per_million, Some(100), "{v}");
        }
    }

    /// Decode errors as the strict universal decoder words them.
    #[test]
    fn strict_decoding_errors() {
        let e = parse_tracing_configuration(&doc("v1", "bogus: 1\n")).unwrap_err();
        assert!(
            e.contains("strict decoding error: unknown field \"bogus\""),
            "{e}"
        );
        let e = parse_tracing_configuration(&doc("v1", "endpoint: a\nendpoint: b\n")).unwrap_err();
        assert!(e.contains("already set in map"), "{e}");
        let e =
            parse_tracing_configuration("apiVersion: apiserver.config.k8s.io/v1\nkind: Other\n")
                .unwrap_err();
        assert!(
            e.contains("no kind \"Other\" is registered for version \"apiserver.config.k8s.io/v1\" in scheme"),
            "{e}"
        );
        let e = parse_tracing_configuration(&doc("v2", "")).unwrap_err();
        assert!(
            e.contains("is registered for version \"apiserver.config.k8s.io/v2\""),
            "{e}"
        );
        let e = parse_tracing_configuration("kind: TracingConfiguration\n").unwrap_err();
        assert!(e.contains("Object 'apiVersion' is missing"), "{e}");
        let e = parse_tracing_configuration("endpoint: x\n").unwrap_err();
        assert!(e.contains("Object 'Kind' is missing"), "{e}");
        let e = parse_tracing_configuration("").unwrap_err();
        assert!(e.contains("Object 'Kind' is missing in 'null'"), "{e}");
    }

    /// `net/url.Parse` behaviour `validateEndpoint` inherits, per url_test.go.
    #[test]
    fn endpoint_follows_go_net_url() {
        let ok = |e: &str| validate_endpoint(e, "endpoint").is_empty();
        // host:port without a scheme is valid (dns:// is prepended)
        assert!(ok("localhost:4317"));
        assert!(ok("localhost"));
        assert!(ok("[::1]:4317"));
        assert!(ok("dns:///localhost:4317"));
        assert!(ok("unix:///var/run/otel.sock"));
        assert!(ok("unix-abstract://name"));
        assert!(ok("DNS://localhost:4317"), "scheme is case-insensitive");
        // errors only Go's parser reports
        assert!(!ok("localhost:abc"), "non-numeric port");
        assert!(!ok("dns://localhost:abc"));
        assert!(!ok("dns://[::1"), "missing ]");
        assert!(!ok("dns://host name"), "space in host");
        assert!(!ok("dns://host%zz"), "bad escape");
        assert!(!ok("dns://a/%zz"), "bad escape in path");
        assert!(!ok("dn%2s://localhost:4317"));
        assert!(!ok("://localhost:4317"), "missing protocol scheme");
        assert!(!ok("dns://\u{7f}"), "control character");
        // wrong scheme, including none
        assert!(!ok("http://localhost:4317"));
        assert!(!ok("foo//bar"));
        let e = validate_endpoint("dn%2s://localhost:4317", "tracing.endpoint");
        assert_eq!(
            e,
            vec!["tracing.endpoint: Invalid value: \"dn%2s://localhost:4317\": parse \"dn%2s://localhost:4317\": first path segment in URL cannot contain colon"]
        );
    }

    #[test]
    fn load_reports_validation_errors_like_apply_to() {
        let dir = std::env::temp_dir().join(format!("tracing-cfg-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("t.yaml");
        std::fs::write(
            &p,
            "apiVersion: apiserver.config.k8s.io/v1\nkind: TracingConfiguration\nsamplingRatePerMillion: 2000000\n",
        )
        .unwrap();
        let e = load_tracing_config(p.to_str().unwrap()).unwrap_err();
        assert!(
            e.starts_with("failed to validate tracing configuration: samplingRatePerMillion"),
            "{e}"
        );
        assert!(validate_tracing_config_file("/nonexistent/x.yaml").is_err());
        assert!(validate_tracing_config_file("").is_ok());
        std::fs::remove_dir_all(dir).ok();
    }
}

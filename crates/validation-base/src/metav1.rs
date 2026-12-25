//! kubernetes-rs port of upstream
//! `k8s.io/apimachinery/pkg/apis/meta/v1/validation/validation.go`
//! (release-1.35).
//!
//! Mirrors upstream structure: validators return [`ErrorList`] (a
//! `Vec<Error>`) and *accumulate* every problem they find rather than
//! short-circuiting on the first failure. Field paths and error wording match
//! upstream byte-for-byte so conformance log greps stay valid.
//!
//! Upstream:
//! <https://github.com/kubernetes/kubernetes/blob/release-1.35/staging/src/k8s.io/apimachinery/pkg/apis/meta/v1/validation/validation.go>

use std::collections::HashMap;

use crate::field::{Error, ErrorList, Path};
use once_cell::sync::Lazy;
use regex::Regex;

// -- low-level "is X" helpers (port of k8s.io/apimachinery/pkg/util/validation) ----

const LABEL_KEY_FMT: &str = "([A-Za-z0-9][-A-Za-z0-9_.]*)?[A-Za-z0-9]";
const LABEL_KEY_ERR_MSG: &str =
    "must consist of alphanumeric characters, '-', '_' or '.', and must start and end with an alphanumeric character";
const LABEL_KEY_MAX_LENGTH: usize = 63;

const LABEL_VALUE_ERR_MSG: &str =
    "a valid label must be an empty string or consist of alphanumeric characters, '-', '_' or '.', and must start and end with an alphanumeric character";
const LABEL_VALUE_MAX_LENGTH: usize = 63;

const DNS1123_LABEL_FMT: &str = "[a-z0-9]([-a-z0-9]*[a-z0-9])?";
const DNS1123_LABEL_ERR_MSG: &str =
    "a lowercase RFC 1123 label must consist of lower case alphanumeric characters or '-', and must start and end with an alphanumeric character";

const DNS1035_LABEL_FMT: &str = "[a-z]([-a-z0-9]*[a-z0-9])?";
const DNS1035_LABEL_ERR_MSG: &str = "a DNS-1035 label must consist of lower case alphanumeric characters or '-', start with an alphabetic character, and end with an alphanumeric character";
const DNS1035_LABEL_MAX_LENGTH: usize = 63;
const DNS1123_LABEL_MAX_LENGTH: usize = 63;

const DNS1123_SUBDOMAIN_FMT: &str =
    "[a-z0-9]([-a-z0-9]*[a-z0-9])?(\\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*";
const DNS1123_SUBDOMAIN_ERR_MSG: &str =
    "a lowercase RFC 1123 subdomain must consist of lower case alphanumeric characters, '-' or '.', and must start and end with an alphanumeric character";
const DNS1123_SUBDOMAIN_MAX_LENGTH: usize = 253;

// Underscore-permissive subdomain — mirrors upstream
// `dns1123SubdomainFmtWithUnderscore` in
// `staging/src/k8s.io/apimachinery/pkg/util/validation/validation.go`. Gated
// by the `RelaxedDNSSearchValidation` feature in pod DNS search validation.
// Each label may carry one leading underscore (`_sip`, `_tcp`, etc.), and
// label-interior dashes/underscores are allowed; the label must still start
// and end with an alphanumeric character (after the optional leading `_`).
const DNS1123_SUBDOMAIN_FMT_WITH_UNDERSCORE: &str =
    "_?[a-z0-9]([-_a-z0-9]*[a-z0-9])?(\\._?[a-z0-9]([-_a-z0-9]*[a-z0-9])?)*";
const DNS1123_SUBDOMAIN_ERR_MSG_FG: &str =
    "a lowercase RFC 1123 subdomain must consist of lower case alphanumeric characters, '_', '-' or '.', and must start and end with an alphanumeric character";

static LABEL_KEY_RE: Lazy<Regex> =
    Lazy::new(|| Regex::new(&format!("^{LABEL_KEY_FMT}$")).expect("label key regex"));
// Label value upstream is `(labelKeyFmt)?` — i.e. either empty or a label-key.
static LABEL_VALUE_RE: Lazy<Regex> =
    Lazy::new(|| Regex::new(&format!("^({LABEL_KEY_FMT})?$")).expect("label value regex"));
static DNS1123_LABEL_RE: Lazy<Regex> =
    Lazy::new(|| Regex::new(&format!("^{DNS1123_LABEL_FMT}$")).expect("dns1123 label regex"));
static DNS1035_LABEL_RE: Lazy<Regex> =
    Lazy::new(|| Regex::new(&format!("^{DNS1035_LABEL_FMT}$")).expect("dns1035 label regex"));
static DNS1123_SUBDOMAIN_RE: Lazy<Regex> = Lazy::new(|| {
    Regex::new(&format!("^{DNS1123_SUBDOMAIN_FMT}$")).expect("dns1123 subdomain regex")
});
static DNS1123_SUBDOMAIN_WITH_UNDERSCORE_RE: Lazy<Regex> = Lazy::new(|| {
    Regex::new(&format!("^{DNS1123_SUBDOMAIN_FMT_WITH_UNDERSCORE}$"))
        .expect("dns1123 subdomain with underscore regex")
});

/// Upstream `validation.RegexError(msg, fmt, examples...)` — formats the
/// canonical "regex used for validation" tail.
pub fn regex_error(msg: &str, fmt: &str, examples: &[&str]) -> String {
    if examples.is_empty() {
        return format!("{msg} (regex used for validation is '{fmt}')");
    }
    let mut out = String::from(msg);
    out.push_str(" (e.g. ");
    for (i, ex) in examples.iter().enumerate() {
        if i > 0 {
            out.push_str(" or ");
        }
        out.push('\'');
        out.push_str(ex);
        out.push_str("', ");
    }
    out.push_str("regex used for validation is '");
    out.push_str(fmt);
    out.push_str("')");
    out
}

/// Port of upstream `IsConfigMapKey`
/// (`staging/src/k8s.io/apimachinery/pkg/util/validation/validation.go`):
/// ≤253 chars (`DNS1123SubdomainMaxLength`), matching `[-._a-zA-Z0-9]+`, and
/// not a chdir-prefix key (`.`, `..`, or anything starting with `..`). Returns
/// the upstream-style messages in upstream order. Shared with Secret data-key
/// validation (the same `IsConfigMapKey` rule applies there).
pub fn config_map_key_errors(key: &str) -> Vec<String> {
    let mut errs = Vec::new();
    if key.len() > 253 {
        errs.push(max_len_error(253));
    }
    if key.is_empty()
        || !key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_'))
    {
        // `RegexError(configMapKeyErrMsg, configMapKeyFmt, "key.name",
        // "KEY_NAME", "key-name")` (validation.go:405-417).
        errs.push(regex_error(
            "a valid config key must consist of alphanumeric characters, '-', '_' or '.'",
            "[-._a-zA-Z0-9]+",
            &["key.name", "KEY_NAME", "key-name"],
        ));
    }
    // Upstream `hasChDirPrefix`: distinct messages for `.`, `..`, and a `..`
    // prefix. The bare `.`/`..` cases and the leading-`..` case are mutually
    // exclusive (`starts_with("..")` only fires for strings longer than two
    // dots once `..` itself is handled).
    if key == "." {
        errs.push("must not be '.'".to_string());
    } else if key == ".." {
        errs.push("must not be '..'".to_string());
    } else if key.starts_with("..") {
        errs.push("must not start with '..'".to_string());
    }
    errs
}

/// `validation.IsValidPortName` (apimachinery util/validation/validation.go).
pub fn is_valid_port_name(port: &str) -> Vec<String> {
    let mut errs = Vec::new();
    if port.len() > 15 {
        errs.push("must be no more than 15 characters".to_string());
    }
    if !port
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    {
        errs.push(
            "must contain only alpha-numeric characters (a-z, 0-9), and hyphens (-)".to_string(),
        );
    }
    if !port.bytes().any(|b| b.is_ascii_lowercase()) {
        errs.push("must contain at least one letter (a-z)".to_string());
    }
    if port.contains("--") {
        errs.push("must not contain consecutive hyphens".to_string());
    }
    if !port.is_empty() && (port.starts_with('-') || port.ends_with('-')) {
        errs.push("must not begin or end with a hyphen".to_string());
    }
    errs
}

/// `validation.MaxLenError` (apimachinery/pkg/util/validation/validation.go:425):
/// the legacy validators (`IsDNS1123Subdomain`, `IsDNS1123Label`, ...).
pub fn max_len_error(length: usize) -> String {
    format!("must be no more than {length} characters")
}

/// `content.MaxLenError` (apimachinery/pkg/api/validate/content/errors.go:34):
/// the `content` validators (`IsLabelKey`, `IsLabelValue`, and `LongName`,
/// which declarative validation uses) count bytes.
pub(crate) fn content_max_len_error(length: usize) -> String {
    format!("must be no more than {length} bytes")
}

fn empty_error() -> &'static str {
    "must be non-empty"
}

/// Upstream `validation.InclusiveRangeError`
/// (staging/src/k8s.io/apimachinery/pkg/util/validation/validation.go:453).
pub fn inclusive_range_error(lo: i64, hi: i64) -> String {
    format!("must be between {lo} and {hi}, inclusive")
}

/// `minUserID`/`maxUserID`/`minGroupID`/`maxGroupID`
/// (validation.go:287-292): libcontainer's limits, 0..=1<<31-1.
const MIN_ID: i64 = 0;
const MAX_ID: i64 = i32::MAX as i64;

/// Upstream `validation.IsValidGroupID` (validation.go:295).
pub fn is_valid_group_id(gid: i64) -> Vec<String> {
    if (MIN_ID..=MAX_ID).contains(&gid) {
        return Vec::new();
    }
    vec![inclusive_range_error(MIN_ID, MAX_ID)]
}

/// Upstream `validation.IsValidUserID` (validation.go:303).
pub fn is_valid_user_id(uid: i64) -> Vec<String> {
    if (MIN_ID..=MAX_ID).contains(&uid) {
        return Vec::new();
    }
    vec![inclusive_range_error(MIN_ID, MAX_ID)]
}

/// `IsFullyQualifiedDomainName`: like `IsFullyQualifiedName` but needs at
/// least two segments and accepts one trailing dot.
pub fn is_fully_qualified_domain_name(fld_path: &Path, name: &str) -> ErrorList {
    if name.is_empty() {
        return vec![Error::required(fld_path, "")];
    }
    let name = name.strip_suffix('.').unwrap_or(name);
    let errs = is_dns1123_subdomain(name);
    if !errs.is_empty() {
        return vec![Error::invalid(fld_path, name.to_string(), errs.join(","))];
    }
    if name.split('.').count() < 2 {
        return vec![Error::invalid(
            fld_path,
            name.to_string(),
            "should be a domain with at least two segments separated by dots",
        )];
    }
    for label in name.split('.') {
        let errs = is_dns1123_label(label);
        if !errs.is_empty() {
            return vec![Error::invalid(fld_path, label.to_string(), errs.join(","))];
        }
    }
    Vec::new()
}

/// Upstream `validation.IsDNS1123Subdomain`.
pub fn is_dns1123_subdomain(value: &str) -> Vec<String> {
    let mut errs = Vec::new();
    if value.len() > DNS1123_SUBDOMAIN_MAX_LENGTH {
        errs.push(max_len_error(DNS1123_SUBDOMAIN_MAX_LENGTH));
    }
    if !DNS1123_SUBDOMAIN_RE.is_match(value) {
        errs.push(regex_error(
            DNS1123_SUBDOMAIN_ERR_MSG,
            DNS1123_SUBDOMAIN_FMT,
            &["example.com"],
        ));
    }
    errs
}

/// `content.IsDNS1123Subdomain` (api/validate/content/dns.go:64-98): the
/// declarative-validation twin of [`is_dns1123_subdomain`], whose length
/// message counts bytes.
pub fn is_dns1123_subdomain_content(value: &str) -> Vec<String> {
    let mut errs = Vec::new();
    if value.len() > DNS1123_SUBDOMAIN_MAX_LENGTH {
        errs.push(content_max_len_error(DNS1123_SUBDOMAIN_MAX_LENGTH));
    }
    if !DNS1123_SUBDOMAIN_RE.is_match(value) {
        errs.push(regex_error(
            DNS1123_SUBDOMAIN_ERR_MSG,
            DNS1123_SUBDOMAIN_FMT,
            &["example.com"],
        ));
    }
    errs
}

/// Upstream `validation.IsDNS1123SubdomainWithUnderScore` — the relaxed
/// variant that allows a single leading underscore per label. Used by pod
/// `dnsConfig.searches` when the `RelaxedDNSSearchValidation` feature gate
/// is enabled. Source:
/// `staging/src/k8s.io/apimachinery/pkg/util/validation/validation.go`.
pub fn is_dns1123_subdomain_with_underscore(value: &str) -> Vec<String> {
    let mut errs = Vec::new();
    if value.len() > DNS1123_SUBDOMAIN_MAX_LENGTH {
        errs.push(max_len_error(DNS1123_SUBDOMAIN_MAX_LENGTH));
    }
    if !DNS1123_SUBDOMAIN_WITH_UNDERSCORE_RE.is_match(value) {
        errs.push(regex_error(
            DNS1123_SUBDOMAIN_ERR_MSG_FG,
            DNS1123_SUBDOMAIN_FMT_WITH_UNDERSCORE,
            &["example.com"],
        ));
    }
    errs
}

/// Upstream `validation.IsDNS1123Label`.
pub fn is_dns1123_label(value: &str) -> Vec<String> {
    let mut errs = Vec::new();
    if value.len() > DNS1123_LABEL_MAX_LENGTH {
        errs.push(max_len_error(DNS1123_LABEL_MAX_LENGTH));
    }
    if !DNS1123_LABEL_RE.is_match(value) {
        if DNS1123_SUBDOMAIN_RE.is_match(value) {
            // It was a valid subdomain and not a valid label.  Since we
            // already checked length, it must be dots.
            errs.push("must not contain dots".to_string());
        } else {
            errs.push(regex_error(
                DNS1123_LABEL_ERR_MSG,
                DNS1123_LABEL_FMT,
                &["my-name", "123-abc"],
            ));
        }
    }
    errs
}

/// Port of upstream `validation.IsDNS1035Label`: a lowercase label that must
/// start with an alphabetic character (unlike DNS-1123, which allows a leading
/// digit), ≤63 characters.
pub fn is_dns1035_label(value: &str) -> Vec<String> {
    let mut errs = Vec::new();
    if value.len() > DNS1035_LABEL_MAX_LENGTH {
        errs.push(max_len_error(DNS1035_LABEL_MAX_LENGTH));
    }
    if !DNS1035_LABEL_RE.is_match(value) {
        errs.push(regex_error(
            DNS1035_LABEL_ERR_MSG,
            DNS1035_LABEL_FMT,
            &["my-name", "abc-123"],
        ));
    }
    errs
}

/// Upstream `content.IsLabelKey` (a.k.a. `IsQualifiedName`).
pub fn is_qualified_name(value: &str) -> Vec<String> {
    let mut errs = Vec::new();
    let parts: Vec<&str> = value.split('/').collect();
    let name: &str;
    match parts.len() {
        1 => name = parts[0],
        2 => {
            let prefix = parts[0];
            name = parts[1];
            if prefix.is_empty() {
                errs.push(format!("prefix part {}", empty_error()));
            } else {
                // `content.IsDNS1123Subdomain` (content/kube.go:56).
                for msg in is_dns1123_subdomain_content(prefix) {
                    errs.push(format!("prefix part {msg}"));
                }
            }
        }
        _ => {
            errs.push(format!(
                "a valid label key {} with an optional DNS subdomain prefix and '/' (e.g. 'example.com/MyName')",
                regex_error(LABEL_KEY_ERR_MSG, LABEL_KEY_FMT, &["MyName", "my.name", "123-abc"])
            ));
            return errs;
        }
    }
    if name.is_empty() {
        errs.push(format!("name part {}", empty_error()));
    } else if name.len() > LABEL_KEY_MAX_LENGTH {
        // content/kube.go:66.
        errs.push(format!(
            "name part {}",
            content_max_len_error(LABEL_KEY_MAX_LENGTH)
        ));
    }
    if !LABEL_KEY_RE.is_match(name) {
        errs.push(format!(
            "name part {}",
            regex_error(
                LABEL_KEY_ERR_MSG,
                LABEL_KEY_FMT,
                &["MyName", "my.name", "123-abc"]
            )
        ));
    }
    errs
}

/// Upstream `validation.IsRelaxedEnvVarName`
/// (`staging/src/k8s.io/apimachinery/pkg/util/validation/validation.go:388-403`):
/// non-empty, and every rune printable ASCII other than `=`. Go's
/// `unicode.IsPrint` counts the ASCII space, so the accepted range is
/// `' '..='~'`.
pub fn is_relaxed_env_var_name(value: &str) -> Vec<String> {
    const RELAXED_ENV_VAR_NAME_FMT_ERR_MSG: &str =
        "a valid environment variable name must consist only of printable ASCII characters other than '='";
    let mut errs = Vec::new();
    if value.is_empty() {
        errs.push("environment variable name must be non-empty".to_string());
    }
    if value.chars().any(|c| !(' '..='~').contains(&c) || c == '=') {
        errs.push(RELAXED_ENV_VAR_NAME_FMT_ERR_MSG.to_string());
    }
    errs
}

/// Upstream `IsEnvVarName`
/// (`staging/src/k8s.io/apimachinery/pkg/util/validation/validation.go:377`):
/// `[-._a-zA-Z][-._a-zA-Z0-9]*`, then `hasChDirPrefix`.
pub fn is_env_var_name(value: &str) -> Vec<String> {
    const ENV_VAR_NAME_FMT: &str = "[-._a-zA-Z][-._a-zA-Z0-9]*";
    const ENV_VAR_NAME_FMT_ERR_MSG: &str = "a valid environment variable name must consist of alphabetic characters, digits, '_', '-', or '.', and must not start with a digit";
    let mut errs = Vec::new();
    let mut chars = value.chars();
    let ok = match chars.next() {
        Some(c) if c == '-' || c == '.' || c == '_' || c.is_ascii_alphabetic() => {
            chars.all(|c| c == '-' || c == '.' || c == '_' || c.is_ascii_alphanumeric())
        }
        _ => false,
    };
    if !ok {
        errs.push(regex_error(
            ENV_VAR_NAME_FMT_ERR_MSG,
            ENV_VAR_NAME_FMT,
            &["my.env-name", "MY_ENV.NAME", "MyEnvName1"],
        ));
    }
    // `hasChDirPrefix` (validation.go:457).
    if value == "." {
        errs.push("must not be '.'".to_string());
    } else if value == ".." {
        errs.push("must not be '..'".to_string());
    } else if value.starts_with("..") {
        errs.push("must not start with '..'".to_string());
    }
    errs
}

/// Upstream `GetWarningsForIP`
/// (`staging/src/k8s.io/apimachinery/pkg/util/validation/ip.go:105-131`) for
/// an IP that has already passed validation: an IPv4-mapped IPv6 address, or
/// an IPv6 address not in RFC 5952 canonical form, draws a warning.
///
/// IPv4 octets with leading zeros, which `ParseIPSloppy` reads as decimal and
/// `netip.ParseAddr` rejects, are warned about with their decimal form.
pub fn get_warnings_for_ip(fld_path: &str, value: &str) -> Vec<String> {
    use std::net::IpAddr;
    let Some(addr) = crate::ip::parse_ip_sloppy(value) else {
        return Vec::new();
    };
    let mapped = match addr {
        IpAddr::V6(v6) => v6.to_ipv4_mapped(),
        IpAddr::V4(_) => None,
    };
    let canonical = mapped.map_or_else(|| addr.to_string(), |v4| v4.to_string());
    if value.parse::<IpAddr>().is_err() || mapped.is_some() {
        return vec![format!(
            "{fld_path}: non-standard IP address {value:?} will be considered invalid in a future Kubernetes release: use {canonical:?}"
        )];
    }
    if addr.is_ipv6() && canonical != value {
        return vec![format!(
            "{fld_path}: IPv6 address {value:?} should be in RFC 5952 canonical format ({canonical:?})"
        )];
    }
    Vec::new()
}

/// Upstream `content.IsLabelValue`.
pub fn is_valid_label_value(value: &str) -> Vec<String> {
    let mut errs = Vec::new();
    if value.len() > LABEL_VALUE_MAX_LENGTH {
        // content/kube.go:88.
        errs.push(content_max_len_error(LABEL_VALUE_MAX_LENGTH));
    }
    if !LABEL_VALUE_RE.is_match(value) {
        errs.push(regex_error(
            LABEL_VALUE_ERR_MSG,
            // Upstream renders the inner labelKeyFmt-based labelValueFmt.
            &format!("({LABEL_KEY_FMT})?"),
            &["MyValue", "my_value", "12345"],
        ));
    }
    errs
}

// -- public validators -------------------------------------------------------

/// Upstream `ValidateLabelName`.
pub fn validate_label_name(label_name: &str, fld_path: &Path) -> ErrorList {
    let mut errs = Vec::new();
    for msg in is_qualified_name(label_name) {
        errs.push(Error::invalid(fld_path, label_name, msg).with_origin("format=k8s-label-key"));
    }
    errs
}

/// Upstream `ValidateLabels`.
///
/// Note: upstream iterates a Go `map[string]string` whose order is
/// unspecified. Rust's `HashMap` shares that property. For deterministic
/// reporting we sort keys before iterating.
pub fn validate_labels(labels: &HashMap<String, String>, fld_path: &Path) -> ErrorList {
    let mut errs = Vec::new();
    let mut keys: Vec<&String> = labels.keys().collect();
    keys.sort();
    for k in keys {
        let v = &labels[k];
        errs.extend(validate_label_name(k, fld_path));
        for msg in is_valid_label_value(v) {
            errs.push(
                Error::invalid(fld_path, v.clone(), msg).with_origin("format=k8s-label-value"),
            );
        }
    }
    errs
}

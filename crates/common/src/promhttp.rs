//! The exposition half of client_golang's `promhttp.HandlerFor`, as the
//! component-base metrics handlers configure it: format negotiation (without
//! OpenMetrics, which `HandlerOpts{}` leaves off) and gzip.

use prometheus::{proto::MetricFamily, Encoder};
use std::collections::BTreeMap;
use std::io::Write;

fn accept_clauses(header: &str) -> Vec<(f32, String, BTreeMap<String, String>)> {
    let mut clauses = Vec::new();
    for clause in header.split(',') {
        let mut parts = clause.trim_matches(' ').split(';');
        let mime = parts.next().unwrap_or_default().trim_matches(' ');
        if mime != "*" && (mime.matches('/').count() != 1 || mime.ends_with('/')) {
            continue;
        }
        let mut params = BTreeMap::new();
        let mut quality: f32 = 1.0;
        for part in parts {
            let Some((key, value)) = part.split_once('=') else {
                continue;
            };
            if value.contains('=') {
                continue;
            }
            let key = key.trim_matches(' ');
            if key == "q" {
                quality = value.parse().unwrap_or(0.0);
            } else {
                params.insert(key.to_owned(), value.trim_matches(' ').to_owned());
            }
        }
        clauses.push((quality, mime.to_owned(), params));
    }
    // goautoneg/autoneg.go:62-74 compares quality and wildcard specificity.
    fn less(
        a: &(f32, String, BTreeMap<String, String>),
        b: &(f32, String, BTreeMap<String, String>),
    ) -> bool {
        if a.0 > b.0 {
            return true;
        }
        let (a_type, a_sub) = a.1.split_once('/').unwrap_or(("*", "*"));
        let (b_type, b_sub) = b.1.split_once('/').unwrap_or(("*", "*"));
        if a_type != "*" && b_type == "*" {
            return true;
        }
        a_sub != "*" && b_sub == "*"
    }
    // Insertion sort uses the upstream Less relation directly, including its
    // non-lexicographic wildcard behaviour (do not impose a stronger ordering).
    for i in 1..clauses.len() {
        let mut j = i;
        while j > 0 && less(&clauses[j], &clauses[j - 1]) {
            clauses.swap(j, j - 1);
            j -= 1;
        }
    }
    clauses
}

// vendor/github.com/prometheus/common/expfmt/encode.go:65-99: OpenMetrics is
// deliberately not negotiated by HandlerOpts{}; unsupported Accept => text.
fn format(header: &str) -> (String, String, String) {
    let mut escaping = "underscores".to_owned();
    for (_, mime, params) in accept_clauses(header) {
        if let Some(value) = params.get("escaping") {
            if ["allow-utf-8", "underscores", "dots", "values"].contains(&value.as_str()) {
                escaping.clone_from(value);
            }
        }
        if mime == "application/vnd.google.protobuf"
            && params
                .get("proto")
                .is_some_and(|v| v == "io.prometheus.client.MetricFamily")
        {
            if let Some(encoding) = params.get("encoding") {
                if ["delimited", "text", "compact-text"].contains(&encoding.as_str()) {
                    return (format!("application/vnd.google.protobuf; proto=io.prometheus.client.MetricFamily; encoding={encoding}; escaping={escaping}"), encoding.clone(), escaping);
                }
            }
        }
        if mime == "text/plain"
            && params
                .get("version")
                .is_none_or(|v| v.is_empty() || v == "0.0.4")
        {
            break;
        }
    }
    (
        format!("text/plain; version=0.0.4; charset=utf-8; escaping={escaping}"),
        "plain".to_owned(),
        escaping,
    )
}

// promhttp/http.go:465-490 and internal/github.com/golang/gddo/httputil/negotiate.go:19-39:
// identity wins equal qualities; unsupported/q=0 negotiation falls back to it.
fn encoding_specs<'a>(headers: impl Iterator<Item = &'a str>) -> Vec<(&'a str, f64)> {
    // Port header.ParseAccept, including stopping at an invalid parameter
    // within one header while continuing with other header values
    // (header/header.go:64-141).
    fn skip_space(value: &str) -> &str {
        value.trim_start_matches([' ', '\t', '\r', '\n'])
    }
    fn quality(value: &str) -> Option<(f64, &str)> {
        let first = *value.as_bytes().first()?;
        if first != b'0' && first != b'1' {
            return None;
        }
        let base = f64::from(first - b'0');
        let rest = &value[1..];
        let Some(rest) = rest.strip_prefix('.') else {
            return Some((base, rest));
        };
        let count = rest.bytes().take_while(u8::is_ascii_digit).count();
        let mut numerator: i64 = 0;
        let mut denominator: i64 = 1;
        for digit in rest.bytes().take(count) {
            numerator = numerator
                .wrapping_mul(10)
                .wrapping_add(i64::from(digit - b'0'));
            denominator = denominator.wrapping_mul(10);
        }
        Some((base + numerator as f64 / denominator as f64, &rest[count..]))
    }
    let mut specs = Vec::new();
    for mut rest in headers {
        loop {
            let count = rest
                .bytes()
                .take_while(|byte| {
                    *byte == b'/'
                        || (*byte > 32 && *byte < 127 && !b"\"(),/:;<=>?@[]\\{}".contains(byte))
                })
                .count();
            if count == 0 {
                break;
            }
            let token = &rest[..count];
            rest = skip_space(&rest[count..]);
            let mut q = 1.0;
            if let Some(parameters) = rest.strip_prefix(';') {
                let Some(value) = skip_space(parameters).strip_prefix("q=") else {
                    break;
                };
                let Some((parsed, remaining)) = quality(value) else {
                    break;
                };
                q = parsed;
                rest = remaining;
            }
            specs.push((token, q));
            let Some(remaining) = skip_space(rest).strip_prefix(',') else {
                break;
            };
            rest = skip_space(remaining);
        }
    }
    specs
}

/// Whether the `Accept-Encoding` header values ask for gzip.
pub fn wants_gzip<'a>(headers: impl Iterator<Item = &'a str>) -> bool {
    let specs = encoding_specs(headers);
    let mut best = -1.0;
    let mut selected = "identity";
    for offer in ["identity", "gzip"] {
        for (encoding, quality) in &specs {
            if *quality > best && (*encoding == offer || *encoding == "*") {
                best = *quality;
                selected = offer;
            }
        }
    }
    best > 0.0 && selected == "gzip"
}

/// gzip as `compress/gzip` writes it.
pub fn gzip(body: &[u8]) -> Vec<u8> {
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(body).expect("writing to a Vec");
    encoder.finish().expect("writing to a Vec")
}

/// `families` in the format the `Accept` header asks for, with its content
/// type.
pub fn encode(families: &[MetricFamily], accept: &str) -> prometheus::Result<(String, Vec<u8>)> {
    let (content_type, encoding, escaping) = format(accept);
    // model/metric.go:353-359 preserves legacy-valid metric/label names,
    // which prometheus validates when these collectors are registered.
    let _ = escaping;
    // `--disabled-metrics` applies to every registry.
    let families = crate::metrics_options::enabled_families(families);
    let families = families.as_ref();
    let mut body = Vec::new();
    match encoding.as_str() {
        "delimited" => prometheus::ProtobufEncoder::new().encode(families, &mut body)?,
        "text" | "compact-text" => {
            for family in families {
                let text = if encoding == "text" {
                    protobuf::text_format::print_to_string_pretty(family)
                } else {
                    protobuf::text_format::print_to_string(family)
                };
                body.extend(text.as_bytes());
                body.push(b'\n');
            }
        }
        _ => prometheus::TextEncoder::new().encode(families, &mut body)?,
    }
    Ok((content_type, body))
}

/// `processStartedAt` (component-base/metrics/http.go), in seconds since the
/// epoch.
#[cfg(feature = "axum-support")]
fn process_started_at() -> i64 {
    static STARTED: std::sync::OnceLock<i64> = std::sync::OnceLock::new();
    *STARTED.get_or_init(|| {
        crate::slis::process_start_time()
            .map_or_else(|| chrono::Utc::now().timestamp(), |s| s as i64)
    })
}

/// The `promhttp` response to a scrape of `families` with the request headers
/// `request`.
#[cfg(feature = "axum-support")]
pub fn response(
    families: &[MetricFamily],
    request: &axum::http::HeaderMap,
) -> axum::response::Response {
    use axum::http::{header, HeaderValue, StatusCode};
    use axum::response::IntoResponse;

    let accept = request
        .get(header::ACCEPT)
        .and_then(|h| h.to_str().ok())
        .unwrap_or_default();
    let (content_type, mut body) = match encode(families, accept) {
        Ok(encoded) => encoded,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("An error has occurred while serving metrics:\n\n{e}\n"),
            )
                .into_response()
        }
    };
    let compress = wants_gzip(
        request
            .get_all(header::ACCEPT_ENCODING)
            .iter()
            .filter_map(|h| h.to_str().ok()),
    );
    if compress {
        body = gzip(&body);
    }
    let mut response = (
        [
            ("Content-Type", content_type),
            ("Process-Start-Time-Unix", process_started_at().to_string()),
        ],
        body,
    )
        .into_response();
    if compress {
        response
            .headers_mut()
            .insert(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
    }
    response
}

/// `metrics.HandlerWithReset` (component-base/metrics/http.go): `DELETE` resets
/// the registry, every other method scrapes it.
#[cfg(feature = "axum-support")]
pub fn handler_with_reset(
    gather: impl Fn() -> Vec<MetricFamily> + Clone + Send + Sync + 'static,
    reset: impl Fn() + Clone + Send + Sync + 'static,
) -> axum::routing::MethodRouter {
    use axum::response::IntoResponse;
    axum::routing::any(
        move |method: axum::http::Method, headers: axum::http::HeaderMap| {
            let answer = if method == axum::http::Method::DELETE {
                reset();
                "metrics reset\n".into_response()
            } else {
                response(&gather(), &headers)
            };
            async move { answer }
        },
    )
}

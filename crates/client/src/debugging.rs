//! client-go's HTTP request logging: `debuggingRoundTripper`
//! (`client-go/transport/round_trippers.go`), installed by `DebugWrappers` at
//! `-v=6` and above, and `logBody`/`truncateBody` (`client-go/rest/request.go`)
//! at `-v=8` and above. Lines are written in klog's text format
//! (`k8s.io/klog/v2/internal/serialize/keyvalues.go`).
//!
//! `DebugDetailedTiming` (the DNS, dial and TLS timings of `-v=9`) is not
//! here: reqwest has no `httptrace` hooks.

use std::io::Write;
use std::sync::Mutex;
use std::time::Duration;

use kubernetes_rs_validation_base::field::go_quote;
use reqwest::header::HeaderMap;

enum Value<'a> {
    Str(&'a str),
    Int(u128),
}

pub(crate) struct Debugger {
    /// The `V()` level enabled in `transport/round_trippers.go`.
    round_trippers: i32,
    /// The `V()` level enabled in `rest/request.go`.
    request: i32,
    out: Mutex<Box<dyn Write + Send>>,
}

impl Debugger {
    /// `None` when neither `DebugWrappers` (`round_trippers` 6) nor `logBody`
    /// (`request` 8) would log. The two levels differ only under `--vmodule`,
    /// which klog applies per source file.
    pub(crate) fn new(
        round_trippers: i32,
        request: i32,
        out: Box<dyn Write + Send>,
    ) -> Option<Self> {
        (round_trippers >= 6 || request >= 8).then(|| Self {
            round_trippers,
            request,
            out: Mutex::new(out),
        })
    }

    /// One klog `InfoS` line, written whole.
    fn info(&self, line: u32, msg: &str, kvs: &[(&str, Value<'_>)]) {
        let mut text = format!(
            "I{} {:>7} debugging.rs:{line}] {}",
            chrono::Local::now().format("%m%d %H:%M:%S%.6f"),
            std::process::id(),
            go_quote(msg),
        );
        for (key, value) in kvs {
            text.push(' ');
            text.push_str(key);
            match value {
                Value::Int(n) => text.push_str(&format!("={n}")),
                Value::Str(s) => push_string_value(&mut text, s),
            }
        }
        text.push('\n');
        let mut out = self.out.lock().unwrap_or_else(|e| e.into_inner());
        // klog drops write errors too.
        let _ = out.write_all(text.as_bytes()).and_then(|()| out.flush());
    }

    /// The first half of `RoundTrip`.
    pub(crate) fn request(&self, request: &reqwest::Request) {
        let method = request.method().as_str();
        let url = request.url().as_str();
        if self.round_trippers >= 9 {
            let curl = to_curl(method, url, request.headers());
            self.info(line!(), "Request", &[("curlCommand", Value::Str(&curl))]);
        } else if self.round_trippers >= 7 {
            let headers = headers_string(request.headers());
            self.info(
                line!(),
                "Request",
                &[
                    ("verb", Value::Str(method)),
                    ("url", Value::Str(url)),
                    ("headers", Value::Str(&headers)),
                ],
            );
        }
    }

    /// The second half of `RoundTrip`; `response` is `None` after a transport
    /// error.
    pub(crate) fn response(
        &self,
        method: &str,
        url: &str,
        response: Option<&reqwest::Response>,
        duration: Duration,
    ) {
        if self.round_trippers < 6 {
            return;
        }
        let status = response.map(|r| r.status().to_string()).unwrap_or_default();
        let headers = response
            .map(|r| headers_string(r.headers()))
            .unwrap_or_default();
        let mut kvs = Vec::new();
        // `DebugURLTiming`: levels 6 and 9.
        if self.round_trippers == 6 || self.round_trippers >= 9 {
            kvs.push(("verb", Value::Str(method)));
            kvs.push(("url", Value::Str(url)));
        }
        kvs.push(("status", Value::Str(&status)));
        if self.round_trippers >= 8 {
            kvs.push(("headers", Value::Str(&headers)));
        }
        kvs.push(("milliseconds", Value::Int(duration.as_millis())));
        self.info(line!(), "Response", &kvs);
    }

    /// `logBody`.
    pub(crate) fn body(&self, prefix: &str, body: &[u8]) {
        if self.request < 8 {
            return;
        }
        let text = if body.iter().any(|&b| b < 0x0a) {
            truncate_body(self.request, hex_dump(body).as_bytes())
        } else {
            truncate_body(self.request, body)
        };
        self.info(line!(), prefix, &[("body", Value::Str(&text))]);
    }
}

/// What `logBody` is given for a request: the buffered bytes, empty for a
/// request without a body. `None` for a streamed body, which is not logged
/// (rest/request.go: only `if r.body == nil`, `r.body` being the reader).
pub(crate) fn loggable_body(request: &reqwest::RequestBuilder) -> Option<Vec<u8>> {
    // A streamed body cannot be cloned.
    let built = request.try_clone()?.build().ok()?;
    match built.body() {
        None => Some(Vec::new()),
        Some(body) => body.as_bytes().map(<[u8]>::to_vec),
    }
}

/// `writeStringValue`.
fn push_string_value(out: &mut String, value: &str) {
    if !value.contains('\n') {
        out.push('=');
        out.push_str(&go_quote(value));
        return;
    }
    out.push_str("=<\n");
    for line in value.split_inclusive('\n') {
        out.push('\t');
        out.push_str(line);
    }
    if !value.ends_with('\n') {
        out.push('\n');
    }
    out.push_str(" >");
}

/// `truncateBody`.
fn truncate_body(verbosity: i32, body: &[u8]) -> String {
    let max = match verbosity {
        10.. => body.len(),
        9 => 10240,
        _ => 1024,
    };
    if body.len() <= max {
        return String::from_utf8_lossy(body).into_owned();
    }
    format!(
        "{} [truncated {} chars]",
        String::from_utf8_lossy(&body[..max]),
        body.len() - max
    )
}

/// Go's `hex.Dump`.
fn hex_dump(data: &[u8]) -> String {
    let mut out = String::new();
    for (row, chunk) in data.chunks(16).enumerate() {
        out.push_str(&format!("{:08x}  ", row * 16));
        for i in 0..16 {
            match chunk.get(i) {
                Some(b) => out.push_str(&format!("{b:02x} ")),
                None => out.push_str("   "),
            }
            if i == 7 || i == 15 {
                out.push(' ');
            }
        }
        out.push('|');
        out.extend(chunk.iter().map(|&b| match b {
            32..=126 => b as char,
            _ => '.',
        }));
        out.push_str("|\n");
    }
    out
}

/// `textproto.CanonicalMIMEHeaderKey`, which Go's header maps are keyed by.
fn canonical_key(name: &str) -> String {
    let mut upper = true;
    name.chars()
        .map(|c| {
            let c = if upper {
                c.to_ascii_uppercase()
            } else {
                c.to_ascii_lowercase()
            };
            upper = c == '-';
            c
        })
        .collect()
}

/// `maskValue`.
fn mask_value(key: &str, value: &str) -> String {
    if !key.eq_ignore_ascii_case("Authorization") {
        return value.to_string();
    }
    if value.is_empty() {
        return String::new();
    }
    let auth_type = match value.find(' ') {
        Some(i) if i > 0 => &value[..i],
        _ => value,
    };
    if !["bearer", "basic", "negotiate"].contains(&auth_type.to_lowercase().as_str()) {
        return "<masked>".to_string();
    }
    if value.len() > auth_type.len() + 1 {
        format!("{auth_type} <masked>")
    } else {
        auth_type.to_string()
    }
}

/// Every header as (canonical key, masked value), sorted by key.
fn masked_headers(headers: &HeaderMap) -> Vec<(String, String)> {
    let mut all: Vec<(String, String)> = headers
        .iter()
        .map(|(name, value)| {
            let key = canonical_key(name.as_str());
            let value = mask_value(&key, &String::from_utf8_lossy(value.as_bytes()));
            (key, value)
        })
        .collect();
    all.sort_by(|a, b| a.0.cmp(&b.0));
    all
}

/// `headersMap.String`.
fn headers_string(headers: &HeaderMap) -> String {
    masked_headers(headers)
        .iter()
        .map(|(k, v)| format!("{k}: {v}\n"))
        .collect()
}

/// `requestInfo.toCurl`.
fn to_curl(method: &str, url: &str, headers: &HeaderMap) -> String {
    let headers: String = masked_headers(headers)
        .iter()
        .map(|(k, v)| format!(" -H {}", go_quote(&format!("{k}: {v}"))))
        .collect();
    format!("curl -v -X{method} {headers} '{url}'\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mask_value_hides_credentials() {
        for (value, want) in [
            ("", ""),
            ("Bearer abc", "Bearer <masked>"),
            ("basic dXNlcg==", "basic <masked>"),
            ("Negotiate", "Negotiate"),
            ("Bearer ", "Bearer"),
            ("abc", "<masked>"),
            ("Token abc", "<masked>"),
        ] {
            assert_eq!(mask_value("authorization", value), want, "{value:?}");
        }
        assert_eq!(mask_value("Accept", "abc"), "abc");
    }

    #[test]
    fn hex_dump_matches_go() {
        assert_eq!(
            hex_dump(b"0123456789:;<=>?@\x00"),
            "00000000  30 31 32 33 34 35 36 37  38 39 3a 3b 3c 3d 3e 3f  |0123456789:;<=>?|\n\
             00000010  40 00                                             |@.|\n"
        );
    }

    #[test]
    fn bodies_are_truncated_by_verbosity() {
        let body = vec![b'a'; 11000];
        assert_eq!(
            truncate_body(8, &body),
            format!("{} [truncated 9976 chars]", "a".repeat(1024))
        );
        assert_eq!(
            truncate_body(9, &body),
            format!("{} [truncated 760 chars]", "a".repeat(10240))
        );
        assert_eq!(truncate_body(10, &body).len(), 11000);
    }

    #[test]
    fn a_streamed_request_body_is_not_logged() {
        let client = reqwest::Client::new();
        let post = || client.post("http://127.0.0.1:1");
        assert_eq!(loggable_body(&post()), Some(Vec::new()));
        assert_eq!(loggable_body(&post().body("x")), Some(b"x".to_vec()));
        let stream = futures::stream::iter([Ok::<_, std::io::Error>("x")]);
        let streamed = post().body(reqwest::Body::wrap_stream(stream));
        assert_eq!(loggable_body(&streamed), None);
    }

    #[test]
    fn multi_line_values_are_indented() {
        let mut out = String::new();
        push_string_value(&mut out, "a\nb");
        assert_eq!(out, "=<\n\ta\n\tb\n >");
    }
}

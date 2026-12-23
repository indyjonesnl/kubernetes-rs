//! `http.ServeContent` (Go `net/http/fs.go`), which kube-openapi serves both
//! OpenAPI documents with (`pkg/handler/handler.go`, `pkg/handler3/handler.go`):
//! `checkPreconditions`, `Last-Modified` and byte ranges.

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::Response;

/// `timedSpec.lastModified` of the document at `path`: when the content that
/// hashes to `etag` was built, that is, the first time it was served since it
/// last changed.
pub fn last_modified(path: &str, etag: &str) -> SystemTime {
    static BUILT: OnceLock<Mutex<HashMap<String, (String, SystemTime)>>> = OnceLock::new();
    let mut built = BUILT
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    match built.get(path) {
        Some((current, at)) if current == etag => *at,
        _ => {
            let now = SystemTime::now();
            built.insert(path.to_string(), (etag.to_string(), now));
            now
        }
    }
}

fn get(headers: &HeaderMap, name: HeaderName) -> &str {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
}

/// `scanETag`: the leading entity tag of `s` and what follows it.
fn scan_etag(s: &str) -> Option<(&str, &str)> {
    let s = s.trim();
    let start = if s.starts_with("W/") { 2 } else { 0 };
    let bytes = s.as_bytes();
    if bytes.len() < start + 2 || bytes[start] != b'"' {
        return None;
    }
    for (i, &c) in bytes.iter().enumerate().skip(start + 1) {
        match c {
            b'"' => return Some((&s[..=i], &s[i + 1..])),
            0x21 | 0x23..=0x7e | 0x80.. => {}
            _ => return None,
        }
    }
    None
}

/// `etagStrongMatch`.
fn etag_strong_match(a: &str, b: &str) -> bool {
    a == b && a.starts_with('"')
}

/// `etagWeakMatch`.
fn etag_weak_match(a: &str, b: &str) -> bool {
    a.strip_prefix("W/").unwrap_or(a) == b.strip_prefix("W/").unwrap_or(b)
}

/// Whether any tag of an `If-Match` / `If-None-Match` list matches.
fn any_etag(list: &str, matches: impl Fn(&str) -> bool) -> bool {
    let mut rest = list;
    loop {
        rest = rest.trim_start();
        if let Some(after) = rest.strip_prefix(',') {
            rest = after;
            continue;
        }
        if rest.starts_with('*') {
            return true;
        }
        match scan_etag(rest) {
            Some((etag, remain)) if !matches(etag) => rest = remain,
            Some(_) => return true,
            None => return false,
        }
    }
}

/// Seconds since the epoch; `Last-Modified` drops the sub-second part.
fn unix_secs(t: SystemTime) -> u64 {
    t.duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_secs()
}

fn http_date(value: &str) -> Option<u64> {
    httpdate::parse_http_date(value).ok().map(unix_secs)
}

fn empty(status: StatusCode) -> Response {
    let mut response = Response::new(Body::empty());
    *response.status_mut() = status;
    response
}

/// `checkPreconditions`: the status when a precondition ends the request (412,
/// or the 304 of `writeNotModified`), else the `Range` to honour.
fn check_preconditions<'a>(
    headers: &'a HeaderMap,
    etag: &str,
    modified: u64,
) -> Result<&'a str, StatusCode> {
    let if_match = get(headers, header::IF_MATCH);
    let precondition_holds = if !if_match.is_empty() {
        any_etag(if_match, |t| etag_strong_match(t, etag))
    } else {
        http_date(get(headers, header::IF_UNMODIFIED_SINCE)).is_none_or(|t| modified <= t)
    };
    if !precondition_holds {
        return Err(StatusCode::PRECONDITION_FAILED);
    }
    let if_none_match = get(headers, header::IF_NONE_MATCH);
    let not_modified = if !if_none_match.is_empty() {
        any_etag(if_none_match, |t| etag_weak_match(t, etag))
    } else {
        http_date(get(headers, header::IF_MODIFIED_SINCE)).is_some_and(|t| modified <= t)
    };
    if not_modified {
        return Err(StatusCode::NOT_MODIFIED);
    }
    let range = get(headers, header::RANGE);
    // `checkIfRange`: an entity tag or a date that no longer holds drops the range.
    let if_range = get(headers, header::IF_RANGE);
    let range_holds = if if_range.is_empty() {
        true
    } else if let Some((tag, _)) = scan_etag(if_range) {
        etag_strong_match(tag, etag)
    } else {
        http_date(if_range).is_some_and(|t| t == modified)
    };
    Ok(if range_holds { range } else { "" })
}

/// One `httpRange`: first byte and length.
type ByteRange = (u64, u64);

const INVALID_RANGE: &str = "invalid range";
/// `errNoOverlap`.
const NO_OVERLAP: &str = "invalid range: failed to overlap";

/// `parseRange`.
fn parse_range(s: &str, size: u64) -> Result<Vec<ByteRange>, &'static str> {
    if s.is_empty() {
        return Ok(Vec::new());
    }
    let specs = s.strip_prefix("bytes=").ok_or(INVALID_RANGE)?;
    // `strconv.ParseInt`, negative values refused.
    let number = |v: &str| {
        v.parse::<i64>()
            .ok()
            .and_then(|v| u64::try_from(v).ok())
            .ok_or(INVALID_RANGE)
    };
    let mut ranges = Vec::new();
    let mut no_overlap = false;
    for spec in specs.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let (start, end) = spec.split_once('-').ok_or(INVALID_RANGE)?;
        let (start, end) = (start.trim(), end.trim());
        if start.is_empty() {
            // `<suffix-length>`
            if end.starts_with('-') {
                return Err(INVALID_RANGE);
            }
            let length = number(end)?.min(size);
            ranges.push((size - length, length));
            continue;
        }
        let start = number(start)?;
        if start >= size {
            no_overlap = true;
            continue;
        }
        if end.is_empty() {
            ranges.push((start, size - start));
            continue;
        }
        let end = number(end)?;
        if start > end {
            return Err(INVALID_RANGE);
        }
        ranges.push((start, end.min(size - 1) - start + 1));
    }
    if no_overlap && ranges.is_empty() {
        return Err(NO_OVERLAP);
    }
    Ok(ranges)
}

fn content_range((start, length): ByteRange, size: u64) -> String {
    // Go prints `start+length-1` signed: `-1` for an empty range at 0.
    format!("bytes {start}-{}/{size}", (start + length) as i64 - 1)
}

/// `serveError` for an unsatisfiable range.
fn range_error(message: &str, size: Option<u64>) -> Response {
    let mut response = Response::new(Body::from(format!("{message}\n")));
    *response.status_mut() = StatusCode::RANGE_NOT_SATISFIABLE;
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    if let Some(value) = size.and_then(|s| format!("bytes */{s}").parse().ok()) {
        headers.insert(header::CONTENT_RANGE, value);
    }
    response
}

fn set(headers: &mut HeaderMap, name: HeaderName, value: &str) {
    if let Ok(value) = HeaderValue::from_str(value) {
        headers.insert(name, value);
    }
}

/// `http.ServeContent` for a GET of a document with entity tag `etag` (unquoted)
/// last modified at `modified`. `content` yields the content type and the body;
/// it is not called for a 304.
pub fn serve_content(
    request: &HeaderMap,
    etag: &str,
    modified: SystemTime,
    content: impl FnOnce() -> (&'static str, Vec<u8>),
) -> Response {
    let etag = format!("\"{etag}\"");
    let range = match check_preconditions(request, &etag, unix_secs(modified)) {
        Ok(range) => range,
        Err(status) => {
            let mut response = empty(status);
            set(response.headers_mut(), header::ETAG, &etag);
            // `setLastModified` runs before `checkPreconditions`, and
            // kube-openapi sets `Content-Type` before `ServeContent`; only
            // `writeNotModified` takes them away again (the ETag is there).
            if status == StatusCode::PRECONDITION_FAILED {
                set(response.headers_mut(), header::CONTENT_TYPE, content().0);
                set(
                    response.headers_mut(),
                    header::LAST_MODIFIED,
                    &httpdate::fmt_http_date(modified),
                );
            }
            return response;
        }
    };
    let (content_type, mut body) = content();
    let size = body.len() as u64;
    let mut ranges = match parse_range(range, size) {
        Ok(ranges) => ranges,
        // A Range on an empty document is ignored.
        Err(NO_OVERLAP) if size == 0 => Vec::new(),
        Err(NO_OVERLAP) => return range_error(NO_OVERLAP, Some(size)),
        Err(e) => return range_error(e, None),
    };
    // More bytes asked for than there are: "probably an attack".
    if ranges.iter().map(|r| r.1).fold(0, u64::saturating_add) > size {
        ranges.clear();
    }
    let mut status = StatusCode::OK;
    let mut headers = HeaderMap::new();
    set(&mut headers, header::CONTENT_TYPE, content_type);
    match ranges.as_slice() {
        [] => {}
        &[(start, length)] => {
            status = StatusCode::PARTIAL_CONTENT;
            set(
                &mut headers,
                header::CONTENT_RANGE,
                &content_range((start, length), size),
            );
            body = body[start as usize..(start + length) as usize].to_vec();
        }
        many => {
            status = StatusCode::PARTIAL_CONTENT;
            // `multipart.Writer`
            let boundary = format!(
                "{}{}",
                uuid::Uuid::new_v4().simple(),
                uuid::Uuid::new_v4().simple()
            );
            set(
                &mut headers,
                header::CONTENT_TYPE,
                &format!("multipart/byteranges; boundary={boundary}"),
            );
            let mut parts = Vec::new();
            for (i, &(start, length)) in many.iter().enumerate() {
                let newline = if i == 0 { "" } else { "\r\n" };
                parts.extend_from_slice(
                    format!(
                        "{newline}--{boundary}\r\nContent-Range: {}\r\nContent-Type: {content_type}\r\n\r\n",
                        content_range((start, length), size)
                    )
                    .as_bytes(),
                );
                parts.extend_from_slice(&body[start as usize..(start + length) as usize]);
            }
            parts.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
            body = parts;
        }
    }
    set(&mut headers, header::ETAG, &etag);
    set(
        &mut headers,
        header::LAST_MODIFIED,
        &httpdate::fmt_http_date(modified),
    );
    set(&mut headers, header::ACCEPT_RANGES, "bytes");
    set(
        &mut headers,
        header::CONTENT_LENGTH,
        &body.len().to_string(),
    );
    let mut response = Response::new(Body::from(body));
    *response.status_mut() = status;
    *response.headers_mut() = headers;
    response
}

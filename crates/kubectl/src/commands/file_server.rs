//! The static files of `kubectl proxy --www`: Go's
//! `http.StripPrefix(prefix, http.FileServer(http.Dir(base)))`
//! (`newFileHandler`, staging/src/k8s.io/kubectl/pkg/proxy/proxy_server.go),
//! ported from Go's net/http/fs.go, net/http/sniff.go and mime/type_unix.go.
//!
//! As in Go, a file is copied to the client as the client reads it.

use std::collections::{HashMap, HashSet, VecDeque};
use std::ffi::OsStr;
use std::fs::{File, Metadata};
use std::io::{ErrorKind, Read, SeekFrom};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::SystemTime;

use bytes::Bytes;
use chrono::{DateTime, NaiveDateTime, Utc};
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::Frame;
use hyper::header::{self, HeaderMap, HeaderName, HeaderValue};
use hyper::{Method, Response, StatusCode};
use percent_encoding::percent_encode;
use tokio::io::{AsyncReadExt, AsyncSeekExt};

/// `sniffLen` (sniff.go).
const SNIFF_LEN: u64 = 512;
const INDEX_PAGE: &[u8] = b"/index.html";
/// The buffer of `io.CopyN`.
const COPY_BUFFER: u64 = 32 * 1024;

/// The body of a response of the proxy.
pub type ReplyBody = UnsyncBoxBody<Bytes, std::io::Error>;
type Reply = Response<ReplyBody>;

/// A body that is already in memory.
pub fn full(bytes: impl Into<Bytes>) -> ReplyBody {
    Full::new(bytes.into())
        .map_err(|never| match never {})
        .boxed_unsync()
}

/// The parts of a request that the file server looks at.
pub struct FileRequest {
    pub method: Method,
    /// `URL.Path` after `StripPrefix`: unescaped, without the prefix.
    pub path: Vec<u8>,
    pub query: Option<String>,
    pub headers: HeaderMap,
}

fn respond(status: StatusCode, body: impl Into<Bytes>) -> Reply {
    let mut response = Response::new(full(body));
    *response.status_mut() = status;
    response
}

fn set(response: &mut Reply, name: HeaderName, value: &str) {
    if let Ok(value) = HeaderValue::from_str(value) {
        response.headers_mut().insert(name, value);
    }
}

/// `http.Error`.
fn error(status: StatusCode, message: &str) -> Reply {
    let mut response = respond(status, format!("{message}\n"));
    set(
        &mut response,
        header::CONTENT_TYPE,
        "text/plain; charset=utf-8",
    );
    set(&mut response, header::X_CONTENT_TYPE_OPTIONS, "nosniff");
    response
}

/// `toHTTPError`, with `mapOpenError`'s "a parent is not a directory".
fn open_error(err: &std::io::Error) -> Reply {
    match err.kind() {
        ErrorKind::NotFound | ErrorKind::NotADirectory => {
            error(StatusCode::NOT_FOUND, "404 page not found")
        }
        ErrorKind::PermissionDenied => error(StatusCode::FORBIDDEN, "403 Forbidden"),
        _ => error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "500 Internal Server Error",
        ),
    }
}

/// `localRedirect`: the location stays relative.
fn local_redirect(request: &FileRequest, mut location: Vec<u8>) -> Reply {
    if let Some(query) = request.query.as_deref().filter(|q| !q.is_empty()) {
        location.push(b'?');
        location.extend_from_slice(query.as_bytes());
    }
    // Go's header writer replaces line breaks.
    for byte in &mut location {
        if matches!(byte, b'\r' | b'\n') {
            *byte = b' ';
        }
    }
    let mut response = respond(StatusCode::MOVED_PERMANENTLY, Bytes::new());
    if let Ok(value) = HeaderValue::from_bytes(&location) {
        response.headers_mut().insert(header::LOCATION, value);
    }
    response
}

/// Go's `path.Clean` of a rooted path.
fn clean(path: &[u8]) -> Vec<u8> {
    let mut segments: Vec<&[u8]> = Vec::new();
    for segment in path.split(|b| *b == b'/') {
        match segment {
            b"" | b"." => {}
            b".." => {
                segments.pop();
            }
            _ => segments.push(segment),
        }
    }
    let mut cleaned = vec![b'/'];
    cleaned.extend(segments.join(&b'/'));
    cleaned
}

/// Go's `path.Base` of a rooted path.
fn base(path: &[u8]) -> &[u8] {
    path.split(|b| *b == b'/')
        .rfind(|segment| !segment.is_empty())
        .unwrap_or(b"/")
}

/// `Dir.Open`: `name` is cleaned, so it cannot leave `root`.
fn open(root: &Path, name: &[u8]) -> std::io::Result<(File, Metadata, PathBuf)> {
    let cleaned = clean(name);
    let relative = &cleaned[1..];
    let full = if relative.is_empty() {
        root.to_path_buf()
    } else {
        root.join(OsStr::from_bytes(relative))
    };
    let file = File::open(&full)?;
    let metadata = file.metadata()?;
    Ok((file, metadata, full))
}

/// `fileHandler.ServeHTTP` and `serveFile` with `redirect` set.
pub fn serve_file(root: &Path, request: &FileRequest) -> Reply {
    let mut url = request.path.clone();
    if !url.starts_with(b"/") {
        url.insert(0, b'/');
    }
    if url.ends_with(INDEX_PAGE) {
        return local_redirect(request, b"./".to_vec());
    }
    let name = clean(&url);
    let (mut file, mut metadata, mut full) = match open(root, &name) {
        Ok(opened) => opened,
        Err(err) => return open_error(&err),
    };

    // Redirect to the canonical path: / at the end of a directory's url.
    if metadata.is_dir() {
        if !url.ends_with(b"/") {
            let mut location = base(&url).to_vec();
            location.push(b'/');
            return local_redirect(request, location);
        }
    } else if url.ends_with(b"/") {
        let mut location = b"../".to_vec();
        location.extend_from_slice(base(&url));
        return local_redirect(request, location);
    }

    // The contents of index.html for a directory, if present.
    if metadata.is_dir() {
        let mut index = name.strip_suffix(b"/").unwrap_or(&name).to_vec();
        index.extend_from_slice(INDEX_PAGE);
        if let Ok(opened) = open(root, &index) {
            (file, metadata, full) = opened;
        }
    }

    let modified = modified_seconds(&metadata);
    if metadata.is_dir() {
        if not_modified_since(request, modified) == Some(true) {
            return write_not_modified(modified);
        }
        let mut response = dir_list(&full);
        if response.status() == StatusCode::OK {
            set_last_modified(&mut response, modified);
        }
        return response;
    }

    let file_name = full.file_name().map(OsStr::as_bytes).unwrap_or_default();
    serve_content(request, file_name, modified, metadata.len(), file)
}

/// `dirList`.
fn dir_list(path: &Path) -> Reply {
    let entries = std::fs::read_dir(path).and_then(|entries| {
        entries
            .map(|entry| {
                let entry = entry?;
                Ok((entry.file_name(), entry.file_type()?.is_dir()))
            })
            .collect::<std::io::Result<Vec<_>>>()
    });
    let Ok(mut entries) = entries else {
        return error(StatusCode::INTERNAL_SERVER_ERROR, "Error reading directory");
    };
    entries.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));

    let mut body = b"<!doctype html>\n\
        <meta name=\"viewport\" content=\"width=device-width\">\n<pre>\n"
        .to_vec();
    for (name, is_dir) in entries {
        let mut name = name.into_vec();
        if is_dir {
            name.push(b'/');
        }
        body.extend_from_slice(b"<a href=\"");
        body.extend_from_slice(url_string(&name).as_bytes());
        body.extend_from_slice(b"\">");
        for byte in name {
            match byte {
                b'&' => body.extend_from_slice(b"&amp;"),
                b'<' => body.extend_from_slice(b"&lt;"),
                b'>' => body.extend_from_slice(b"&gt;"),
                b'"' => body.extend_from_slice(b"&#34;"),
                b'\'' => body.extend_from_slice(b"&#39;"),
                _ => body.push(byte),
            }
        }
        body.extend_from_slice(b"</a>\n");
    }
    body.extend_from_slice(b"</pre>\n");
    let mut response = respond(StatusCode::OK, body);
    set(
        &mut response,
        header::CONTENT_TYPE,
        "text/html; charset=utf-8",
    );
    response
}

/// `url.URL{Path: name}.String()`: a colon in the first segment would read as
/// a scheme, so `./` goes before it.
fn url_string(name: &[u8]) -> String {
    let escaped = percent_encode(name, &super::proxy::PATH_ESCAPED).to_string();
    let first = escaped.split('/').next().unwrap_or_default();
    if first.contains(':') {
        format!("./{escaped}")
    } else {
        escaped
    }
}

/// The modification time in whole seconds, `None` if `isZeroTime`.
fn modified_seconds(metadata: &Metadata) -> Option<i64> {
    let modified: SystemTime = metadata.modified().ok()?;
    Some(DateTime::<Utc>::from(modified).timestamp()).filter(|s| *s != 0)
}

fn set_last_modified(response: &mut Reply, modified: Option<i64>) {
    if let Some(time) = modified.and_then(|s| DateTime::<Utc>::from_timestamp(s, 0)) {
        let formatted = time.format("%a, %d %b %Y %H:%M:%S GMT").to_string();
        set(response, header::LAST_MODIFIED, &formatted);
    }
}

/// `ParseTime`: RFC 1123, RFC 850 and ANSI C. The weekday is not checked.
fn parse_time(value: &str) -> Option<i64> {
    let (_, rest) = value.split_once(' ')?;
    [
        "%d %b %Y %H:%M:%S GMT",
        "%d-%b-%y %H:%M:%S GMT",
        "%b %e %H:%M:%S %Y",
    ]
    .iter()
    .find_map(|format| NaiveDateTime::parse_from_str(rest, format).ok())
    .map(|time| time.and_utc().timestamp())
}

fn header_value<'a>(request: &'a FileRequest, name: &HeaderName) -> &'a str {
    request
        .headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
}

fn is_get_or_head(request: &FileRequest) -> bool {
    request.method == Method::GET || request.method == Method::HEAD
}

/// Whether the date in header `name` is not before `modified`; `None` if
/// there is nothing to compare.
fn date_covers(request: &FileRequest, name: &HeaderName, modified: Option<i64>) -> Option<bool> {
    let time = parse_time(header_value(request, name))?;
    Some(modified? <= time)
}

/// `checkIfModifiedSince`, `Some(true)` being its `condFalse`.
fn not_modified_since(request: &FileRequest, modified: Option<i64>) -> Option<bool> {
    if !is_get_or_head(request) {
        return None;
    }
    date_covers(request, &header::IF_MODIFIED_SINCE, modified)
}

fn write_not_modified(modified: Option<i64>) -> Reply {
    let mut response = respond(StatusCode::NOT_MODIFIED, Bytes::new());
    set_last_modified(&mut response, modified);
    response
}

/// Whether a list of entity tags has `*`. The file server sets no `Etag`, so
/// no tag in the list can match.
fn matches_any(mut list: &str) -> bool {
    loop {
        list = list.trim_start_matches([' ', '\t', ',']);
        if list.starts_with('*') {
            return true;
        }
        match scan_etag(list) {
            Some(rest) => list = rest,
            None => return false,
        }
    }
}

/// `scanETag`: what follows the entity tag at the start of `value`.
fn scan_etag(value: &str) -> Option<&str> {
    let tag = value.strip_prefix("W/").unwrap_or(value);
    let quoted = tag.strip_prefix('"')?;
    let end = quoted.find(|c: char| !(c == '!' || ('#'..='~').contains(&c) || !c.is_ascii()))?;
    quoted[end..].strip_prefix('"')
}

/// `checkPreconditions`: the response that ends the request, or the `Range`
/// header to honour.
// The response is returned once, so its size does not matter.
#[allow(clippy::result_large_err)]
fn check_preconditions(request: &FileRequest, modified: Option<i64>) -> Result<&str, Reply> {
    let precondition_failed = || {
        let mut response = respond(StatusCode::PRECONDITION_FAILED, Bytes::new());
        set_last_modified(&mut response, modified);
        response
    };
    let if_match = header_value(request, &header::IF_MATCH);
    let matched = if if_match.is_empty() {
        date_covers(request, &header::IF_UNMODIFIED_SINCE, modified)
    } else {
        Some(matches_any(if_match))
    };
    if matched == Some(false) {
        return Err(precondition_failed());
    }
    let if_none_match = header_value(request, &header::IF_NONE_MATCH);
    if if_none_match.is_empty() {
        if not_modified_since(request, modified) == Some(true) {
            return Err(write_not_modified(modified));
        }
    } else if matches_any(if_none_match) {
        return Err(if is_get_or_head(request) {
            write_not_modified(modified)
        } else {
            precondition_failed()
        });
    }
    // `checkIfRange`: only a date can match.
    let range = header_value(request, &header::RANGE);
    let if_range = header_value(request, &header::IF_RANGE);
    if !range.is_empty() && is_get_or_head(request) && !if_range.is_empty() {
        let current =
            scan_etag(if_range).is_none() && modified.is_some() && parse_time(if_range) == modified;
        if !current {
            return Ok("");
        }
    }
    Ok(range)
}

/// `httpRange`.
#[derive(Debug, Clone, Copy)]
struct ByteRange {
    start: u64,
    length: u64,
}

impl ByteRange {
    fn content_range(&self, size: u64) -> String {
        let end = (self.start + self.length).wrapping_sub(1) as i64;
        format!("bytes {}-{end}/{size}", self.start)
    }
}

enum RangeError {
    Invalid,
    NoOverlap,
}

/// `parseRange`.
fn parse_range(header: &str, size: u64) -> Result<Vec<ByteRange>, RangeError> {
    if header.is_empty() {
        return Ok(Vec::new());
    }
    let list = header.strip_prefix("bytes=").ok_or(RangeError::Invalid)?;
    let number = |s: &str| -> Result<u64, RangeError> {
        let value: i64 = s.parse().map_err(|_| RangeError::Invalid)?;
        u64::try_from(value).map_err(|_| RangeError::Invalid)
    };
    let trim = |c: char| matches!(c, ' ' | '\t' | '\r' | '\n');
    let mut ranges = Vec::new();
    let mut no_overlap = false;
    for range in list.split(',') {
        let range = range.trim_matches(trim);
        if range.is_empty() {
            continue;
        }
        let (start, end) = range.split_once('-').ok_or(RangeError::Invalid)?;
        let (start, end) = (start.trim_matches(trim), end.trim_matches(trim));
        if start.is_empty() {
            // The length of a suffix.
            if end.starts_with('-') {
                return Err(RangeError::Invalid);
            }
            let length = number(end)?.min(size);
            ranges.push(ByteRange {
                start: size - length,
                length,
            });
            continue;
        }
        let start = number(start)?;
        if start >= size {
            no_overlap = true;
            continue;
        }
        let length = if end.is_empty() {
            size - start
        } else {
            let end = number(end)?;
            if start > end {
                return Err(RangeError::Invalid);
            }
            end.min(size - 1) - start + 1
        };
        ranges.push(ByteRange { start, length });
    }
    if no_overlap && ranges.is_empty() {
        return Err(RangeError::NoOverlap);
    }
    Ok(ranges)
}

/// A piece of a response: its own bytes, or a part of the file.
enum Segment {
    Bytes(Bytes),
    File { start: u64, length: u64 },
}

impl Segment {
    fn length(&self) -> u64 {
        match self {
            Segment::Bytes(bytes) => bytes.len() as u64,
            Segment::File { length, .. } => *length,
        }
    }
}

/// What is left to send of a response with file contents.
struct Copying {
    file: tokio::fs::File,
    segments: VecDeque<Segment>,
    /// The bytes left of the part of the file being sent.
    left: u64,
}

impl Copying {
    async fn next(&mut self) -> std::io::Result<Option<Bytes>> {
        while self.left == 0 {
            match self.segments.pop_front() {
                None => return Ok(None),
                Some(Segment::Bytes(bytes)) => return Ok(Some(bytes)),
                Some(Segment::File { start, length }) => {
                    self.file.seek(SeekFrom::Start(start)).await?;
                    self.left = length;
                }
            }
        }
        let mut buffer = vec![0; self.left.min(COPY_BUFFER) as usize];
        let read = self.file.read(&mut buffer).await?;
        // The file shrank: the connection ends short of `Content-Length`.
        if read == 0 {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        buffer.truncate(read);
        self.left -= read as u64;
        Ok(Some(buffer.into()))
    }
}

/// A body that reads the file as it is sent.
fn copy_body(file: File, segments: VecDeque<Segment>) -> ReplyBody {
    let copying = Copying {
        file: tokio::fs::File::from_std(file),
        segments,
        left: 0,
    };
    // `None` after an error, which ends the body.
    let frames = futures::stream::unfold(Some(copying), |copying| async move {
        let mut copying = copying?;
        match copying.next().await {
            Ok(bytes) => bytes.map(|bytes| (Ok(Frame::data(bytes)), Some(copying))),
            Err(err) => Some((Err(err), None)),
        }
    });
    BodyExt::boxed_unsync(StreamBody::new(frames))
}

/// `serveContent`.
fn serve_content(
    request: &FileRequest,
    name: &[u8],
    modified: Option<i64>,
    size: u64,
    mut file: File,
) -> Reply {
    let range = match check_preconditions(request, modified) {
        Ok(range) => range,
        Err(response) => return response,
    };

    // `filepath.Ext`, then a sniff of the first block.
    let extension = name
        .iter()
        .rposition(|b| *b == b'.')
        .and_then(|dot| std::str::from_utf8(&name[dot..]).ok());
    let content_type = match extension.and_then(|e| mime_types().by_extension(e)) {
        Some(known) => known.to_string(),
        None => {
            let mut head = Vec::new();
            // As in Go, a failed read sniffs what was read.
            let _ = (&mut file).take(SNIFF_LEN).read_to_end(&mut head);
            detect_content_type(&head).to_string()
        }
    };

    let ranges = match parse_range(range, size) {
        Ok(ranges) => ranges,
        // Some clients always send a Range header to limit the response.
        Err(RangeError::NoOverlap) if size == 0 => Vec::new(),
        Err(RangeError::NoOverlap) => {
            let mut response = error(
                StatusCode::RANGE_NOT_SATISFIABLE,
                "invalid range: failed to overlap",
            );
            set(
                &mut response,
                header::CONTENT_RANGE,
                &format!("bytes */{size}"),
            );
            return response;
        }
        Err(RangeError::Invalid) => {
            return error(StatusCode::RANGE_NOT_SATISFIABLE, "invalid range")
        }
    };
    // More than the file itself: an attack or a dumb client.
    let total = ranges
        .iter()
        .fold(0u64, |sum, r| sum.saturating_add(r.length));
    let ranges = if total > size { Vec::new() } else { ranges };

    let mut segments = VecDeque::new();
    let mut status = StatusCode::OK;
    let mut content_range = None;
    let mut body_type = content_type.clone();
    match ranges.as_slice() {
        [] => segments.push_back(Segment::File {
            start: 0,
            length: size,
        }),
        [range] => {
            status = StatusCode::PARTIAL_CONTENT;
            content_range = Some(range.content_range(size));
            segments.push_back(Segment::File {
                start: range.start,
                length: range.length,
            });
        }
        several => {
            status = StatusCode::PARTIAL_CONTENT;
            let mut boundary = format!(
                "{}{}",
                uuid::Uuid::new_v4().simple(),
                uuid::Uuid::new_v4().simple()
            );
            boundary.truncate(60);
            body_type = format!("multipart/byteranges; boundary={boundary}");
            for (i, range) in several.iter().enumerate() {
                let separator = if i == 0 { "" } else { "\r\n" };
                let part = format!(
                    "{separator}--{boundary}\r\nContent-Range: {}\r\n\
                     Content-Type: {content_type}\r\n\r\n",
                    range.content_range(size)
                );
                segments.push_back(Segment::Bytes(part.into()));
                segments.push_back(Segment::File {
                    start: range.start,
                    length: range.length,
                });
            }
            let end = format!("\r\n--{boundary}--\r\n");
            segments.push_back(Segment::Bytes(end.into()));
        }
    }

    let length: u64 = segments.iter().map(Segment::length).sum();
    let mut response = Response::new(copy_body(file, segments));
    *response.status_mut() = status;
    set_last_modified(&mut response, modified);
    set(&mut response, header::CONTENT_TYPE, &body_type);
    set(&mut response, header::ACCEPT_RANGES, "bytes");
    set(&mut response, header::CONTENT_LENGTH, &length.to_string());
    if let Some(content_range) = content_range {
        set(&mut response, header::CONTENT_RANGE, &content_range);
    }
    response
}

/// `builtinTypesLower` (mime/type.go).
const BUILTIN_TYPES: &[(&str, &str)] = &[
    (".avif", "image/avif"),
    (".css", "text/css; charset=utf-8"),
    (".gif", "image/gif"),
    (".htm", "text/html; charset=utf-8"),
    (".html", "text/html; charset=utf-8"),
    (".jpeg", "image/jpeg"),
    (".jpg", "image/jpeg"),
    (".js", "text/javascript; charset=utf-8"),
    (".json", "application/json"),
    (".mjs", "text/javascript; charset=utf-8"),
    (".pdf", "application/pdf"),
    (".png", "image/png"),
    (".svg", "image/svg+xml"),
    (".wasm", "application/wasm"),
    (".webp", "image/webp"),
    (".xml", "text/xml; charset=utf-8"),
];

#[derive(Default)]
struct MimeTypes {
    exact: HashMap<String, String>,
    lower: HashMap<String, String>,
}

impl MimeTypes {
    /// `setExtensionType`.
    fn set(&mut self, extension: &str, mime_type: &str) {
        if !mime_type.contains('/') {
            return;
        }
        let mime_type = if mime_type.starts_with("text/") && !mime_type.contains("charset=") {
            format!("{mime_type}; charset=utf-8")
        } else {
            mime_type.to_string()
        };
        self.lower
            .insert(extension.to_lowercase(), mime_type.clone());
        self.exact.insert(extension.to_string(), mime_type);
    }

    /// `TypeByExtension`: case sensitive first, then not.
    fn by_extension(&self, extension: &str) -> Option<&str> {
        self.exact
            .get(extension)
            .or_else(|| self.lower.get(&extension.to_lowercase()))
            .map(String::as_str)
    }

    /// `loadMimeGlobsFile`: `weight:mimetype:*.ext`, the first of an
    /// extension winning, also over a built-in one.
    fn load_globs(&mut self, content: &str) {
        let mut seen: HashSet<String> = self.exact.keys().cloned().collect();
        for line in content.lines() {
            let fields: Vec<&str> = line.split(':').collect();
            let [weight, mime_type, glob, ..] = fields.as_slice() else {
                continue;
            };
            if weight.is_empty() || weight.starts_with('#') || glob.len() < 3 {
                continue;
            }
            let Some(extension) = glob.strip_prefix('*').filter(|e| e.starts_with('.')) else {
                continue;
            };
            if extension.contains(['?', '*', '[']) || !seen.insert(extension.to_string()) {
                continue;
            }
            self.set(extension, mime_type);
        }
    }

    /// `loadMimeFile`: `mimetype ext...`.
    fn load_types(&mut self, content: &str) {
        for line in content.lines() {
            let mut fields = line.split_whitespace();
            let Some(mime_type) = fields.next().filter(|f| !f.starts_with('#')) else {
                continue;
            };
            for extension in fields.take_while(|f| !f.starts_with('#')) {
                self.set(&format!(".{extension}"), mime_type);
            }
        }
    }
}

/// `initMime`, with `initMimeUnix`.
fn mime_types() -> &'static MimeTypes {
    static TYPES: OnceLock<MimeTypes> = OnceLock::new();
    TYPES.get_or_init(|| {
        let mut types = MimeTypes::default();
        for (extension, mime_type) in BUILTIN_TYPES {
            types.set(extension, mime_type);
        }
        let globs = ["/usr/local/share/mime/globs2", "/usr/share/mime/globs2"]
            .iter()
            .find_map(|file| std::fs::read_to_string(file).ok());
        match globs {
            Some(content) => types.load_globs(&content),
            None => {
                for file in [
                    "/etc/mime.types",
                    "/etc/apache2/mime.types",
                    "/etc/apache/mime.types",
                    "/etc/httpd/conf/mime.types",
                ] {
                    if let Ok(content) = std::fs::read_to_string(file) {
                        types.load_types(&content);
                    }
                }
            }
        }
        types
    })
}

/// `DetectContentType` (sniff.go).
fn detect_content_type(data: &[u8]) -> &'static str {
    const HTML: &[&[u8]] = &[
        b"<!DOCTYPE HTML",
        b"<HTML",
        b"<HEAD",
        b"<SCRIPT",
        b"<IFRAME",
        b"<H1",
        b"<DIV",
        b"<FONT",
        b"<TABLE",
        b"<A",
        b"<STYLE",
        b"<TITLE",
        b"<B",
        b"<BODY",
        b"<BR",
        b"<P",
        b"<!--",
    ];
    let data = &data[..data.len().min(SNIFF_LEN as usize)];
    let start = data
        .iter()
        .position(|b| !matches!(b, b'\t' | b'\n' | 0x0c | b'\r' | b' '))
        .unwrap_or(data.len());
    let text = &data[start..];

    // A tag, ended by a space or `>`, in either case.
    if HTML.iter().any(|tag| {
        text.get(..tag.len())
            .is_some_and(|head| head.eq_ignore_ascii_case(tag))
            && matches!(text.get(tag.len()), Some(b' ' | b'>'))
    }) {
        return "text/html; charset=utf-8";
    }
    if text.starts_with(b"<?xml") {
        return "text/xml; charset=utf-8";
    }
    let starts: &[(&[u8], &str)] = &[
        (b"%PDF-", "application/pdf"),
        (b"%!PS-Adobe-", "application/postscript"),
    ];
    if let Some((_, found)) = starts.iter().find(|(s, _)| data.starts_with(s)) {
        return found;
    }
    // The byte order marks, masked over four bytes.
    if data.len() >= 4 {
        match data[..4] {
            [0xfe, 0xff, _, _] => return "text/plain; charset=utf-16be",
            [0xff, 0xfe, _, _] => return "text/plain; charset=utf-16le",
            [0xef, 0xbb, 0xbf, _] => return "text/plain; charset=utf-8",
            _ => {}
        }
    }
    // `prefix`, any four bytes, then `kind`: RIFF and FORM containers.
    let container = |prefix: &[u8], kind: &[u8]| {
        data.starts_with(prefix) && data.get(8..8 + kind.len()) == Some(kind)
    };
    let images: &[(&[u8], &str)] = &[
        (b"\x00\x00\x01\x00", "image/x-icon"),
        (b"\x00\x00\x02\x00", "image/x-icon"),
        (b"BM", "image/bmp"),
        (b"GIF87a", "image/gif"),
        (b"GIF89a", "image/gif"),
    ];
    if let Some((_, found)) = images.iter().find(|(s, _)| data.starts_with(s)) {
        return found;
    }
    if container(b"RIFF", b"WEBPVP") {
        return "image/webp";
    }
    if data.starts_with(b"\x89PNG\r\n\x1a\n") {
        return "image/png";
    }
    if data.starts_with(b"\xff\xd8\xff") {
        return "image/jpeg";
    }
    if container(b"FORM", b"AIFF") {
        return "audio/aiff";
    }
    let audio: &[(&[u8], &str)] = &[
        (b"ID3", "audio/mpeg"),
        (b"OggS\x00", "application/ogg"),
        (b"MThd\x00\x00\x00\x06", "audio/midi"),
    ];
    if let Some((_, found)) = audio.iter().find(|(s, _)| data.starts_with(s)) {
        return found;
    }
    if container(b"RIFF", b"AVI ") {
        return "video/avi";
    }
    if container(b"RIFF", b"WAVE") {
        return "audio/wave";
    }
    if is_mp4(data) {
        return "video/mp4";
    }
    if data.starts_with(b"\x1a\x45\xdf\xa3") {
        return "video/webm";
    }
    if data.get(34..36) == Some(b"LP") {
        return "application/vnd.ms-fontobject";
    }
    let others: &[(&[u8], &str)] = &[
        (b"\x00\x01\x00\x00", "font/ttf"),
        (b"OTTO", "font/otf"),
        (b"ttcf", "font/collection"),
        (b"wOFF", "font/woff"),
        (b"wOF2", "font/woff2"),
        (b"\x1f\x8b\x08", "application/x-gzip"),
        (b"PK\x03\x04", "application/zip"),
        (b"Rar!\x1a\x07\x00", "application/x-rar-compressed"),
        (b"Rar!\x1a\x07\x01\x00", "application/x-rar-compressed"),
        (b"\x00asm", "application/wasm"),
    ];
    if let Some((_, found)) = others.iter().find(|(s, _)| data.starts_with(s)) {
        return found;
    }
    let binary = text
        .iter()
        .any(|b| matches!(b, 0x00..=0x08 | 0x0b | 0x0e..=0x1a | 0x1c..=0x1f));
    if binary {
        "application/octet-stream"
    } else {
        "text/plain; charset=utf-8"
    }
}

/// `mp4Sig`.
fn is_mp4(data: &[u8]) -> bool {
    let Some(size) = data.first_chunk::<4>() else {
        return false;
    };
    let size = u32::from_be_bytes(*size) as usize;
    if data.len() < 12 || data.len() < size || !size.is_multiple_of(4) || &data[4..8] != b"ftyp" {
        return false;
    }
    // The fourth word is the major brand's version number.
    (8..size)
        .step_by(4)
        .any(|at| at != 12 && &data[at..at + 3] == b"mp4")
}

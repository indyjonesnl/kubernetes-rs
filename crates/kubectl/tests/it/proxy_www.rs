//! `kubectl proxy --www` and `--www-prefix`
//! (staging/src/k8s.io/kubectl/pkg/proxy/proxy_server.go, `newFileHandler`;
//! proxy_server_test.go, `TestFileServing`). The expectations are those of
//! `http.StripPrefix(prefix, http.FileServer(http.Dir(base)))` run with Go.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

use crate::proxy_listen::{command, start, Proxy};

fn site() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::create_dir(root.join("sub")).unwrap();
    std::fs::create_dir(root.join("idx")).unwrap();
    std::fs::write(root.join("test.txt"), "This is test data").unwrap();
    std::fs::write(root.join("idx/index.html"), "<p>hi</p>").unwrap();
    std::fs::write(root.join("sub/a b?.<x>&'\""), "x").unwrap();
    std::fs::write(root.join("sub/a:b"), "x").unwrap();
    std::fs::write(root.join("page"), "  <html><body>x</body></html>").unwrap();
    std::fs::write(root.join("bin"), [0u8, 1, 2]).unwrap();
    std::fs::write(root.join("empty"), "").unwrap();
    dir
}

fn serving(dir: &tempfile::TempDir, args: &[&str]) -> Proxy {
    let www = format!("--www={}", dir.path().display());
    let mut all = vec!["--port=0", www.as_str()];
    all.extend_from_slice(args);
    start(&all)
}

struct Answer {
    status: u16,
    head: String,
    body: String,
}

impl Answer {
    fn header(&self, name: &str) -> Option<&str> {
        self.head.lines().find_map(|line| {
            let (key, value) = line.split_once(": ")?;
            key.eq_ignore_ascii_case(name).then_some(value)
        })
    }
}

fn request(proxy: &Proxy, line: &str, headers: &str) -> Answer {
    let mut stream = TcpStream::connect(&proxy.address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    write!(
        stream,
        "{line} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n{headers}\r\n"
    )
    .unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).unwrap();
    let response = String::from_utf8_lossy(&response).into_owned();
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    Answer {
        status: head.split(' ').nth(1).unwrap().parse().unwrap(),
        head: head.to_string(),
        body: body.to_string(),
    }
}

fn get(proxy: &Proxy, path: &str) -> Answer {
    request(proxy, &format!("GET {path}"), "")
}

#[test]
fn a_file_is_served_under_the_static_prefix() {
    let dir = site();
    let proxy = serving(&dir, &[]);
    let answer = get(&proxy, "/static/test.txt");
    assert_eq!(answer.status, 200);
    assert_eq!(answer.body, "This is test data");
    assert_eq!(
        answer.header("content-type"),
        Some("text/plain; charset=utf-8")
    );
    assert_eq!(answer.header("accept-ranges"), Some("bytes"));
    assert!(answer.header("last-modified").unwrap().ends_with(" GMT"));
    // The API is still proxied.
    let api = get(&proxy, "/api/v1");
    assert!(api.body.ends_with("GET /api/v1 HTTP/1.1"), "{}", api.body);
    // `http.FileServer` answers any method.
    let head = request(&proxy, "HEAD /static/test.txt", "");
    assert_eq!((head.status, head.body.as_str()), (200, ""));
    assert_eq!(head.header("content-length"), Some("17"));
    let post = request(&proxy, "POST /static/test.txt", "Content-Length: 0\r\n");
    assert_eq!(post.body, "This is test data");
}

#[test]
fn the_static_prefix_gets_its_slash_and_the_filter_does_not_apply() {
    let dir = site();
    let proxy = serving(&dir, &["--www-prefix=/api/v1/namespaces/d/pods/p/exec"]);
    let answer = get(&proxy, "/api/v1/namespaces/d/pods/p/exec/test.txt");
    assert_eq!(answer.body, "This is test data");
    let bare = get(&proxy, "/api/v1/namespaces/d/pods/p/exec?a=b");
    assert_eq!(bare.status, 301);
    assert_eq!(
        bare.header("location"),
        Some("/api/v1/namespaces/d/pods/p/exec/?a=b")
    );
}

/// The more specific `ServeMux` pattern wins.
#[test]
fn an_api_prefix_below_the_static_prefix_is_proxied() {
    let dir = site();
    let proxy = serving(&dir, &["-P", "/", "--api-prefix=/api/"]);
    assert_eq!(get(&proxy, "/test.txt").body, "This is test data");
    let api = get(&proxy, "/api/v1");
    assert!(api.body.ends_with("GET /api/v1 HTTP/1.1"), "{}", api.body);
}

#[test]
fn a_directory_is_listed() {
    let dir = site();
    let proxy = serving(&dir, &[]);
    let answer = get(&proxy, "/static/sub/");
    assert_eq!(
        answer.header("content-type"),
        Some("text/html; charset=utf-8")
    );
    assert_eq!(
        answer.body,
        "<!doctype html>\n<meta name=\"viewport\" content=\"width=device-width\">\n<pre>\n\
         <a href=\"a%20b%3F.%3Cx%3E&%27%22\">a b?.&lt;x&gt;&amp;&#39;&#34;</a>\n\
         <a href=\"./a:b\">a:b</a>\n</pre>\n"
    );
    let root = get(&proxy, "/static/");
    assert!(
        root.body.contains("<a href=\"sub/\">sub/</a>"),
        "{}",
        root.body
    );
}

#[test]
fn paths_are_redirected_to_their_canonical_form() {
    let dir = site();
    let proxy = serving(&dir, &[]);
    for (path, location) in [
        ("/static", "/static/"),
        ("/static/sub", "sub/"),
        ("/static/test.txt/", "../test.txt"),
        ("/static/idx/index.html?a=b", "./?a=b"),
    ] {
        let answer = get(&proxy, path);
        assert_eq!(answer.status, 301, "{path}");
        assert_eq!(answer.header("location"), Some(location), "{path}");
    }
    assert_eq!(get(&proxy, "/static/idx/").body, "<p>hi</p>");
}

#[test]
fn the_content_type_is_sniffed_without_an_extension() {
    let dir = site();
    let proxy = serving(&dir, &[]);
    for (file, content_type) in [
        ("page", "text/html; charset=utf-8"),
        ("bin", "application/octet-stream"),
        ("empty", "text/plain; charset=utf-8"),
    ] {
        let answer = get(&proxy, &format!("/static/{file}"));
        assert_eq!(answer.header("content-type"), Some(content_type), "{file}");
    }
}

#[test]
fn ranges_are_served() {
    let dir = site();
    let proxy = serving(&dir, &[]);
    let range = |file: &str, range: &str| {
        request(
            &proxy,
            &format!("GET /static/{file}"),
            &format!("Range: {range}\r\n"),
        )
    };
    for (asked, content_range, body) in [
        ("bytes=0-3", "bytes 0-3/17", "This"),
        ("bytes=-4", "bytes 13-16/17", "data"),
        ("bytes=13-100", "bytes 13-16/17", "data"),
    ] {
        let answer = range("test.txt", asked);
        assert_eq!(answer.status, 206, "{asked}");
        assert_eq!(answer.header("content-range"), Some(content_range));
        assert_eq!(answer.body, body);
    }
    let several = range("test.txt", "bytes=0-1,5-6");
    assert_eq!(several.status, 206);
    let boundary = several
        .header("content-type")
        .unwrap()
        .strip_prefix("multipart/byteranges; boundary=")
        .unwrap();
    let part = |range: &str, data: &str| {
        format!("Content-Range: bytes {range}/17\r\nContent-Type: text/plain; charset=utf-8\r\n\r\n{data}")
    };
    assert_eq!(
        several.body,
        format!(
            "--{boundary}\r\n{}\r\n--{boundary}\r\n{}\r\n--{boundary}--\r\n",
            part("0-1", "Th"),
            part("5-6", "is")
        )
    );
    let past = range("test.txt", "bytes=100-");
    assert_eq!(past.status, 416);
    assert_eq!(past.header("content-range"), Some("bytes */17"));
    assert_eq!(past.body, "invalid range: failed to overlap\n");
    let bad = range("test.txt", "nope");
    assert_eq!((bad.status, bad.body.as_str()), (416, "invalid range\n"));
    assert_eq!(range("empty", "bytes=1-").status, 200);
}

/// The peak resident set size of the proxy, in KiB.
fn peak_memory(proxy: &Proxy) -> u64 {
    let status = std::fs::read_to_string(format!("/proc/{}/status", proxy.pid())).unwrap();
    let line = status
        .lines()
        .find_map(|l| l.strip_prefix("VmHWM:"))
        .unwrap();
    line.trim().trim_end_matches(" kB").parse().unwrap()
}

/// `serveContent` copies the file to the client (`io.CopyN`): it is not
/// held in memory, however many clients ask for it.
#[test]
fn a_large_file_is_streamed() {
    const SIZE: u64 = 512 << 20;
    let dir = site();
    // Sparse, so it takes no disk space.
    let file = std::fs::File::create(dir.path().join("large")).unwrap();
    file.set_len(SIZE).unwrap();
    let proxy = serving(&dir, &[]);
    let ranges = format!("Range: bytes=0-{},{}-\r\n", SIZE / 2 - 1, SIZE / 2);
    let clients: Vec<TcpStream> = ["", "", &ranges, &ranges]
        .iter()
        .map(|headers| {
            let mut stream = TcpStream::connect(&proxy.address).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(30)))
                .unwrap();
            write!(
                stream,
                "GET /static/large HTTP/1.1\r\nHost: localhost\r\n{headers}\r\n"
            )
            .unwrap();
            stream.read_exact(&mut vec![0; 1 << 20]).unwrap();
            stream
        })
        .collect();
    let peak = peak_memory(&proxy);
    assert!(peak < 200 << 10, "peak memory {peak} KiB");
    drop(clients);
}

/// Every byte of a file of several blocks arrives, in ranges too.
#[test]
fn a_file_of_many_blocks_arrives_whole() {
    let dir = site();
    let data: String = (0..40_000).map(|i| format!("{i:07}\n")).collect();
    std::fs::write(dir.path().join("blocks.txt"), &data).unwrap();
    let proxy = serving(&dir, &[]);
    let whole = get(&proxy, "/static/blocks.txt");
    assert_eq!(whole.header("content-length"), Some("320000"));
    assert!(whole.body == data);
    let several = request(
        &proxy,
        "GET /static/blocks.txt",
        "Range: bytes=100000-199999,0-99999\r\n",
    );
    assert_eq!(
        several.header("content-length"),
        Some(several.body.len().to_string().as_str())
    );
    let first = several.body.find(&data[100_000..200_000]).unwrap();
    let second = several.body.find(&data[..100_000]).unwrap();
    assert!(first < second);
}

#[test]
fn preconditions_are_checked() {
    let dir = site();
    let proxy = serving(&dir, &[]);
    let modified = get(&proxy, "/static/test.txt")
        .header("last-modified")
        .unwrap()
        .to_string();
    for (header, status) in [
        (format!("If-Modified-Since: {modified}"), 304),
        (
            "If-Modified-Since: Mon, 01 Jan 1990 00:00:00 GMT".to_string(),
            200,
        ),
        (
            "If-Modified-Since: Friday, 01-Jan-60 00:00:00 GMT".to_string(),
            304,
        ),
        (
            "If-Unmodified-Since: Mon Jan  1 00:00:00 1990".to_string(),
            412,
        ),
        ("If-Match: \"x\"".to_string(), 412),
        ("If-Match: *".to_string(), 200),
        ("If-None-Match: *".to_string(), 304),
    ] {
        let answer = request(&proxy, "GET /static/test.txt", &format!("{header}\r\n"));
        assert_eq!(answer.status, status, "{header}");
    }
    // A stale `If-Range` drops the range.
    let answer = request(
        &proxy,
        "GET /static/test.txt",
        "Range: bytes=0-3\r\nIf-Range: Mon, 01 Jan 1990 00:00:00 GMT\r\n",
    );
    assert_eq!(answer.status, 200);
}

#[test]
fn nothing_outside_the_directory_is_served() {
    let outer = tempfile::tempdir().unwrap();
    std::fs::write(outer.path().join("secret"), "s").unwrap();
    std::fs::create_dir(outer.path().join("www")).unwrap();
    let www = format!("--www={}", outer.path().join("www").display());
    let proxy = start(&["--port=0", &www]);
    for path in [
        "/static/..%2fsecret",
        "/static/%2e%2e%2fsecret",
        "/static/nothing",
    ] {
        let answer = get(&proxy, path);
        assert_eq!(
            (answer.status, answer.body.as_str()),
            (404, "404 page not found\n"),
            "{path}"
        );
    }
    assert_eq!(get(&proxy, "/static/%00").status, 500);
}

#[test]
fn without_www_the_static_prefix_is_proxied() {
    let proxy = start(&["--port=0"]);
    let api = get(&proxy, "/static/x");
    assert!(api.body.ends_with("GET /static/x HTTP/1.1"), "{}", api.body);
}

/// `ServeMux` panics on a pattern registered twice.
#[test]
fn the_two_prefixes_must_differ() {
    let dir = site();
    let www = format!("--www={}", dir.path().display());
    let output = command(&["--port=0", &www, "--www-prefix=/"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("conflicts with"), "{stderr}");
}

/// `ProxyOptions.Validate` only warns.
#[test]
fn an_unreadable_directory_is_a_warning() {
    let dir = site();
    for (www, warning) in [
        ("test.txt", "is not a directory"),
        ("nothing", "Failed to stat static file directory"),
    ] {
        let flag = format!("-w={}", dir.path().join(www).display());
        let mut child = command(&["--port=0", &flag])
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let mut line = String::new();
        std::io::BufRead::read_line(
            &mut std::io::BufReader::new(child.stdout.take().unwrap()),
            &mut line,
        )
        .unwrap();
        child.kill().unwrap();
        let output = child.wait_with_output().unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(line.starts_with("Starting to serve on "), "{line}");
        assert!(stderr.contains(warning), "{stderr}");
    }
}

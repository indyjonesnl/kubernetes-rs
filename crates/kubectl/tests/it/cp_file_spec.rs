//! `extractFileSpec`, `CopyOptions.Run` and the source globbing of
//! `recursiveTar` (kubectl/pkg/cmd/cp/cp.go).

use kubernetes_rs_kubectl::commands::cp::make_tar;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::process::Command;
use std::sync::{Arc, Mutex};

/// Runs `kubectl cp` against a server that refuses everything, returning the
/// request lines it saw and stderr.
fn cp(source: &str, dest: &str) -> (Vec<String>, String) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen: Arc<Mutex<Vec<String>>> = Arc::default();
    let seen2 = seen.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            loop {
                let mut header = String::new();
                reader.read_line(&mut header).unwrap();
                if header == "\r\n" || header.is_empty() {
                    break;
                }
            }
            seen2.lock().unwrap().push(line);
            let _ = write!(
                stream,
                "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
        }
    });
    let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .env("KUBECONFIG", "/dev/null")
        .args(["--server", &url, "cp", source, dest])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let seen = seen.lock().unwrap().clone();
    (seen, String::from_utf8_lossy(&out.stderr).into_owned())
}

#[test]
fn namespace_is_taken_from_the_file_spec() {
    let (seen, stderr) = cp("ns1/web:/etc/hosts", "/tmp/kubectl-cp-unused");
    assert!(
        seen[0].contains("/api/v1/namespaces/ns1/pods/web/exec?"),
        "{seen:?} {stderr}"
    );
}

#[test]
fn file_specs_are_validated_before_any_request() {
    for (source, dest, message) in [
        (
            "a/b/c:/x",
            "/tmp/x",
            "filespec must match the canonical format: [[namespace/]pod:]file/path",
        ),
        (
            ":/x",
            "/tmp/x",
            "filespec must match the canonical format: [[namespace/]pod:]file/path",
        ),
        (
            "a:/x",
            "b:/y",
            "one of src or dest must be a local file specification",
        ),
        (
            "/x",
            "/y",
            "one of src or dest must be a remote file specification",
        ),
        ("web:", "/tmp/x", "filepath can not be empty"),
    ] {
        let (seen, stderr) = cp(source, dest);
        assert!(stderr.contains(message), "{source} {dest}: {stderr}");
        assert!(seen.is_empty(), "{seen:?}");
    }
}

/// `recursiveTar` globs the source and, as upstream, stops at the first
/// matching file.
#[test]
fn source_patterns_are_expanded() {
    let dir = tempfile::tempdir().unwrap();
    for name in ["blah1", "blah2", "other"] {
        std::fs::write(dir.path().join(name), name).unwrap();
    }
    let pattern = format!("{}/blah*", dir.path().display());
    let tar_data = make_tar(&pattern, "/dest/out").unwrap();
    let mut archive = tar::Archive::new(tar_data.as_slice());
    let members: Vec<(String, String)> = archive
        .entries()
        .unwrap()
        .map(|e| {
            let mut e = e.unwrap();
            let name = e.path().unwrap().display().to_string();
            let mut data = String::new();
            std::io::Read::read_to_string(&mut e, &mut data).unwrap();
            (name, data)
        })
        .collect();
    assert_eq!(members, [("out".to_string(), "blah1".to_string())]);
}

/// `filepath.Match` syntax: a backslash escapes, so `foo\*` names `foo*` only.
#[cfg(unix)]
#[test]
fn source_patterns_take_backslash_escapes() {
    let dir = tempfile::tempdir().unwrap();
    for name in ["foo*", "foo1", "a?", "[x]", "file-", "fileb", "c]"] {
        std::fs::write(dir.path().join(name), name).unwrap();
    }
    for (pattern, name) in [
        (r"foo\*", "foo*"),
        (r"a\?", "a?"),
        (r"\[x]", "[x]"),
        (r"f\oo1", "foo1"),
        // Escapes apply inside a class too (`getEsc`).
        (r"file[a\-z]", "file-"),
        (r"c[\]]", "c]"),
    ] {
        let source = format!("{}/{pattern}", dir.path().display());
        let tar_data = make_tar(&source, "/dest/out").unwrap();
        let mut archive = tar::Archive::new(tar_data.as_slice());
        let mut data = String::new();
        for entry in archive.entries().unwrap() {
            std::io::Read::read_to_string(&mut entry.unwrap(), &mut data).unwrap();
        }
        assert_eq!(data, name, "{pattern}");
    }
}

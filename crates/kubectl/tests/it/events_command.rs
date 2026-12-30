//! `kubectl events` (cmd/events/events.go, event_printer.go).

use std::io::{BufRead, BufReader, Read, Write};
use std::process::Stdio;
use std::sync::{Arc, Mutex};

fn pod_event(reason: &str, time: &str, extra: &str) -> String {
    format!(
        r#"{{"kind":"Event","apiVersion":"v1","metadata":{{"name":"{reason}","namespace":"default"}},"type":"Normal","reason":"{reason}","message":" hello \u001b[0m ","involvedObject":{{"kind":"Pod","name":"web"}},"firstTimestamp":"{time}"{extra}}}"#
    )
}

fn events() -> String {
    format!(
        r#"{{"kind":"EventList","apiVersion":"v1","metadata":{{"resourceVersion":"9"}},"items":[{},{}]}}"#,
        pod_event(
            "Pulled",
            "2001-01-01T00:00:00Z",
            r#","count":3,"lastTimestamp":"2002-01-01T00:00:00Z""#
        ),
        pod_event("Created", "2000-01-01T00:00:00Z", "")
    )
}

fn discovery(path: &str) -> Option<&'static str> {
    match path {
        "/api" => Some(
            r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":""},"versions":[{"version":"v1","resources":[{"resource":"pods","scope":"Namespaced","responseKind":{"group":"","version":"v1","kind":"Pod"},"singularResource":"pod","shortNames":["po"],"verbs":["get","list"]}]}]}]}"#,
        ),
        "/apis" => Some(
            r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":"apps"},"versions":[{"version":"v1","resources":[{"resource":"deployments","scope":"Namespaced","responseKind":{"group":"apps","version":"v1","kind":"Deployment"},"singularResource":"deployment","shortNames":["deploy"],"verbs":["get","list"]}]}]}]}"#,
        ),
        _ => None,
    }
}

/// A server with two events; a watch sends them and then stays open.
fn server() -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let requests = Arc::new(Mutex::new(Vec::new()));
    let seen = requests.clone();
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(mut sock) = sock else { break };
            let mut buf = [0u8; 8192];
            let n = sock.read(&mut buf).unwrap_or(0);
            let request = String::from_utf8_lossy(&buf[..n]).to_string();
            let uri = request.split_whitespace().nth(1).unwrap_or("/").to_string();
            seen.lock().unwrap().push(uri.clone());
            let head = "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\nconnection: close\r\n";
            if uri.contains("watch=true") {
                let _ = write!(sock, "{head}\r\n");
                for (kind, reason) in [
                    ("ADDED", "Created"),
                    ("DELETED", "Gone"),
                    ("ADDED", "Pulled"),
                ] {
                    let event = pod_event(reason, "2000-01-01T00:00:00Z", "");
                    let _ = writeln!(sock, r#"{{"type":"{kind}","object":{event}}}"#);
                }
                let _ = sock.flush();
                // Keep the watch open while the client reads.
                std::thread::spawn(move || {
                    std::thread::sleep(std::time::Duration::from_secs(20));
                    drop(sock);
                });
                continue;
            }
            let path = uri.split('?').next().unwrap_or("/");
            if path.contains("/namespaces/denied/") {
                let body = r#"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"boom","reason":"BadRequest","code":400}"#;
                let _ = write!(
                    sock,
                    "HTTP/1.1 400 X\r\ncontent-type: application/json\r\nconnection: close\r\ncontent-length: {}\r\n\r\n{body}",
                    body.len()
                );
                continue;
            }
            if path.contains("/namespaces/managed/") {
                let body = events().replace(
                    r#""namespace":"default""#,
                    r#""namespace":"managed","managedFields":[{"manager":"kubelet"}]"#,
                );
                let _ = write!(sock, "{head}content-length: {}\r\n\r\n{body}", body.len());
                continue;
            }
            // A typed list's items carry no `apiVersion` and `kind`.
            if path.contains("/namespaces/bare/") {
                let body = events().replace(r#""kind":"Event","apiVersion":"v1","#, "");
                let _ = write!(sock, "{head}content-length: {}\r\n\r\n{body}", body.len());
                continue;
            }
            let body = discovery(path).map(str::to_string).unwrap_or_else(events);
            let _ = write!(sock, "{head}content-length: {}\r\n\r\n{body}", body.len());
        }
    });
    (url, requests)
}

fn command(url: &str, cache: &std::path::Path, args: &[&str]) -> std::process::Command {
    let mut command = crate::kubectl();
    command
        .args(["--server", url, "--cache-dir"])
        .arg(cache)
        .arg("events")
        .args(args)
        .env("KUBECONFIG", "/nonexistent");
    command
}

fn run(args: &[&str]) -> (bool, String, String, Vec<String>) {
    let (url, requests) = server();
    let cache = tempfile::tempdir().unwrap();
    let out = command(&url, cache.path(), args).output().unwrap();
    let requests = requests.lock().unwrap().clone();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).to_string(),
        String::from_utf8_lossy(&out.stderr).to_string(),
        requests,
    )
}

/// Each line split on runs of two or more spaces.
fn cells(table: &str) -> Vec<Vec<&str>> {
    table
        .lines()
        .map(|l| {
            l.split("  ")
                .map(str::trim)
                .filter(|c| !c.is_empty())
                .collect()
        })
        .collect()
}

#[test]
fn the_table_has_the_upstream_columns_and_intervals() {
    let (ok, stdout, stderr, _) = run(&[]);
    assert!(ok, "{stderr}");
    let rows = cells(&stdout);
    assert_eq!(
        rows[0],
        ["LAST SEEN", "TYPE", "REASON", "OBJECT", "MESSAGE"]
    );
    // Sorted by time; `HumanDuration` of decades is in years.
    assert_eq!(
        rows[1][1..],
        ["Normal", "Created", "Pod/web", "hello ^[[0m"]
    );
    assert!(rows[1][0].ends_with('y'), "{stdout}");
    assert_eq!(rows[2][2], "Pulled");
    assert!(rows[2][0].contains("y (x3 over "), "{stdout}");
}

#[test]
fn all_namespaces_adds_the_namespace_column() {
    let (ok, stdout, stderr, _) = run(&["-A"]);
    assert!(ok, "{stderr}");
    let rows = cells(&stdout);
    assert_eq!(rows[0][..2], ["NAMESPACE", "LAST SEEN"]);
    assert_eq!(rows[1][0], "default");
}

#[test]
fn for_selects_on_the_discovered_kind_and_api_version() {
    for (arg, kind, api_version) in [
        ("po/web", "Pod", "v1"),
        ("deploy/web", "Deployment", "apps%2Fv1"),
    ] {
        let (ok, _, stderr, requests) = run(&["--for", arg]);
        assert!(ok, "{stderr}");
        let list = requests.iter().find(|r| r.contains("/events")).unwrap();
        let selector = format!(
            "fieldSelector=involvedObject.kind%3D{kind}%2CinvolvedObject.apiVersion%3D{api_version}%2CinvolvedObject.name%3Dweb"
        );
        assert!(list.contains(&selector), "{list}");
    }
}

/// `decodeResourceTypeName` accepts `pod/`, and `Run` adds no selector for an
/// empty name (events.go).
#[test]
fn for_with_an_empty_name_selects_nothing() {
    let (ok, stdout, stderr, requests) = run(&["--for", "pod/"]);
    assert!(ok, "{stderr}");
    assert_eq!(stdout.lines().count(), 3, "{stdout}");
    let list = requests.iter().find(|r| r.contains("/events")).unwrap();
    assert!(!list.contains("fieldSelector"), "{list}");
}

#[test]
fn for_rejects_what_is_not_resource_slash_name() {
    for (arg, message) in [
        ("web", "--for must be in resource/name form"),
        (
            "pod/a/b",
            "arguments in resource/name form may not have more than one slash",
        ),
        (
            "widget/a",
            "the server doesn't have a resource type \"widget\"",
        ),
    ] {
        let (ok, _, stderr, _) = run(&["--for", arg]);
        assert!(!ok);
        assert!(stderr.contains(message), "{stderr}");
    }
}

/// The first `count` lines printed while the watch is still open.
fn watched_lines(mut command: std::process::Command, count: usize) -> Vec<String> {
    let mut child = command.stdout(Stdio::piped()).spawn().unwrap();
    let stdout = child.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            let _ = tx.send(line);
        }
    });
    let lines = (0..count)
        .map_while(|_| rx.recv_timeout(std::time::Duration::from_secs(10)).ok())
        .collect();
    let _ = child.kill();
    let _ = child.wait();
    lines
}

#[test]
fn watch_prints_events_as_they_arrive() {
    let (url, requests) = server();
    let cache = tempfile::tempdir().unwrap();
    let lines = watched_lines(command(&url, cache.path(), &["-w"]), 3);
    assert_eq!(lines.len(), 3, "{lines:?}");
    assert!(lines[0].starts_with("LAST SEEN"), "{lines:?}");
    assert!(lines[1].contains("Created"), "{lines:?}");
    // The deletion is not printed.
    assert!(lines[2].contains("Pulled"), "{lines:?}");
    // `RememberWidths`: the shorter "Pulled" row keeps the columns of the first.
    assert_eq!(
        lines[1].find("Pod/web"),
        lines[2].find("Pod/web"),
        "{lines:?}"
    );
    let requests = requests.lock().unwrap();
    let watch = requests.iter().find(|r| r.contains("watch=true")).unwrap();
    assert_eq!(
        watch,
        "/api/v1/namespaces/default/events?limit=500&watch=true"
    );
}

/// `runWatch` flushes after every event, also one that ends no line.
#[test]
fn a_watched_template_without_a_newline_is_flushed() {
    let (url, _) = server();
    let cache = tempfile::tempdir().unwrap();
    let mut child = command(&url, cache.path(), &["-w", "-o", "jsonpath={.reason};"])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdout = child.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut written = [0u8; "Created;Pulled;".len()];
        if stdout.read_exact(&mut written).is_ok() {
            let _ = tx.send(written);
        }
    });
    let written = rx.recv_timeout(std::time::Duration::from_secs(10));
    let _ = child.kill();
    let _ = child.wait();
    assert_eq!(
        written.as_ref().map(|w| &w[..]),
        Ok(&b"Created;Pulled;"[..])
    );
}

/// `interrupt.New(nil, cancel)`: a termination signal exits with status 1.
#[test]
fn a_signal_ends_a_watch_with_status_one() {
    for signal in ["-HUP", "-INT", "-QUIT", "-TERM"] {
        let (url, _) = server();
        let cache = tempfile::tempdir().unwrap();
        let mut child = command(&url, cache.path(), &["-w", "-o", "name"])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut first = String::new();
        // Kept open: a write to a closed pipe ends the process by `SIGPIPE`.
        let mut stdout = BufReader::new(child.stdout.take().unwrap());
        stdout.read_line(&mut first).unwrap();
        let sent = std::process::Command::new("kill")
            .args([signal, &child.id().to_string()])
            .status()
            .unwrap();
        assert!(sent.success());
        let status = child.wait().unwrap();
        assert_eq!(status.code(), Some(1), "{signal}: {status}");
    }
}

/// `NamePrinter` refuses the typed `EventList` and `Run` drops the error.
#[test]
fn the_name_printer_prints_nothing_for_a_list() {
    let (ok, stdout, stderr, _) = run(&["-o", "name", "-n", "bare"]);
    assert!(ok, "{stderr}");
    assert_eq!((stdout.as_str(), stderr.as_str()), ("", ""));
}

/// `runWatch` prints one event at a time, which `NamePrinter` accepts.
#[test]
fn the_name_printer_prints_each_watched_event() {
    let (url, _) = server();
    let cache = tempfile::tempdir().unwrap();
    let lines = watched_lines(command(&url, cache.path(), &["-w", "-o", "name"]), 2);
    assert_eq!(lines, ["event/Created", "event/Pulled"]);
}

/// `Run` drops `PrintObj`'s error: `JSONPathPrinter` has written nothing,
/// `GoTemplatePrinter` its debug text.
#[test]
fn a_template_that_fails_to_execute_does_not_fail_the_command() {
    for (format, written) in [
        ("jsonpath={.nope}", ""),
        ("go-template={{.nope}}", "Error executing template: "),
    ] {
        let (ok, stdout, stderr, _) = run(&["-o", format, "--allow-missing-template-keys=false"]);
        assert!(ok, "{format}: {stderr}");
        assert!(stdout.starts_with(written), "{format}: {stdout}");
        assert_eq!(stdout.is_empty(), written.is_empty(), "{stdout}");
    }
}

/// `JSONPathPrintFlags.ToPrinter` parses the template in `ToOptions`.
#[test]
fn a_jsonpath_that_does_not_parse_is_refused_before_the_list() {
    let (ok, _, stderr, requests) = run(&["-o", "jsonpath={.items"]);
    assert!(!ok);
    assert!(
        stderr.contains("error parsing jsonpath {.items, "),
        "{stderr}"
    );
    assert!(
        requests.iter().all(|r| !r.contains("/events")),
        "{requests:?}"
    );
}

/// `EventsFlags.ToOptions` builds the printer before anything is listed.
#[test]
fn an_unknown_output_format_is_refused_before_the_list() {
    for format in ["wide", "bogus"] {
        let (ok, _, stderr, requests) = run(&["-o", format]);
        assert!(!ok, "{format}");
        let message = format!(
            "unable to match a printer suitable for the output format \"{format}\", allowed formats are: go-template,go-template-file,json,jsonpath,jsonpath-as-json,jsonpath-file,kyaml,name,template,templatefile,yaml"
        );
        assert!(stderr.contains(&message), "{stderr}");
        assert!(
            requests.iter().all(|r| !r.contains("/events")),
            "{requests:?}"
        );
    }
}

/// `JSONPrinter` indents by four spaces and `YAMLPrinter` separates the
/// documents of a watch.
#[test]
fn the_json_and_yaml_printers_lay_out_as_upstream() {
    let (ok, stdout, stderr, _) = run(&["-o", "json"]);
    assert!(ok, "{stderr}");
    assert!(stdout.starts_with("{\n    \""), "{stdout}");
    assert!(stdout.contains("\n    \"metadata\": {}"), "{stdout}");

    let (url, _) = server();
    let cache = tempfile::tempdir().unwrap();
    let lines = watched_lines(command(&url, cache.path(), &["-w", "-o", "yaml"]), 40);
    let documents = lines.iter().filter(|line| *line == "---").count();
    assert_eq!(documents, 1, "{lines:?}");
}

/// `Run` sets the kind of every event of the list.
#[test]
fn listed_events_are_typed() {
    let (ok, stdout, stderr, _) = run(&[
        "-n",
        "bare",
        "-o",
        "jsonpath={range .items[*]}{.apiVersion}/{.kind} {end}",
    ]);
    assert!(ok, "{stderr}");
    assert_eq!(stdout, "v1/Event v1/Event ");
}

/// `resource.EnhanceListError`.
#[test]
fn a_failed_list_names_what_was_listed() {
    let (ok, _, stderr, _) = run(&["-n", "denied"]);
    assert!(!ok);
    assert!(
        stderr.contains("Error from server (BadRequest): Unable to list \"events\": boom"),
        "{stderr}"
    );
}

/// `--types` is a `StringSlice`; the values are compared as given.
#[test]
fn types_repeat_and_are_not_trimmed() {
    for args in [
        &["--types", "Warning", "--types", "Normal"][..],
        &["--types=Warning,normal"],
        &["--types="],
    ] {
        let (ok, stdout, stderr, _) = run(args);
        assert!(ok, "{args:?}: {stderr}");
        assert_eq!(stdout.lines().count(), 3, "{args:?}: {stdout}");
    }
    let (ok, _, stderr, _) = run(&["--types", "Warning, Normal"]);
    assert!(!ok);
    assert!(
        stderr.contains("valid --types are Normal or Warning"),
        "{stderr}"
    );
}

/// The flag exists; `Run` lists with `DefaultChunkSize` whatever it says.
#[test]
fn chunk_size_is_accepted_and_not_used() {
    let (ok, _, stderr, requests) = run(&["--chunk-size=7"]);
    assert!(ok, "{stderr}");
    assert!(
        requests.iter().any(|r| r.contains("/events?limit=500")),
        "{requests:?}"
    );
}

/// `PrintFlags.ToPrinter`: `--template` fills the format `-o` names.
#[test]
fn the_template_flag_fills_the_output_format() {
    for (format, template) in [
        ("go-template", "{{range .items}}{{.reason}};{{end}}"),
        ("jsonpath", "{range .items[*]}{.reason};{end}"),
    ] {
        let (ok, stdout, stderr, _) = run(&["-o", format, "--template", template]);
        assert!(ok, "{stderr}");
        assert_eq!(stdout, "Created;Pulled;", "{format}");
    }
}

/// `EventsFlags.ToOptions` (events.go) builds no printer without `-o`.
#[test]
fn a_template_without_an_output_format_leaves_the_table() {
    let (ok, stdout, stderr, _) = run(&["--template", "{{.kind}}"]);
    assert!(ok, "{stderr}");
    assert!(stdout.starts_with("LAST SEEN"), "{stdout}");
}

#[test]
fn managed_fields_are_printed_only_on_request() {
    for format in ["json", "yaml"] {
        let args = ["--namespace", "managed", "-o", format];
        let (ok, stdout, stderr, _) = run(&args);
        assert!(ok, "{stderr}");
        assert!(!stdout.contains("managedFields"), "{stdout}");
        let (ok, stdout, stderr, _) = run(&[&args[..], &["--show-managed-fields"]].concat());
        assert!(ok, "{stderr}");
        assert!(stdout.contains("managedFields"), "{stdout}");
    }
}

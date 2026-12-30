//! `-o go-template`. `testdata/go_template.json` holds what Go's
//! `text/template` itself (go 1.25) wrote for each template over `data`, with
//! kubectl's `exists` and `base64decode` functions and integers decoded as
//! `int64` the way `apimachinery/pkg/util/json` does.

use kubernetes_rs_kubectl::printers::go_template::GoTemplatePrinter;
use serde::Deserialize;
use std::io::{Read, Write};

#[derive(Deserialize)]
struct Fixture {
    data: serde_json::Value,
    cases: Vec<Case>,
}

#[derive(Deserialize)]
struct Case {
    template: String,
    #[serde(default)]
    strict: bool,
    output: String,
    error: Option<String>,
}

#[test]
fn matches_go_text_template() {
    let fixture: Fixture = serde_json::from_str(include_str!("testdata/go_template.json")).unwrap();
    let mut failures = Vec::new();
    for case in &fixture.cases {
        let (output, error) = match GoTemplatePrinter::new(&case.template) {
            Err(e) => (String::new(), Some(e)),
            Ok(p) => match p.allow_missing_keys(!case.strict).execute(&fixture.data) {
                Ok(out) => (out, None),
                Err(e) => {
                    // The debugging dump follows what the template wrote.
                    let written = e.output.split("Error executing template: ").next();
                    let cause = e.message.split_once("\": ").map(|(_, c)| c.to_string());
                    let prefix = format!("error executing template {:?}: ", case.template);
                    let cause = e
                        .message
                        .strip_prefix(&prefix)
                        .map(str::to_string)
                        .or(cause);
                    (written.unwrap_or_default().to_string(), cause)
                }
            },
        };
        if output != case.output || error != case.error {
            failures.push(format!(
                "{:?}\n  got  {output:?} {error:?}\n  want {:?} {:?}",
                case.template, case.output, case.error
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// The cases of `cli-runtime/pkg/printers/template_test.go`.
#[test]
fn upstream_printer_cases() {
    let run = |template: &str, object: serde_json::Value| {
        GoTemplatePrinter::new(template).unwrap().execute(&object)
    };
    let secret = serde_json::json!({"data": {"username": "aHVudGVy"}});
    assert_eq!(
        run("{{ .data.username | base64decode }}", secret).unwrap(),
        "hunter"
    );
    let bad = serde_json::json!({"data": {"username": "--THIS IS NOT BASE64--"}});
    let err = run("{{ .data.username | base64decode }}", bad).unwrap_err();
    assert!(err.message.contains("base64 decode"), "{}", err.message);
    assert_eq!(
        run("{{ eq .count 1}}", serde_json::json!({"count": 1})).unwrap(),
        "true"
    );
    let panic = r#"{{and ((index .currentState.info "foo").state.running.startedAt) .currentState.info.net.state.running.startedAt}}"#;
    assert!(run(panic, serde_json::json!({"kind": "Pod"})).is_err());
}

fn spawn_server() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(mut sock) = sock else { break };
            std::thread::spawn(move || {
                let mut buf = [0u8; 8192];
                let n = sock.read(&mut buf).unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                let path = req.split_whitespace().nth(1).unwrap_or("/");
                let body = match path.split('?').next().unwrap_or("/") {
                    "/api" => {
                        r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":""},"versions":[{"version":"v1","freshness":"Current","resources":[{"resource":"nodes","scope":"Cluster","responseKind":{"group":"","version":"v1","kind":"Node"},"singularResource":"node","verbs":["get","list"]}]}]}]}"#
                    }
                    "/apis" => {
                        r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[]}"#
                    }
                    "/api/v1/nodes/node-a" => {
                        r#"{"kind":"Node","apiVersion":"v1","metadata":{"name":"node-a"}}"#
                    }
                    "/apis/authentication.k8s.io/v1/selfsubjectreviews" => {
                        r#"{"kind":"SelfSubjectReview","apiVersion":"authentication.k8s.io/v1","status":{"userInfo":{"username":"jane"}}}"#
                    }
                    // The watch stream: only the added Event is printed.
                    "/api/v1/namespaces/default/events" if path.contains("watch=true") => concat!(
                        r#"{"type":"DELETED","object":{"kind":"Event","metadata":{"name":"ev-gone"}}}"#,
                        "\n",
                        r#"{"type":"ERROR","object":{"kind":"Status","metadata":{}}}"#,
                        "\n",
                        r#"{"type":"ADDED","object":{"kind":"Event","metadata":{"name":"ev-b"}}}"#,
                        "\n"
                    ),
                    "/api/v1/namespaces/default/events" => {
                        r#"{"kind":"EventList","apiVersion":"v1","items":[{"metadata":{"name":"ev-a"}}]}"#
                    }
                    _ => "{}",
                };
                let resp = format!(
                    "HTTP/1.1 200 X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes());
            });
        }
    });
    url
}

fn run(server: &str, args: &[&str]) -> (bool, String, String) {
    kubectl(server, &[&["get", "node", "node-a"], args].concat())
}

fn kubectl(server: &str, args: &[&str]) -> (bool, String, String) {
    let out = crate::kubectl()
        .args(["--server", server])
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).to_string(),
        String::from_utf8_lossy(&out.stderr).to_string(),
    )
}

#[test]
fn get_prints_with_every_template_format_and_flag() {
    let url = spawn_server();
    let file = std::env::temp_dir().join(format!("go-template-{}", std::process::id()));
    std::fs::write(&file, "{{.metadata.name}}").unwrap();
    let file = file.to_str().unwrap();
    let from_file = format!("go-template-file={file}");
    let templatefile = format!("templatefile={file}");
    for args in [
        &["-o", "go-template={{.metadata.name}}"][..],
        &["-o", "template={{.metadata.name}}"],
        &["-o", &from_file],
        &["-o", &templatefile],
        &["-o", "go-template", "--template", "{{.metadata.name}}"],
        &["--template", "{{.metadata.name}}"],
        &["-o", "go-template-file", "--template", file],
    ] {
        let (ok, out, err) = run(&url, args);
        assert!(ok, "{args:?}: {err}");
        assert_eq!(out, "node-a", "{args:?}");
    }
    std::fs::remove_file(file).unwrap();

    let (ok, out, err) = run(&url, &["-o", "go-template={{.nope}}"]);
    assert!(ok, "{err}");
    assert_eq!(out, "<no value>");
    let (ok, out, err) = run(
        &url,
        &[
            "-o",
            "go-template={{.nope}}",
            "--allow-missing-template-keys=false",
        ],
    );
    assert!(!ok);
    assert!(out.starts_with("Error executing template: "), "{out}");
    assert!(err.contains(r#"map has no entry for key "nope""#), "{err}");

    let (ok, out, err) = run(&url, &["-o", "jsonpath", "--template", "{.metadata.name}"]);
    assert!(ok, "{err}");
    assert_eq!(out, "node-a");
    for inline in ["go-template={{.kind}}", "go-template=", "jsonpath={.kind}"] {
        let (ok, out, err) = run(&url, &["-o", inline, "--template", "{{.kind}}"]);
        assert!(!ok, "{inline}: {out}");
        assert!(
            err.contains("unable to match a printer suitable for the output format"),
            "{inline}: {err}"
        );
    }

    let (ok, _, err) = run(&url, &["-o", "go-template"]);
    assert!(!ok);
    assert!(
        err.contains("template format specified but no template given"),
        "{err}"
    );
    let (ok, _, err) = run(&url, &["-o", "go-template={{"]);
    assert!(!ok);
    assert!(
        err.contains("error parsing template {{, template: output:1: unclosed action"),
        "{err}"
    );
}

/// Every command with `GoTemplatePrintFlags` takes `--template`
/// (template_flags.go `AddFlags`); alone it implies `go-template`
/// (get.go / print_flags.go `ToPrinter`), except where the command calls
/// `ToPrinter` only for a given `-o`.
#[test]
fn printing_commands_take_the_template_flag() {
    let url = spawn_server();
    let name = "{{.metadata.name}}";
    let inline = format!("go-template={name}");
    for (command, expected) in [
        (&["label", "node", "node-a", "a=b"][..], "node-a"),
        (&["annotate", "node", "node-a", "a=b"], "node-a"),
        (&["create", "namespace", "ns-a", "--dry-run=client"], "ns-a"),
    ] {
        for flags in [
            &["--template", name][..],
            &["-o", "go-template", "--template", name],
            &["-o", &inline],
        ] {
            let args = [command, flags].concat();
            let (ok, out, err) = kubectl(&url, &args);
            assert!(ok, "{args:?}: {err}");
            assert_eq!(out, expected, "{args:?}");
        }
    }
    let (ok, out, err) = kubectl(
        &url,
        &["auth", "whoami", "--template={{.status.userInfo.username}}"],
    );
    assert!(ok, "{err}");
    assert_eq!(out, "jane");
    // A template that does not parse fails instead of falling back to JSON.
    let (ok, out, err) = kubectl(&url, &["auth", "whoami", "-o", "go-template={{"]);
    assert!(!ok, "{out}");
    assert!(err.contains("error parsing template"), "{err}");
    // `events` builds a printer only for a non-empty `-o` (events.go
    // `EventsFlags.ToOptions`): `--template` alone leaves the table.
    let template = "{{range .items}}{{.metadata.name}}{{end}}";
    let (ok, out, err) = kubectl(&url, &["events", "--template", template]);
    assert!(ok, "{err}");
    assert!(out.starts_with("LAST SEEN"), "{out}");
    let (ok, out, err) = kubectl(
        &url,
        &["events", "-o", "go-template", "--template", template],
    );
    assert!(ok, "{err}");
    assert_eq!(out, "ev-a");
    let manifest = std::env::temp_dir().join(format!("go-template-{}.yaml", std::process::id()));
    std::fs::write(
        &manifest,
        "apiVersion: v1\nkind: Node\nmetadata:\n  name: node-a\n",
    )
    .unwrap();
    let manifest = manifest.to_str().unwrap();
    for command in [
        &["apply", "-f", manifest, "--validate=false"][..],
        &["patch", "node", "node-a", "-p", "{}"],
    ] {
        let args = [command, &["--template", name]].concat();
        let (ok, out, err) = kubectl(&url, &args);
        assert!(ok, "{args:?}: {err}");
        assert_eq!(out, "node-a", "{args:?}");
    }
    // Several objects reach the template as one `v1.List`.
    std::fs::write(
        manifest,
        "apiVersion: v1\nkind: Node\nmetadata:\n  name: node-a\n---\n\
         apiVersion: v1\nkind: Node\nmetadata:\n  name: node-a\n",
    )
    .unwrap();
    let (ok, out, err) = kubectl(
        &url,
        &[
            "apply",
            "-f",
            manifest,
            "--validate=false",
            "--template={{.kind}}{{range .items}} {{.metadata.name}}{{end}}",
        ],
    );
    assert!(ok, "{err}");
    assert_eq!(out, "List node-a node-a");
    // A template that fails to execute fails the command.
    let (ok, out, err) = kubectl(
        &url,
        &[
            "apply",
            "-f",
            manifest,
            "--validate=false",
            "--template={{.nope}}",
            "--allow-missing-template-keys=false",
        ],
    );
    assert!(!ok, "{out}");
    assert!(err.contains(r#"map has no entry for key "nope""#), "{err}");
    // A template format without a template is an error, not the default output.
    let manifest_args = ["apply", "-f", manifest, "--validate=false"];
    std::fs::write(
        manifest,
        "apiVersion: v1\nkind: Node\nmetadata:\n  name: node-a\n",
    )
    .unwrap();
    for command in [&manifest_args[..], &["events"], &["auth", "whoami"]] {
        let args = [command, &["-o", "go-template"]].concat();
        let (ok, out, err) = kubectl(&url, &args);
        assert!(!ok, "{args:?}: {out}");
        assert!(err.contains("no template given"), "{args:?}: {err}");
    }
    std::fs::remove_file(manifest).unwrap();
    // `events --watch` prints each event through the same printer. It only
    // watches (events.go `runWatch`): the listed `ev-a` does not show up.
    let (ok, out, err) = kubectl(
        &url,
        &[
            "events",
            "--watch",
            "-o",
            "go-template",
            "--template={{.kind}}/{{.metadata.name}};",
        ],
    );
    assert!(ok, "{err}");
    assert_eq!(out, "Event/ev-b;");
    let (ok, out, err) = kubectl(&url, &["events", "--watch", "-o", "go-template"]);
    assert!(!ok, "{out}");
    assert!(err.contains("no template given"), "{err}");
    // `delete` has no template printer (delete_flags.go).
    let (ok, _, err) = kubectl(&url, &["delete", "node", "node-a", "--template", name]);
    assert!(!ok);
    assert!(err.contains("--template"), "{err}");
}

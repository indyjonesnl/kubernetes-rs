//! The client-side schema validation of `apply`, `edit`, `create --edit` and
//! `apply edit-last-applied` against a server without `fieldValidation`
//! (`cmd/apply/apply.go:298,468-475`, `cmd/util/editor/editoptions.go:311-326`).

use crate::create_validation::{start, Server};

struct Run {
    ok: bool,
    stderr: String,
    seen: Vec<String>,
    /// What the editor was given when it was reopened.
    reopened: String,
}

impl Run {
    fn sent(&self, method: &str) -> usize {
        let prefix = format!("{method} ");
        self.seen.iter().filter(|r| r.starts_with(&prefix)).count()
    }
}

/// `kubectl <args>` in a directory holding `files`; the editor runs `editor`
/// as a shell script.
async fn kubectl(files: &[(&str, &str)], editor: &str, args: &[&str]) -> Run {
    let (url, seen) = start(Server::NoParameter).await;
    let dir = tempfile::tempdir().unwrap();
    for (name, content) in files {
        std::fs::write(dir.path().join(name), content).unwrap();
    }
    std::fs::write(dir.path().join("editor.sh"), editor).unwrap();
    let out = tokio::process::Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .current_dir(dir.path())
        .args(["--server", &url, "--cache-dir", "cache"])
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .env(
            "KUBE_EDITOR",
            format!("sh {}", dir.path().join("editor.sh").display()),
        )
        .env("REOPENED", dir.path().join("reopened"))
        .env("TMPDIR", dir.path())
        .output()
        .await
        .unwrap();
    let seen = seen.lock().unwrap().clone();
    Run {
        ok: out.status.success(),
        stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
        seen,
        reopened: std::fs::read_to_string(dir.path().join("reopened")).unwrap_or_default(),
    }
}

const GOOD: &str = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: b\n";
const BAD: &str = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: c\nbogus: 1\n";

#[tokio::test]
async fn apply_skips_the_invalid_file_and_applies_the_rest() {
    let files = [("a.yaml", BAD), ("b.yaml", GOOD)];
    let run = kubectl(&files, "", &["apply", "-f", "a.yaml", "-f", "b.yaml"]).await;
    assert!(!run.ok);
    assert!(
        run.stderr.contains(
            "error validating \"a.yaml\": error validating data: \
             ValidationError(ConfigMap): unknown field \"bogus\" in io.k8s.api.core.v1.ConfigMap"
        ),
        "{}",
        run.stderr
    );
    assert_eq!(run.sent("POST"), 1, "{:?}", run.seen);

    let run = kubectl(&files, "", &["apply", "-f", "a.yaml", "--validate=false"]).await;
    assert!(run.ok, "{}", run.stderr);
    assert_eq!(run.sent("POST"), 1, "{:?}", run.seen);
}

/// Adds an unknown field, and takes it out again once told it was not valid,
/// changing `data` instead.
const BREAK_THEN_FIX: &str = "\
if grep -q 'was not valid' \"$1\"; then
  cp \"$1\" \"$REOPENED\"
  sed -i -e '/^bogus:/d' -e 's/k: v/k: w/' \"$1\"
else
  echo 'bogus: 1' >> \"$1\"
fi
";

/// Adds the unknown field and leaves it there.
const BREAK_AND_KEEP: &str = "grep -q '^bogus:' \"$1\" || echo 'bogus: 1' >> \"$1\"\n";

fn assert_reopened(run: &Run, first_line: &str) {
    assert!(run.reopened.starts_with(first_line), "{}", run.reopened);
    assert!(
        run.reopened.contains(
            "# configmaps \"a\" was not valid:\n# * <nil>: Invalid value: \"The edited file \
             failed validation\": ValidationError(ConfigMap): unknown field \"bogus\""
        ),
        "{}",
        run.reopened
    );
    assert!(
        run.stderr.contains("error: configmaps \"a\" is invalid\n"),
        "{}",
        run.stderr
    );
}

#[tokio::test]
async fn edit_reopens_the_editor_until_the_object_is_valid() {
    let run = kubectl(&[], BREAK_THEN_FIX, &["edit", "configmap", "a"]).await;
    assert!(run.ok, "{}", run.stderr);
    assert_reopened(&run, "# Please edit the object below.");
    assert_eq!(run.sent("PATCH"), 1, "{:?}", run.seen);

    let run = kubectl(&[], BREAK_AND_KEEP, &["edit", "configmap", "a"]).await;
    assert!(!run.ok);
    assert!(
        run.stderr
            .contains("Edit cancelled, no valid changes were saved."),
        "{}",
        run.stderr
    );
    assert_eq!(run.sent("PATCH"), 0, "{:?}", run.seen);
}

#[tokio::test]
async fn edit_last_applied_reopens_the_editor() {
    // The stored configuration has no data to change.
    let editor = BREAK_THEN_FIX.replace("s/k: v/k: w/", "s/namespace: default/namespace: other/");
    let args = ["apply", "edit-last-applied", "configmap", "a"];
    let run = kubectl(&[], &editor, &args).await;
    assert!(run.ok, "{}", run.stderr);
    assert_reopened(
        &run,
        "# Please edit the 'last-applied-configuration' annotations below.",
    );
    assert_eq!(run.sent("PATCH"), 1, "{:?}", run.seen);
}

#[tokio::test]
async fn create_edit_reopens_the_editor() {
    let manifest = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\ndata:\n  k: v\n";
    let run = kubectl(
        &[("m.yaml", manifest)],
        BREAK_THEN_FIX,
        &["create", "--edit", "-f", "m.yaml"],
    )
    .await;
    assert!(run.ok, "{}", run.stderr);
    assert_reopened(&run, "# Please edit the object below.");
    assert_eq!(run.sent("POST"), 1, "{:?}", run.seen);
}

/// `StreamVisitor.Visit` (cli-runtime/pkg/resource/visitor.go:590-618) hands on
/// each document as it is read and stops at the first invalid one.
#[tokio::test]
async fn apply_keeps_the_documents_before_the_invalid_one() {
    let stream = format!(
        "{GOOD}---\n{BAD}---\n{}",
        GOOD.replace("name: b", "name: d")
    );
    let run = kubectl(&[("s.yaml", &stream)], "", &["apply", "-f", "s.yaml"]).await;
    assert!(!run.ok);
    assert!(
        run.stderr.contains("unknown field \"bogus\""),
        "{}",
        run.stderr
    );
    assert_eq!(run.sent("POST"), 1, "{:?}", run.seen);
}

/// `ApplyOptions.Run`: every object is tried and the errors are collected.
#[tokio::test]
async fn apply_goes_on_after_an_object_that_fails() {
    let stream = format!("apiVersion: v1\nkind: Nope\nmetadata:\n  name: n\n---\n{GOOD}");
    let args = ["apply", "-f", "s.yaml", "--validate=false"];
    let run = kubectl(&[("s.yaml", &stream)], "", &args).await;
    assert!(!run.ok);
    assert!(run.stderr.contains("\"Nope\""), "{}", run.stderr);
    assert_eq!(run.sent("POST"), 1, "{:?}", run.seen);
}

#[tokio::test]
async fn apply_without_an_object_is_an_error() {
    let run = kubectl(&[("e.yaml", "---\n")], "", &["apply", "-f", "e.yaml"]).await;
    assert!(!run.ok);
    assert!(
        run.stderr.contains("no objects passed to apply"),
        "{}",
        run.stderr
    );
}

/// `EagerVisitorList.Visit` collects a source that cannot be read and goes on.
#[tokio::test]
async fn apply_goes_on_after_a_source_that_cannot_be_read() {
    let args = ["apply", "-f", "http://127.0.0.1:1/x.yaml", "-f", "b.yaml"];
    let run = kubectl(&[("b.yaml", GOOD)], "", &args).await;
    assert!(!run.ok);
    assert!(run.stderr.contains("127.0.0.1:1"), "{}", run.stderr);
    assert_eq!(run.sent("POST"), 1, "{:?}", run.seen);
}

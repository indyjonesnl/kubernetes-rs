//! The targets of `kubectl debug`: `DebugOptions.Run` hands them to
//! `ResourceNames("pods", ...)`, which checks each before any is visited
//! (cli-runtime/pkg/resource/builder.go `splitResourceTypeName`).

use crate::delete_file::{common, spawn_server};

/// `kubectl debug <targets> --image=busybox`: whether it succeeded, its stderr
/// and the requests it made.
fn debug(targets: &[&str]) -> (bool, String, Vec<String>) {
    let (url, seen) = spawn_server(common);
    let out = crate::kubectl()
        .args(["--server", &url, "debug"])
        .args(targets)
        .arg("--image=busybox")
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap();
    let requests = seen.lock().unwrap().clone();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
        requests,
    )
}

#[test]
fn a_malformed_target_is_refused_before_any_request() {
    const SINGLE: &str = "arguments in resource/name form must have a single resource and name";
    for (targets, message) in [
        (&["pod/"][..], SINGLE),
        (&["/web"], SINGLE),
        (&["pod,node/web"], SINGLE),
        (
            &["pod/web/x"],
            "arguments in resource/name form may not have more than one slash",
        ),
        // The targets before the bad one are not visited.
        (&["web", "pod/"], SINGLE),
        (&[""], "resource name may not be empty"),
    ] {
        let (ok, err, requests) = debug(targets);
        assert!(!ok, "{targets:?}");
        assert!(err.contains(message), "{targets:?}: {err}");
        assert!(requests.is_empty(), "{targets:?}: {requests:?}");
    }
}

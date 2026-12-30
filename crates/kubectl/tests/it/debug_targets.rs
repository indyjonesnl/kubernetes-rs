//! The targets of `kubectl debug`: `DebugOptions.Run` hands them to
//! `ResourceNames("pods", ...)`, which checks each before any is visited
//! (cli-runtime/pkg/resource/builder.go `splitResourceTypeName`).

use crate::delete_file::{common, reply, spawn_server, Reply};

const APPS: &str = r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":"apps"},"versions":[{"version":"v1","resources":[{"resource":"deployments","scope":"Namespaced","responseKind":{"group":"apps","version":"v1","kind":"Deployment"},"singularResource":"deployment","shortNames":["deploy"],"verbs":["get","list"]}]}]}]}"#;

/// The discovery of pods and nodes, for the other `kubectl debug` fakes.
pub(crate) fn discovery(target: &str) -> Option<&'static str> {
    const CORE: &str = r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":""},"versions":[{"version":"v1","resources":[{"resource":"pods","scope":"Namespaced","responseKind":{"group":"","version":"v1","kind":"Pod"},"singularResource":"pod","shortNames":["po"],"verbs":["get","list","watch"]},{"resource":"nodes","scope":"Cluster","responseKind":{"group":"","version":"v1","kind":"Node"},"singularResource":"node","shortNames":["no"],"verbs":["get","list"]}]}]}]}"#;
    const NONE: &str =
        r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[]}"#;
    match target.split('?').next() {
        Some("/api") => Some(CORE),
        Some("/apis") => Some(NONE),
        _ => None,
    }
}

/// [`common`] plus a Deployment.
fn server(method: &str, target: &str) -> Reply {
    match target.split('?').next().unwrap_or("/") {
        "/apis" => reply(200, APPS),
        "/apis/apps/v1/namespaces/default/deployments/web" => reply(
            200,
            r#"{"kind":"Deployment","apiVersion":"apps/v1","metadata":{"name":"web","namespace":"default"}}"#,
        ),
        "/api/v1/namespaces/default/pods/gone" => reply(
            404,
            r#"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"pods \"gone\" not found","reason":"NotFound","code":404}"#,
        ),
        _ => common(method, target),
    }
}

/// `kubectl debug <targets> --image=busybox`: whether it succeeded, its stderr
/// and the requests it made.
fn debug(targets: &[&str]) -> (bool, String, Vec<String>) {
    let (url, seen) = spawn_server(server);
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
    ] {
        let (ok, err, requests) = debug(targets);
        assert!(!ok, "{targets:?}");
        assert!(err.contains(message), "{targets:?}: {err}");
        assert!(requests.is_empty(), "{targets:?}: {requests:?}");
    }
}

/// `resourceTupleMappings` goes through the RESTMapper, so every spelling it
/// accepts names a pod.
#[test]
fn any_spelling_of_the_resource_is_resolved() {
    for target in ["web", "pod/web", "Pods/web", "pods.v1./web", "Pod/web"] {
        let (_, err, requests) = debug(&[target]);
        assert!(
            requests
                .iter()
                .any(|r| r
                    .starts_with("PATCH /api/v1/namespaces/default/pods/web/ephemeralcontainers")),
            "{target}: {requests:?} {err}"
        );
    }
}

/// Every resource is mapped before the first object is fetched.
#[test]
fn an_unknown_resource_fails_before_any_object_is_fetched() {
    let (ok, err, requests) = debug(&["web", "gizmo.example.com/x"]);
    assert!(!ok);
    assert!(
        err.contains("the server doesn't have a resource type \"gizmo\""),
        "{err}"
    );
    assert!(
        !requests.iter().any(|r| r.contains("/namespaces/")),
        "{requests:?}"
    );
}

#[test]
fn what_is_neither_pod_nor_node_is_refused_after_it_is_read() {
    let (ok, err, requests) = debug(&["deploy/web"]);
    assert!(!ok);
    assert!(
        err.contains("\"apps/v1, Kind=Deployment\" not supported by debug"),
        "{err}"
    );
    assert!(
        requests
            .iter()
            .any(|r| r == "GET /apis/apps/v1/namespaces/default/deployments/web"),
        "{requests:?}"
    );
}

#[test]
fn the_error_of_the_get_is_the_servers() {
    let (ok, err, _) = debug(&["gone"]);
    assert!(!ok);
    assert!(
        err.contains("Error from server (NotFound): pods \"gone\" not found"),
        "{err}"
    );
}

/// `rest.Request.Name`.
#[test]
fn an_empty_name_is_refused_without_a_request_for_it() {
    let (ok, err, requests) = debug(&[""]);
    assert!(!ok);
    assert!(err.contains("resource name may not be empty"), "{err}");
    assert!(
        !requests.iter().any(|r| r.contains("/namespaces/")),
        "{requests:?}"
    );
}

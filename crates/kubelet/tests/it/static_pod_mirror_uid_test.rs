//! A static pod's mirror pod is known to the API by a UID of its own, while the
//! runtime records the pod's containers under the static pod's UID. Upstream
//! bridges the two with `podManager.TranslatePodUID`
//! (pkg/kubelet/pod/pod_manager.go:266-278), filled by `updatePodsInternal`
//! (:174-208) from indexes keyed by `GetPodFullName`, and the kubelet's
//! `findContainer` / `GetPortForward` call it (kubelet_pods.go:2703, :2767).

use axum::http::{Method, Request};
use kubernetes_rs_common::resources::{Event, Pod};
use kubernetes_rs_cri::fake::FakeCri;
use kubernetes_rs_cri::v1::ContainerState;
use kubernetes_rs_kubelet::cri_runtime::translate::labels;
use kubernetes_rs_kubelet::kubelet::Kubelet;
use kubernetes_rs_kubelet::server::ServerState;
use kubernetes_rs_kubelet::static_pods::{
    make_mirror_pod, pod_full_name, translate_pod_uid, CONFIG_HASH_ANNOTATION,
};
use kubernetes_rs_kubelet::streaming_server::{run_router, RunState};
use kubernetes_rs_storage::{build_key, build_prefix, Storage, StorageBackend};
use std::collections::HashMap;
use std::sync::Arc;
use tower::ServiceExt;

fn static_pod(name: &str, ns: &str, uid: &str) -> Pod {
    serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {
            "name": name, "namespace": ns, "uid": uid,
            "annotations": {CONFIG_HASH_ANNOTATION: format!("hash-{ns}")},
        },
        "spec": {"nodeName": "n", "containers": [{"name": "c", "image": "busybox"}]},
    }))
    .unwrap()
}

fn mirror_of(sp: &Pod, uid: &str) -> Pod {
    let mut m = make_mirror_pod(sp);
    m.metadata.uid = uid.to_string();
    m
}

/// `GetPodFullName` is `name_namespace`, so the table keeps two static pods of one
/// name in different namespaces apart, and a mirror is translated only to the
/// static pod of its own namespace.
#[test]
fn translation_is_namespace_qualified() {
    let a = static_pod("web", "ns-a", "static-a");
    let b = static_pod("web", "ns-b", "static-b");
    let table: HashMap<String, Pod> = [&a, &b]
        .into_iter()
        .map(|p| (pod_full_name(p), p.clone()))
        .collect();
    assert_eq!(table.len(), 2, "same name, different namespaces");

    assert_eq!(
        translate_pod_uid(&table, &mirror_of(&a, "mirror-a")),
        "static-a"
    );
    assert_eq!(
        translate_pod_uid(&table, &mirror_of(&b, "mirror-b")),
        "static-b"
    );
}

/// `IsMirrorPodOf` also compares the config hash: the mirror of an older manifest
/// of the same name, a plain pod of that name, and an unknown mirror keep their UID.
#[test]
fn only_the_current_static_pods_mirror_is_translated() {
    let current = static_pod("web", "ns-a", "static-new");
    let table: HashMap<String, Pod> = [(pod_full_name(&current), current.clone())]
        .into_iter()
        .collect();

    let mut stale = mirror_of(&current, "mirror-old");
    stale.metadata.annotations.as_mut().unwrap().insert(
        "kubernetes.io/config.mirror".into(),
        "hash-of-old-manifest".into(),
    );
    assert_eq!(translate_pod_uid(&table, &stale), "mirror-old");

    let mut plain = static_pod("web", "ns-a", "plain-uid");
    plain.metadata.annotations = None;
    assert_eq!(translate_pod_uid(&table, &plain), "plain-uid");

    let other = mirror_of(&static_pod("other", "ns-a", "s"), "mirror-other");
    assert_eq!(translate_pod_uid(&table, &other), "mirror-other");
}

async fn kubelet_with_manifests(dir: &std::path::Path, files: &[(&str, &str)]) -> Arc<Kubelet> {
    let manifests = dir.join("manifests");
    std::fs::create_dir_all(&manifests).unwrap();
    for (file, body) in files {
        std::fs::write(manifests.join(file), body).unwrap();
    }
    let k = Kubelet::new(
        "node-x".into(),
        Arc::new(StorageBackend::new_memory()),
        10,
        dir.join("vols").display().to_string(),
        "10.96.0.10".into(),
        "cluster.local".into(),
        "bridge".into(),
        String::new(),
    )
    .await
    .unwrap()
    .with_pod_manifest_path(Some(manifests));
    Arc::new(k)
}

fn manifest(ns: &str) -> String {
    format!(
        "apiVersion: v1\nkind: Pod\nmetadata:\n  name: web\n  namespace: {ns}\nspec:\n  containers:\n  - name: c\n    image: busybox\n"
    )
}

/// The cache `publish_static_pods` fills was keyed by pod name alone, so two static
/// pods of one name in different namespaces overwrote each other.
#[tokio::test]
#[serial_test::serial]
async fn published_static_pods_are_keyed_by_namespace_and_name() {
    let dir = tempfile::tempdir().unwrap();
    std::env::set_var(
        "CONTAINER_RUNTIME_ENDPOINT",
        format!("unix://{}", dir.path().join("absent.sock").display()),
    );
    let k = kubelet_with_manifests(
        dir.path(),
        &[("a.yaml", &manifest("ns-a")), ("b.yaml", &manifest("ns-b"))],
    )
    .await;

    k.poll_static_pods().await;

    let table = k.static_pods.lock().unwrap();
    assert_eq!(table.len(), 2, "{:?}", table.keys().collect::<Vec<_>>());
    assert!(table.contains_key("web-node-x_ns-a"));
    assert!(table.contains_key("web-node-x_ns-b"));
}

/// End to end through the kubelet's own HTTP route: `POST /run/<ns>/<pod>/<uid>/<c>`
/// names the mirror pod by its API UID, and the container the runtime holds is
/// labelled with the static pod's UID (`findContainer`, kubelet_pods.go:2696-2706).
#[tokio::test]
#[serial_test::serial]
async fn run_resolves_a_mirror_pods_container_under_the_static_pod_uid() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("cri.sock");
    let fake = FakeCri::new();
    let _server = fake.serve(&sock);
    std::env::set_var(
        "CONTAINER_RUNTIME_ENDPOINT",
        format!("unix://{}", sock.display()),
    );
    let k = kubelet_with_manifests(dir.path(), &[("web.yaml", &manifest("ns-a"))]).await;
    k.poll_static_pods().await; // publishes the table and creates the mirror pod

    let static_uid = k
        .static_pods
        .lock()
        .unwrap()
        .values()
        .next()
        .unwrap()
        .metadata
        .uid
        .clone();
    deliver_static_pods(&k);
    // The API server gives the mirror a UID of its own.
    let key = build_key("pods", Some("ns-a"), "web-node-x");
    let mut mirror: Pod = k.storage.get(&key).await.unwrap();
    mirror.metadata.uid = "mirror-uid".into();
    k.storage.update(&key, &mirror).await.unwrap();
    assert_ne!(static_uid, "mirror-uid");

    run_container(&fake, &static_uid);

    let app = run_app(&k, dir.path());
    let run = |uid: &str| {
        let path = format!("/run/ns-a/web-node-x/{uid}/c?cmd=true");
        let app = app.clone();
        async move { post(app, &path).await }
    };
    assert_eq!(
        run(&static_uid).await,
        200,
        "the static pod's own UID is the pod manager's"
    );
    assert_eq!(
        run("mirror-uid").await,
        200,
        "the mirror's UID is translated"
    );
    assert_eq!(
        run("not-the-pods-uid").await,
        500,
        "a UID that is not the pod's is passed on as is: container not found"
    );
}

/// The pods the config source delivers reach the pod manager
/// (`HandlePodAdditions`), as the sync loop does for them.
fn deliver_static_pods(k: &Kubelet) {
    let pods: Vec<Pod> = k.static_pods.lock().unwrap().values().cloned().collect();
    for pod in pods {
        k.pod_cache
            .handle_pod_update(pod, &*k.pod_certificate_manager);
    }
}

fn run_container(fake: &FakeCri, pod_uid: &str) {
    fake.add_sandbox("sb-1", &[(labels::POD_UID, pod_uid)]);
    fake.add_container_in_sandbox(
        "c-1",
        "sb-1",
        &[(labels::POD_UID, pod_uid), (labels::CONTAINER_NAME, "c")],
        ContainerState::ContainerRunning,
    );
}

fn run_app(k: &Arc<Kubelet>, dir: &std::path::Path) -> axum::Router {
    run_router(
        RunState {
            server: ServerState {
                node_name: "node-x".into(),
                storage: k.storage.clone(),
                kubelet: Some(k.clone()),
            },
            checkpoints_dir: dir.join("checkpoints"),
        },
        false,
    )
}

async fn post(app: axum::Router, path: &str) -> u16 {
    app.oneshot(
        Request::builder()
            .method(Method::POST)
            .uri(path)
            .body(axum::body::Body::empty())
            .unwrap(),
    )
    .await
    .unwrap()
    .status()
    .as_u16()
}

/// `getRun` looks the pod up with `GetPodByName` (server.go:994), the pod
/// manager (pod_manager.go:254-264): a static pod is there with no mirror pod.
#[tokio::test]
#[serial_test::serial]
async fn run_finds_a_static_pod_that_has_no_mirror() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("cri.sock");
    let fake = FakeCri::new();
    let _server = fake.serve(&sock);
    std::env::set_var(
        "CONTAINER_RUNTIME_ENDPOINT",
        format!("unix://{}", sock.display()),
    );
    let k = kubelet_with_manifests(dir.path(), &[("web.yaml", &manifest("ns-a"))]).await;
    k.poll_static_pods().await;
    deliver_static_pods(&k);
    k.storage
        .delete(&build_key("pods", Some("ns-a"), "web-node-x"))
        .await
        .unwrap();
    let uid = k.static_pods.lock().unwrap()["web-node-x_ns-a"]
        .metadata
        .uid
        .clone();
    run_container(&fake, &uid);

    let app = run_app(&k, dir.path());
    assert_eq!(post(app, "/run/ns-a/web-node-x/c?cmd=true").await, 200);
}

/// The pod workers were keyed by pod name alone, so the second of two same-named
/// pods in different namespaces only signalled the first one's worker and never
/// got its own. The worker's identity is the namespace-qualified full name
/// (`GetPodFullName`, pod_manager.go:174-192).
#[tokio::test]
#[serial_test::serial]
async fn same_named_pods_in_two_namespaces_get_their_own_worker() {
    let dir = tempfile::tempdir().unwrap();
    std::env::set_var(
        "CONTAINER_RUNTIME_ENDPOINT",
        format!("unix://{}", dir.path().join("absent.sock").display()),
    );
    let k = kubelet_with_manifests(dir.path(), &[]).await;
    for ns in ["ns-a", "ns-b"] {
        let pod = static_pod("web", ns, &format!("uid-{ns}"));
        k.storage
            .create(&build_key("pods", Some(ns), "web"), &pod)
            .await
            .unwrap();
    }

    k.ensure_pod_worker("ns-a", "web").await;
    k.ensure_pod_worker("ns-b", "web").await;
    // Asking again signals the existing worker instead of adding another.
    k.ensure_pod_worker("ns-a", "web").await;

    let mut keys: Vec<String> = k.pod_workers.lock().unwrap().keys().cloned().collect();
    keys.sort();
    assert_eq!(keys, vec!["web_ns-a".to_string(), "web_ns-b".to_string()]);
}

/// `filterInvalidPods` (pkg/kubelet/config/config.go:337-353): of two pods of one
/// full name from one source, the first is kept and the other is refused with a
/// `FailedValidation` event.
#[tokio::test]
#[serial_test::serial]
async fn a_duplicate_static_pod_name_is_ignored_with_an_event() {
    let dir = tempfile::tempdir().unwrap();
    std::env::set_var(
        "CONTAINER_RUNTIME_ENDPOINT",
        format!("unix://{}", dir.path().join("absent.sock").display()),
    );
    let second = manifest("ns-a").replace("image: busybox", "image: second");
    let k = kubelet_with_manifests(
        dir.path(),
        &[("a.yaml", &manifest("ns-a")), ("b.yaml", &second)],
    )
    .await;

    k.poll_static_pods().await;

    let uid = {
        let table = k.static_pods.lock().unwrap();
        let pod = &table["web-node-x_ns-a"];
        assert_eq!(pod.spec.as_ref().unwrap().containers[0].image, "busybox");
        pod.metadata.uid.clone()
    };
    // The recorder queues: let its sink write.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let events: Vec<Event> = k
        .storage
        .list(&build_prefix("events", Some("ns-a")))
        .await
        .unwrap();
    let event = events
        .iter()
        .find(|e| e.reason == "FailedValidation")
        .unwrap_or_else(|| panic!("no FailedValidation event: {events:?}"));
    assert_eq!(event.involved_object.name.as_deref(), Some("web-node-x"));
    assert!(
        event
            .message
            .starts_with("Error validating pod web-node-x_ns-a(")
            && event
                .message
                .ends_with(") from file due to duplicate pod name \"web-node-x\", ignoring"),
        "{} (kept uid {uid})",
        event.message
    );
}

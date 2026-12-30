use kubernetes_rs_kubelet::static_pods::{
    is_mirror_pod, load_static_pods, make_mirror_pod, normalize_static_pod, parse_manifest,
    pod_config_hash, CONFIG_HASH_ANNOTATION, CONFIG_MIRROR_ANNOTATION, CONFIG_SOURCE_ANNOTATION,
};

const YAML_POD: &str = r#"
apiVersion: v1
kind: Pod
metadata:
  name: kube-scheduler
  namespace: kube-system
spec:
  containers:
  - name: scheduler
    image: ghcr.io/indyjonesnl/kubernetes-rs-scheduler:latest
"#;

#[test]
fn parses_yaml_pod_manifest() {
    let pod = parse_manifest(YAML_POD.as_bytes(), "kube-scheduler.yaml").unwrap();
    assert_eq!(pod.metadata.name, "kube-scheduler");
}

#[test]
fn parses_json_pod_manifest() {
    let json = r#"{"apiVersion":"v1","kind":"Pod","metadata":{"name":"p"},"spec":{"containers":[{"name":"c","image":"i"}]}}"#;
    let pod = parse_manifest(json.as_bytes(), "p.json").unwrap();
    assert_eq!(pod.metadata.name, "p");
}

#[test]
fn rejects_non_pod_kind() {
    let yaml = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: x\n";
    assert!(parse_manifest(yaml.as_bytes(), "x.yaml").is_err());
}

#[test]
fn rejects_missing_name() {
    let yaml = "apiVersion: v1\nkind: Pod\nmetadata: {}\nspec:\n  containers: []\n";
    assert!(parse_manifest(yaml.as_bytes(), "x.yaml").is_err());
}

#[test]
fn normalize_applies_node_suffix_namespace_annotations_and_uid() {
    let pod = parse_manifest(YAML_POD.as_bytes(), "kube-scheduler.yaml").unwrap();
    let pod = normalize_static_pod(pod, "node-1").unwrap();
    // upstream: pkg/kubelet/config/common.go generatePodName → "<name>-<node>"
    assert_eq!(pod.metadata.name, "kube-scheduler-node-1");
    assert_eq!(pod.metadata.namespace.as_deref(), Some("kube-system"));
    assert_eq!(
        pod.spec.as_ref().unwrap().node_name.as_deref(),
        Some("node-1")
    );
    let ann = pod.metadata.annotations.as_ref().unwrap();
    assert_eq!(
        ann.get(CONFIG_SOURCE_ANNOTATION).map(String::as_str),
        Some("file")
    );
    assert!(ann.contains_key(CONFIG_HASH_ANNOTATION));
    assert!(!pod.metadata.uid.is_empty());
}

/// The committed kube-scheduler static pod manifest must parse against the real
/// `Pod` schema (args, tolerations, volumeMounts, hostPath) and normalize to the
/// mirror name the metrics-grabber matches (`kube-scheduler-node-1`). The
/// manifest carries an `@CERTS_PATH@` placeholder that bootstrap-cluster.sh
/// templates; we substitute a dummy value here so the YAML is well-formed.
#[test]
fn committed_kube_scheduler_manifest_parses_and_suffixes_to_node_1() {
    let manifest_path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../manifests/control-plane/kube-scheduler.yaml"
    );
    let raw = std::fs::read_to_string(manifest_path)
        .expect("committed kube-scheduler static pod manifest must exist");
    let templated = raw.replace("@CERTS_PATH@", "/host/.kubernetes-rs/certs");
    let pod = parse_manifest(templated.as_bytes(), "kube-scheduler.yaml")
        .expect("manifest must parse against the Pod schema");
    let pod = normalize_static_pod(pod, "node-1").unwrap();
    // metrics-grabber regex is kube-scheduler-.* — node-1 suffix produces it.
    assert_eq!(pod.metadata.name, "kube-scheduler-node-1");
    assert_eq!(pod.metadata.namespace.as_deref(), Some("kube-system"));
    let spec = pod.spec.as_ref().unwrap();
    // Tolerates the control-plane NoSchedule taint so it runs on tainted node-1.
    let tol = spec.tolerations.as_ref().expect("tolerations present");
    assert!(tol
        .iter()
        .any(|t| t.key.as_deref() == Some("node-role.kubernetes.io/control-plane")));
    // The certs hostPath resolved from the placeholder.
    let vol = spec.volumes.as_ref().unwrap();
    let certs = vol
        .iter()
        .find(|v| v.name == "certs")
        .expect("certs volume");
    assert_eq!(
        certs.host_path.as_ref().unwrap().path,
        "/host/.kubernetes-rs/certs"
    );
}

#[test]
fn normalize_defaults_namespace_to_default() {
    let yaml =
        "apiVersion: v1\nkind: Pod\nmetadata:\n  name: p\nspec:\n  containers:\n  - name: c\n    image: i\n";
    let pod = parse_manifest(yaml.as_bytes(), "p.yaml").unwrap();
    let pod = normalize_static_pod(pod, "node-1").unwrap();
    assert_eq!(pod.metadata.namespace.as_deref(), Some("default"));
}

#[test]
fn hash_is_deterministic_and_spec_sensitive() {
    let a = normalize_static_pod(
        parse_manifest(YAML_POD.as_bytes(), "a.yaml").unwrap(),
        "node-1",
    )
    .unwrap();
    let b = normalize_static_pod(
        parse_manifest(YAML_POD.as_bytes(), "a.yaml").unwrap(),
        "node-1",
    )
    .unwrap();
    assert_eq!(pod_config_hash(&a), pod_config_hash(&b));
    assert_eq!(a.metadata.uid, b.metadata.uid); // stable UID across restarts

    let changed = YAML_POD.replace(":latest", ":v2");
    let c = normalize_static_pod(
        parse_manifest(changed.as_bytes(), "a.yaml").unwrap(),
        "node-1",
    )
    .unwrap();
    assert_ne!(pod_config_hash(&a), pod_config_hash(&c));
}

#[test]
fn mirror_pod_carries_mirror_annotation_and_is_detected() {
    let pod = normalize_static_pod(
        parse_manifest(YAML_POD.as_bytes(), "a.yaml").unwrap(),
        "node-1",
    )
    .unwrap();
    let mirror = make_mirror_pod(&pod);
    let ann = mirror.metadata.annotations.as_ref().unwrap();
    assert_eq!(
        ann.get(CONFIG_MIRROR_ANNOTATION),
        ann.get(CONFIG_HASH_ANNOTATION)
    );
    assert!(is_mirror_pod(&mirror));
    assert!(!is_mirror_pod(&pod));
}

#[test]
fn load_static_pods_reads_dir_skips_invalid_sorted() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("b.yaml"),
        YAML_POD.replace("kube-scheduler", "bbb"),
    )
    .unwrap();
    std::fs::write(
        dir.path().join("a.yaml"),
        YAML_POD.replace("kube-scheduler", "aaa"),
    )
    .unwrap();
    std::fs::write(dir.path().join("broken.yaml"), "not: [valid").unwrap();
    std::fs::write(dir.path().join("ignore.txt"), "x").unwrap();
    let pods = load_static_pods(dir.path(), "node-1");
    let names: Vec<_> = pods.iter().map(|p| p.metadata.name.as_str()).collect();
    assert_eq!(names, vec!["aaa-node-1", "bbb-node-1"]);
}

use kubernetes_rs_kubelet::static_pods::reconcile_mirror_pods;
use kubernetes_rs_storage::{build_key, MemoryStorage, Storage};

fn static_pod(name: &str, image: &str) -> kubernetes_rs_common::resources::Pod {
    let yaml = YAML_POD
        .replace("kube-scheduler", name)
        .replace(":latest", image);
    normalize_static_pod(parse_manifest(yaml.as_bytes(), "t.yaml").unwrap(), "node-1").unwrap()
}

#[tokio::test]
async fn creates_missing_mirror() {
    let storage = MemoryStorage::new();
    let desired = vec![static_pod("sch", ":v1")];
    reconcile_mirror_pods(&storage, "node-1", &desired)
        .await
        .unwrap();
    let key = build_key("pods", Some("kube-system"), "sch-node-1");
    let mirror: kubernetes_rs_common::resources::Pod = storage.get(&key).await.unwrap();
    assert!(is_mirror_pod(&mirror));
}

#[tokio::test]
async fn recreates_mirror_on_hash_change() {
    let storage = MemoryStorage::new();
    let v1 = vec![static_pod("sch", ":v1")];
    reconcile_mirror_pods(&storage, "node-1", &v1)
        .await
        .unwrap();
    let v2 = vec![static_pod("sch", ":v2")];
    reconcile_mirror_pods(&storage, "node-1", &v2)
        .await
        .unwrap();
    let key = build_key("pods", Some("kube-system"), "sch-node-1");
    let mirror: kubernetes_rs_common::resources::Pod = storage.get(&key).await.unwrap();
    let ann = mirror.metadata.annotations.as_ref().unwrap();
    assert_eq!(
        ann.get(CONFIG_MIRROR_ANNOTATION),
        v2[0]
            .metadata
            .annotations
            .as_ref()
            .unwrap()
            .get(CONFIG_HASH_ANNOTATION)
    );
}

#[tokio::test]
async fn unchanged_manifest_does_not_clobber_mirror_status() {
    use kubernetes_rs_common::types::Phase;
    let storage = MemoryStorage::new();
    let desired = vec![static_pod("sch", ":v1")];
    reconcile_mirror_pods(&storage, "node-1", &desired)
        .await
        .unwrap();
    let key = build_key("pods", Some("kube-system"), "sch-node-1");
    // simulate kubelet status sync writing phase=Running onto the mirror
    let mut mirror: kubernetes_rs_common::resources::Pod = storage.get(&key).await.unwrap();
    let mut status = mirror.status.clone().unwrap_or_default();
    status.phase = Some(Phase::Running);
    mirror.status = Some(status);
    storage.update(&key, &mirror).await.unwrap();

    reconcile_mirror_pods(&storage, "node-1", &desired)
        .await
        .unwrap();
    let mirror: kubernetes_rs_common::resources::Pod = storage.get(&key).await.unwrap();
    assert_eq!(
        mirror.status.as_ref().and_then(|s| s.phase.clone()),
        Some(Phase::Running)
    );
}

/// A mirror with a terminal phase is replaced: upstream never gives a static
/// pod one (kubelet_pods.go:1841, TODO(#116484)) and the storage-side
/// terminal-phase guards would keep refusing the pod's real status (#5403).
#[tokio::test]
async fn recreates_mirror_that_has_a_terminal_phase() {
    use kubernetes_rs_common::types::Phase;
    let storage = MemoryStorage::new();
    let desired = vec![static_pod("sch", ":v1")];
    reconcile_mirror_pods(&storage, "node-1", &desired)
        .await
        .unwrap();
    let key = build_key("pods", Some("kube-system"), "sch-node-1");
    let mut mirror: kubernetes_rs_common::resources::Pod = storage.get(&key).await.unwrap();
    mirror.status = Some(kubernetes_rs_common::resources::PodStatus {
        phase: Some(Phase::Failed),
        ..Default::default()
    });
    storage.update(&key, &mirror).await.unwrap();

    reconcile_mirror_pods(&storage, "node-1", &desired)
        .await
        .unwrap();
    let mirror: kubernetes_rs_common::resources::Pod = storage.get(&key).await.unwrap();
    assert_eq!(
        mirror.status.as_ref().and_then(|s| s.phase.clone()),
        Some(Phase::Pending)
    );
}

#[tokio::test]
async fn deletes_stale_mirror_when_manifest_removed() {
    let storage = MemoryStorage::new();
    let desired = vec![static_pod("sch", ":v1")];
    reconcile_mirror_pods(&storage, "node-1", &desired)
        .await
        .unwrap();
    reconcile_mirror_pods(&storage, "node-1", &[])
        .await
        .unwrap();
    let key = build_key("pods", Some("kube-system"), "sch-node-1");
    let got: Result<kubernetes_rs_common::resources::Pod, _> = storage.get(&key).await;
    assert!(got.is_err());
}

#[tokio::test]
async fn does_not_touch_other_nodes_or_regular_pods() {
    let storage = MemoryStorage::new();
    // a regular (non-mirror) pod on this node must never be deleted
    let yaml = YAML_POD.replace("kube-scheduler", "regular");
    let mut regular = parse_manifest(yaml.as_bytes(), "r.yaml").unwrap();
    regular.spec.as_mut().unwrap().node_name = Some("node-1".to_string());
    let rkey = build_key("pods", Some("kube-system"), "regular");
    storage.create(&rkey, &regular).await.unwrap();

    reconcile_mirror_pods(&storage, "node-1", &[])
        .await
        .unwrap();
    assert!(storage
        .get::<kubernetes_rs_common::resources::Pod>(&rkey)
        .await
        .is_ok());
}

use kubernetes_rs_kubelet::static_pods::merge_node_pods;

#[test]
fn merge_prefers_file_version_and_drops_mirror_duplicates() {
    let file_pod = static_pod("sch", ":v1"); // name sch-node-1, node-1
    let mirror = make_mirror_pod(&file_pod); // same name — storage copy
    let yaml = YAML_POD.replace("kube-scheduler", "regular");
    let mut regular = parse_manifest(yaml.as_bytes(), "r.yaml").unwrap();
    regular.spec.as_mut().unwrap().node_name = Some("node-1".to_string());

    let merged = merge_node_pods(&[mirror, regular], vec![file_pod.clone()], "node-1");
    let names: Vec<_> = merged.iter().map(|p| p.metadata.name.as_str()).collect();
    assert_eq!(names.len(), 2);
    assert!(names.contains(&"sch-node-1"));
    assert!(names.contains(&"regular"));
    // the sch-node-1 entry must be the file version (no mirror annotation)
    let sch = merged
        .iter()
        .find(|p| p.metadata.name == "sch-node-1")
        .unwrap();
    assert!(!is_mirror_pod(sch));
}

/// #5403: the file-sourced pod is only ever `Pending` (`applyDefaults`), so it starts from its stored
/// mirror's (status manager `GetPodStatus` for the mirror UID,
/// status_manager.go:418-423). Without it a restarted kubelet treats a
/// Running static pod as Pending and never reports its containers.
#[test]
fn merge_seeds_static_pod_status_from_its_mirror() {
    use kubernetes_rs_common::{resources::PodStatus, types::Phase};
    let file_pod = static_pod("sch", ":v1");
    assert_eq!(
        file_pod.status.as_ref().and_then(|s| s.phase.clone()),
        Some(Phase::Pending)
    );
    let mut mirror = make_mirror_pod(&file_pod);
    mirror.status = Some(PodStatus {
        phase: Some(Phase::Running),
        ..Default::default()
    });

    let merged = merge_node_pods(&[mirror], vec![file_pod], "node-1");
    let sch = merged
        .iter()
        .find(|p| p.metadata.name == "sch-node-1")
        .unwrap();
    assert!(!is_mirror_pod(sch));
    assert_eq!(
        sch.status.as_ref().and_then(|s| s.phase.clone()),
        Some(Phase::Running)
    );
}

fn mirror_with_phase(
    file_pod: &kubernetes_rs_common::resources::Pod,
    phase: kubernetes_rs_common::types::Phase,
) -> kubernetes_rs_common::resources::Pod {
    let mut mirror = make_mirror_pod(file_pod);
    mirror.status = Some(kubernetes_rs_common::resources::PodStatus {
        phase: Some(phase),
        ..Default::default()
    });
    mirror
}

fn merged_phase(
    mirror: kubernetes_rs_common::resources::Pod,
    file_pod: kubernetes_rs_common::resources::Pod,
) -> Option<kubernetes_rs_common::types::Phase> {
    merge_node_pods(&[mirror], vec![file_pod], "node-1")
        .into_iter()
        .find(|p| p.metadata.name == "sch-node-1")
        .unwrap()
        .status
        .and_then(|s| s.phase)
}

/// A mirror of an older manifest (different config hash) is not a mirror of
/// the new static pod (`IsMirrorPodOf`, pod_manager.go:306): its terminal
/// status must not reach the new incarnation.
#[test]
fn merge_ignores_mirror_of_an_older_manifest() {
    use kubernetes_rs_common::types::Phase;
    let old = static_pod("sch", ":v1");
    let new = static_pod("sch", ":v2");
    assert_ne!(
        old.metadata.annotations.as_ref().unwrap()[CONFIG_HASH_ANNOTATION],
        new.metadata.annotations.as_ref().unwrap()[CONFIG_HASH_ANNOTATION]
    );
    assert_eq!(
        merged_phase(mirror_with_phase(&old, Phase::Failed), new),
        Some(Phase::Pending)
    );
}

/// A mirror being deleted is replaced by `reconcile_mirror_pods`; it must not
/// seed status meanwhile.
#[test]
fn merge_ignores_mirror_with_deletion_timestamp() {
    use kubernetes_rs_common::types::Phase;
    let file_pod = static_pod("sch", ":v1");
    let mut mirror = mirror_with_phase(&file_pod, Phase::Running);
    mirror.metadata.deletion_timestamp = Some(chrono::Utc::now());
    assert_eq!(merged_phase(mirror, file_pod), Some(Phase::Pending));
}

/// A terminal phase is not inherited (upstream never assigns one to a static
/// pod: kubelet_pods.go:1841, status_manager.go:784, TODO(#116484)): a
/// restartPolicy=Always static pod whose mirror says Failed must be seen as
/// not terminal so the sync restarts its containers. The rest of the mirror's
/// status is kept as the previous status.
#[test]
fn merge_does_not_inherit_a_terminal_phase_from_the_mirror() {
    use kubernetes_rs_common::types::Phase;
    let file_pod = static_pod("sch", ":v1");
    // The manifest sets no restartPolicy: the decode defaults it.
    assert_eq!(
        file_pod.spec.as_ref().unwrap().restart_policy.as_deref(),
        Some("Always")
    );
    let mut mirror = mirror_with_phase(&file_pod, Phase::Failed);
    {
        let st = mirror.status.as_mut().unwrap();
        st.reason = Some("Evicted".into());
        st.message = Some("gone".into());
        st.pod_ip = Some("10.0.0.7".into());
    }
    let merged = merge_node_pods(&[mirror], vec![file_pod], "node-1");
    let st = merged
        .iter()
        .find(|p| p.metadata.name == "sch-node-1")
        .unwrap()
        .status
        .as_ref()
        .unwrap();
    assert_eq!(st.phase, None);
    assert_eq!(st.reason, None);
    assert_eq!(st.message, None);
    assert_eq!(st.pod_ip.as_deref(), Some("10.0.0.7"));
    assert!(!kubernetes_rs_kubelet::kubelet::terminal_phase_requires_termination(&merged[0]));
}

/// The mirror's status wins over a status carried by the manifest; the
/// manifest status is only the fallback (kubelet_pods.go:1903-1905).
#[test]
fn merge_prefers_mirror_status_over_manifest_status() {
    use kubernetes_rs_common::{resources::PodStatus, types::Phase};
    let mut file_pod = static_pod("sch", ":v1");
    file_pod.status = Some(PodStatus {
        phase: Some(Phase::Pending),
        ..Default::default()
    });
    let mirror = mirror_with_phase(&file_pod, Phase::Running);
    assert_eq!(merged_phase(mirror, file_pod.clone()), Some(Phase::Running));
    // no valid mirror: the manifest status stays
    let other = static_pod("sch", ":v9");
    assert_eq!(
        merged_phase(mirror_with_phase(&other, Phase::Running), file_pod),
        Some(Phase::Pending)
    );
}

#[test]
fn merge_filters_other_nodes() {
    let mut other = static_pod("sch", ":v1");
    other.spec.as_mut().unwrap().node_name = Some("node-2".to_string());
    let merged = merge_node_pods(&[other], vec![], "node-1");
    assert!(merged.is_empty());
}

/// A mirror pod with a deletionTimestamp (a client deleted it) is deleted and
/// recreated, never left Terminating forever.
/// Upstream: pkg/kubelet/kubelet.go:3333 tryReconcileMirrorPods
/// (`mirrorPod.DeletionTimestamp != nil || !IsMirrorPodOf` -> DeleteMirrorPod
/// with grace 0, mirror_client.go:133-134, then CreateMirrorPod).
#[tokio::test]
async fn recreates_mirror_that_has_a_deletion_timestamp() {
    let storage = MemoryStorage::new();
    let desired = vec![static_pod("sch", ":v1")];
    reconcile_mirror_pods(&storage, "node-1", &desired)
        .await
        .unwrap();
    let key = build_key("pods", Some("kube-system"), "sch-node-1");
    let mut mirror: kubernetes_rs_common::resources::Pod = storage.get(&key).await.unwrap();
    mirror.metadata.deletion_timestamp = Some(chrono::Utc::now());
    storage.update(&key, &mirror).await.unwrap();

    reconcile_mirror_pods(&storage, "node-1", &desired)
        .await
        .unwrap();
    let mirror: kubernetes_rs_common::resources::Pod = storage.get(&key).await.unwrap();
    assert!(mirror.metadata.deletion_timestamp.is_none());
    assert!(is_mirror_pod(&mirror));
}

/// `extractFromDir` (pkg/kubelet/config/file.go:154-197) globs `[^.]*`: every
/// entry that is not hidden and is a regular file is a manifest, whatever its
/// extension; a subdirectory is not recursed into.
#[test]
fn load_static_pods_reads_every_file_that_is_not_hidden() {
    let dir = tempfile::tempdir().unwrap();
    let write = |file: &str, name: &str| {
        std::fs::write(
            dir.path().join(file),
            YAML_POD.replace("kube-scheduler", name),
        )
        .unwrap()
    };
    write("plain", "aaa");
    write("web.manifest", "bbb");
    write(".hidden.yaml", "ccc");
    std::fs::create_dir(dir.path().join("sub.yaml")).unwrap();
    std::fs::write(
        dir.path().join("sub.yaml").join("d.yaml"),
        YAML_POD.replace("kube-scheduler", "ddd"),
    )
    .unwrap();

    let pods = load_static_pods(dir.path(), "node-1");
    let names: Vec<_> = pods.iter().map(|p| p.metadata.name.as_str()).collect();
    assert_eq!(names, vec!["aaa-node-1", "bbb-node-1"]);
}

/// `listConfig` (file.go:136-142): the manifest path may be one regular file.
#[test]
fn load_static_pods_reads_a_single_file() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("one.yaml");
    std::fs::write(&file, YAML_POD).unwrap();
    let pods = load_static_pods(&file, "node-1");
    let names: Vec<_> = pods.iter().map(|p| p.metadata.name.as_str()).collect();
    assert_eq!(names, vec!["kube-scheduler-node-1"]);
}

/// The pod manager's indexes are by `GetPodFullName`, `name_namespace`
/// (pod_manager.go:174-196): a static pod does not hide an API pod of its name
/// in another namespace.
#[test]
fn merge_keeps_an_api_pod_named_like_a_static_pod_of_another_namespace() {
    let desired = static_pod("sch", ":v1");
    let mut api = static_pod("sch", ":v2");
    api.metadata.namespace = Some("other".into());
    api.metadata.annotations = None;
    api.metadata.uid = "api-uid".into();

    let merged = merge_node_pods(std::slice::from_ref(&api), vec![desired.clone()], "node-1");

    let mut uids: Vec<&str> = merged.iter().map(|p| p.metadata.uid.as_str()).collect();
    uids.sort();
    let mut want = vec!["api-uid", desired.metadata.uid.as_str()];
    want.sort();
    assert_eq!(uids, want);
}

/// `GetPodsAndMirrorPods` reports a mirror as orphaned when no static pod has
/// its full name (pod_manager.go:221-231), and `HandlePodCleanups` deletes it
/// (kubelet_pods.go `deleteOrphanedMirrorPods`).
#[tokio::test]
async fn deletes_the_orphaned_mirror_of_another_namespace() {
    let storage = MemoryStorage::new();
    let desired = static_pod("sch", ":v1");
    let mut orphan = make_mirror_pod(&desired);
    orphan.metadata.namespace = Some("other".into());
    let key = build_key("pods", Some("other"), &orphan.metadata.name);
    storage.create(&key, &orphan).await.unwrap();

    reconcile_mirror_pods(&storage, "node-1", std::slice::from_ref(&desired))
        .await
        .unwrap();

    assert!(storage
        .get::<kubernetes_rs_common::resources::Pod>(&key)
        .await
        .is_err());
}

/// The status resent to a mirror of a terminated static pod is terminal; such a
/// mirror is kept, or it would be replaced on every pass.
#[tokio::test]
async fn keeps_the_terminal_mirror_of_a_terminated_static_pod() {
    use kubernetes_rs_common::resources::{Pod, PodStatus};
    use kubernetes_rs_common::types::Phase;
    let storage = MemoryStorage::new();
    let mut desired = static_pod("sch", ":v1");
    let status = PodStatus {
        phase: Some(Phase::Succeeded),
        ..Default::default()
    };
    let mut mirror = make_mirror_pod(&desired);
    mirror.metadata.uid = "mirror-uid".into();
    mirror.status = Some(status.clone());
    let key = build_key("pods", Some("kube-system"), &mirror.metadata.name);
    storage.create(&key, &mirror).await.unwrap();
    desired.status = Some(status);

    reconcile_mirror_pods(&storage, "node-1", std::slice::from_ref(&desired))
        .await
        .unwrap();

    let kept: Pod = storage.get(&key).await.unwrap();
    assert_eq!(kept.metadata.uid, "mirror-uid");
}

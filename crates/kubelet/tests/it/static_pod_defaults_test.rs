//! Static-pod manifests get the Pod-only API defaults at decode time.
//!
//! Upstream reads a manifest through the scheme —
//! `runtime.Decode(legacyscheme.Codecs.UniversalDecoder(), json)`
//! (`pkg/kubelet/config/common.go:122`) — and decoding a versioned object runs
//! its defaulters, so `SetObjectDefaults_Pod` and therefore `SetDefaults_Pod`
//! (`pkg/apis/core/v1/defaults.go:164-192`) apply.
//!
//! A static pod is the only pod in the cluster that never passes through the
//! api-server. Without this pass it would be the one pod whose limits-only
//! container reaches the runtime declaring no requests at all — a different QoS
//! class and different cgroup shares than the identical manifest posted to the
//! API.

use kubernetes_rs_kubelet::static_pods::{
    normalize_static_pod, normalize_static_pod_from, parse_manifest, pod_config_hash, SOURCE_HTTP,
};

const MANIFEST: &str = r#"
apiVersion: v1
kind: Pod
metadata:
  name: kube-apiserver
  namespace: kube-system
spec:
  initContainers:
  - name: init
    image: busybox
    resources:
      limits:
        cpu: 250m
        memory: 64Mi
  containers:
  - name: apiserver
    image: ghcr.io/indyjonesnl/kubernetes-rs-api-server:latest
    resources:
      limits:
        cpu: 500m
        memory: 128Mi
      requests:
        cpu: 100m
"#;

#[test]
fn requests_default_from_limits_at_decode() {
    let pod = parse_manifest(MANIFEST.as_bytes(), "kube-apiserver.yaml").unwrap();
    let spec = pod.spec.as_ref().unwrap();

    let app_requests = spec.containers[0]
        .resources
        .as_ref()
        .unwrap()
        .requests
        .as_ref()
        .unwrap();
    assert_eq!(
        app_requests.get("cpu").map(String::as_str),
        Some("100m"),
        "an explicit request is never overwritten by the limit"
    );
    assert_eq!(
        app_requests.get("memory").map(String::as_str),
        Some("128Mi"),
        "the absent memory request is filled from the limit"
    );
}

/// The init-container loop at `defaults.go:181-192` is a verbatim copy of the
/// container loop, and static pods are exactly where init containers carrying
/// only limits are common (control-plane manifests).
#[test]
fn init_container_requests_default_from_limits() {
    let pod = parse_manifest(MANIFEST.as_bytes(), "kube-apiserver.yaml").unwrap();
    let spec = pod.spec.as_ref().unwrap();

    let init_requests = spec.init_containers.as_ref().unwrap()[0]
        .resources
        .as_ref()
        .unwrap()
        .requests
        .as_ref()
        .unwrap();
    assert_eq!(init_requests.get("cpu").map(String::as_str), Some("250m"));
    assert_eq!(
        init_requests.get("memory").map(String::as_str),
        Some("64Mi")
    );
}

/// The config hash is taken from the *defaulted* spec, as upstream hashes the
/// pod its decoder already defaulted. Two manifests differing only in whether
/// they spell out the requests their limits imply describe the same effective
/// pod, so they must hash alike — otherwise the mirror pod churns on a purely
/// cosmetic manifest edit.
#[test]
fn config_hash_is_taken_from_the_defaulted_spec() {
    const IMPLICIT: &str = r#"
apiVersion: v1
kind: Pod
metadata:
  name: p
  namespace: kube-system
spec:
  containers:
  - name: c
    image: busybox
    resources:
      limits:
        cpu: 500m
"#;
    const EXPLICIT: &str = r#"
apiVersion: v1
kind: Pod
metadata:
  name: p
  namespace: kube-system
spec:
  containers:
  - name: c
    image: busybox
    resources:
      limits:
        cpu: 500m
      requests:
        cpu: 500m
"#;
    let implicit = parse_manifest(IMPLICIT.as_bytes(), "a.yaml").unwrap();
    let explicit = parse_manifest(EXPLICIT.as_bytes(), "b.yaml").unwrap();
    assert_eq!(pod_config_hash(&implicit), pod_config_hash(&explicit));
}

/// A manifest that declares no limits keeps `requests` absent — the upstream
/// guard is `Limits != nil`, so nothing is materialised out of nowhere.
#[test]
fn manifests_without_limits_are_untouched() {
    const NO_RESOURCES: &str = r#"
apiVersion: v1
kind: Pod
metadata:
  name: p
  namespace: kube-system
spec:
  containers:
  - name: c
    image: busybox
"#;
    let pod = parse_manifest(NO_RESOURCES.as_bytes(), "n.yaml").unwrap();
    let spec = pod.spec.as_ref().unwrap();
    assert!(
        spec.containers[0]
            .resources
            .as_ref()
            .and_then(|r| r.requests.as_ref())
            .is_none(),
        "absent limits must leave requests unset"
    );
}

/// Static pods also get the PodLevelResources half of `SetDefaults_Pod`
/// (`pkg/apis/core/v1/defaults.go:194-199`): the decode path is the same
/// `SetObjectDefaults_Pod`. Case ported from `TestPodResourcesDefaults`
/// ("pod requests=empty map limits=set, container requests=unset limits=set",
/// `pkg/apis/core/v1/defaults_test.go:378`).
#[test]
#[serial_test::serial]
fn pod_level_requests_default_at_decode() {
    let _g = kubernetes_rs_common::feature_gates::with_feature(
        kubernetes_rs_common::feature_gates::Feature::PodLevelResources,
        true,
    );
    const POD_LEVEL: &str = r#"
apiVersion: v1
kind: Pod
metadata:
  name: p
  namespace: kube-system
spec:
  resources:
    limits:
      cpu: 5m
      memory: 7Mi
    requests: {}
  containers:
  - name: a
    image: busybox
    resources:
      limits:
        cpu: 2m
        memory: 1Mi
  - name: b
    image: busybox
    resources:
      limits:
        cpu: 1m
        memory: 5Mi
"#;
    let pod = parse_manifest(POD_LEVEL.as_bytes(), "p.yaml").unwrap();
    let res = pod.spec.as_ref().unwrap().resources.as_ref().unwrap();
    let requests = res.requests.as_ref().unwrap();
    assert_eq!(requests.get("cpu").map(String::as_str), Some("3m"));
    assert_eq!(requests.get("memory").map(String::as_str), Some("6Mi"));
    let limits = res.limits.as_ref().unwrap();
    assert_eq!(limits.get("cpu").map(String::as_str), Some("5m"));
}

fn decode(spec: &str) -> anyhow::Result<kubernetes_rs_common::resources::Pod> {
    let manifest = format!("apiVersion: v1\nkind: Pod\nmetadata:\n  name: p\nspec:\n{spec}");
    normalize_static_pod(parse_manifest(manifest.as_bytes(), "p.yaml")?, "node-a")
}

/// `runtime.Decode` runs `SetObjectDefaults_Pod` (common.go:122).
#[test]
fn a_static_pod_gets_the_api_defaults() {
    let pod = decode("  containers:\n  - name: c\n    image: busybox:latest\n").unwrap();
    let spec = pod.spec.unwrap();
    assert_eq!(
        spec.containers[0].image_pull_policy.as_deref(),
        Some("Always")
    );
    assert_eq!(spec.restart_policy.as_deref(), Some("Always"));
    assert_eq!(spec.dns_policy.as_deref(), Some("ClusterFirst"));
    assert_eq!(spec.termination_grace_period_seconds, Some(30));
    assert_eq!(spec.enable_service_links, Some(true));
}

/// `applyDefaults` (common.go:60-108): the node name suffix, the `NoExecute`
/// toleration of a file pod, and a Pending status.
#[test]
fn apply_defaults_names_and_tolerates_a_file_pod() {
    let spec = "  containers:\n  - name: c\n    image: busybox\n";
    let pod = decode(spec).unwrap();
    assert_eq!(pod.metadata.name, "p-node-a");
    assert_eq!(
        pod.spec.as_ref().unwrap().node_name.as_deref(),
        Some("node-a")
    );
    let tolerations = pod.spec.unwrap().tolerations.unwrap_or_default();
    assert!(tolerations.iter().any(|t| t.key.is_none()
        && t.operator.as_deref() == Some("Exists")
        && t.effect.as_deref() == Some("NoExecute")));
    assert_eq!(
        pod.status.and_then(|s| s.phase),
        Some(kubernetes_rs_common::types::Phase::Pending)
    );

    let manifest = format!("apiVersion: v1\nkind: Pod\nmetadata:\n  name: p\nspec:\n{spec}");
    let http = normalize_static_pod_from(
        parse_manifest(manifest.as_bytes(), "p.yaml").unwrap(),
        "node-a",
        SOURCE_HTTP,
    )
    .unwrap();
    assert!(http
        .spec
        .unwrap()
        .tolerations
        .unwrap_or_default()
        .is_empty());
}

/// `tryDecodeSinglePod` runs `ValidatePodCreate` (common.go:141-144).
#[test]
fn an_invalid_static_pod_is_rejected() {
    let err = decode("  containers:\n  - name: Not_Valid\n    image: busybox\n").unwrap_err();
    assert!(
        err.to_string().contains("invalid pod") && err.to_string().contains("containers[0].name"),
        "{err}"
    );
}

/// `HasAPIObjectReference` (pkg/api/pod/util.go), gate
/// `PreventStaticPodAPIReferences` (common.go:151-160).
#[test]
fn a_static_pod_may_not_reference_api_objects() {
    let container = "  containers:\n  - name: c\n    image: busybox\n";
    for (extra, resource) in [
        ("  serviceAccountName: sa\n", "serviceaccounts"),
        ("  imagePullSecrets:\n  - name: s\n", "secrets"),
        (
            "  volumes:\n  - name: v\n    configMap:\n      name: cm\n",
            "configmaps",
        ),
        (
            "  volumes:\n  - name: v\n    persistentVolumeClaim:\n      claimName: c\n",
            "persistentvolumeclaims",
        ),
        (
            "  volumes:\n  - name: v\n    projected:\n      sources:\n      - configMap:\n          name: cm\n",
            "configmaps",
        ),
    ] {
        let err = decode(&format!("{container}{extra}")).unwrap_err();
        assert_eq!(
            err.to_string(),
            format!("static pods may not reference {resource}")
        );
    }
    let allowed = "  volumes:\n  - name: h\n    hostPath:\n      path: /tmp\n  - name: e\n    emptyDir: {}\n  - name: d\n    projected:\n      sources:\n      - downwardAPI:\n          items:\n          - path: n\n            fieldRef:\n              fieldPath: metadata.name\n";
    decode(&format!("{container}{allowed}")).unwrap();
}

/// The manifests the cluster scripts install must survive the decode.
#[test]
fn committed_control_plane_manifests_are_accepted() {
    for name in ["kube-scheduler.yaml", "kube-controller-manager.yaml"] {
        let path = format!(
            "{}/../../manifests/control-plane/{name}",
            env!("CARGO_MANIFEST_DIR")
        );
        let manifest = std::fs::read_to_string(path)
            .unwrap()
            .replace("@CERTS_PATH@", "/certs")
            .replace("@CONTROL_PLANE_IMAGE@", "image:latest")
            // The optional lines `bootstrap-cluster.sh` expands or deletes.
            .lines()
            .filter(|line| !(line.starts_with('@') && line.ends_with('@')))
            .collect::<Vec<_>>()
            .join("\n");
        let pod = parse_manifest(manifest.as_bytes(), name).unwrap();
        normalize_static_pod(pod, "node-1").unwrap_or_else(|e| panic!("{name}: {e}"));
    }
}

/// The `default` arm of `HasAPIObjectReference`'s projected source switch
/// (pkg/api/pod/util.go): a source that is not known to be API-free is rejected.
/// A field the decoder does not know is dropped, which leaves such a source.
#[test]
fn a_static_pod_with_an_unknown_projected_source_is_rejected() {
    for source in ["{}", "bogus: {}"] {
        let err = decode(&format!(
            "  containers:\n  - name: c\n    image: busybox\n  volumes:\n  - name: v\n    projected:\n      sources:\n      - {source}\n"
        ))
        .unwrap_err();
        assert_eq!(err.to_string(), "unknown source for projected volume \"v\"");
    }
}

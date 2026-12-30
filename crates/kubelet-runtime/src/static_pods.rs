//! Static pod support: pods defined by local manifest files, run by the
//! kubelet and projected into storage as read-only "mirror pods".
//!
//! Upstream: pkg/kubelet/config/file.go (file source),
//! pkg/kubelet/pod/mirror_client.go (mirror lifecycle),
//! pkg/kubelet/types/pod_update.go (config annotations).

use anyhow::{bail, Context, Result};
use kubernetes_rs_apiserver_defaults::defaults::{apply_pod_defaults, apply_pod_spec_defaults};
use kubernetes_rs_common::authz::node_graph::{visit_pod_configmap_names, visit_pod_secret_names};
use kubernetes_rs_common::feature_gates::{enabled, gate_enabled, Feature};
use kubernetes_rs_common::resources::pod::{PodStatus, Toleration, Volume};
use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_common::types::Phase;
use kubernetes_rs_validation::objectmeta::{name_is_dns_subdomain, validate_object_meta};
use kubernetes_rs_validation::pod::validate_pod_create;
use kubernetes_rs_validation::pod_status::validate_pod_metadata_annotations;
use kubernetes_rs_validation_base::field::Path as FieldPath;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::io::Read;
use std::path::Path;
use tracing::warn;

pub const CONFIG_SOURCE_ANNOTATION: &str = "kubernetes.io/config.source";
pub const CONFIG_MIRROR_ANNOTATION: &str = "kubernetes.io/config.mirror";
pub const CONFIG_HASH_ANNOTATION: &str = "kubernetes.io/config.hash";

/// `kubetypes.FileSource` / `kubetypes.HTTPSource` (pkg/kubelet/types/pod_update.go).
pub const SOURCE_FILE: &str = "file";
pub const SOURCE_HTTP: &str = "http";

/// `maxConfigLength` (pkg/kubelet/config/common.go:52): 10MB.
pub const MAX_CONFIG_LENGTH: usize = 10 * (1 << 20);

/// Decode a manifest-URL body: a single Pod first, then a PodList
/// (`sourceURL.extractFromURL`, pkg/kubelet/config/http.go:107-141).
/// Every pod gets `applyDefaults` for the HTTP source.
pub fn parse_http_manifest(data: &[u8], url: &str, node_name: &str) -> Result<Vec<Pod>> {
    // JSON is valid YAML, so one parser covers both (utilyaml.ToJSON).
    let value: serde_yaml::Value = serde_yaml::from_slice(data)
        .with_context(|| format!("{url}: received data that is neither JSON nor YAML"))?;
    let kind = value.get("kind").and_then(|k| k.as_str()).unwrap_or("");
    if kind == "PodList" {
        #[derive(serde::Deserialize)]
        struct List {
            #[serde(default)]
            items: Vec<Pod>,
        }
        let list: List =
            serde_yaml::from_value(value).with_context(|| format!("{url}: invalid pods list"))?;
        let mut pods = Vec::with_capacity(list.items.len());
        for mut item in list.items {
            // Items of a list carry no kind of their own on the wire.
            if item.type_meta.kind.is_empty() {
                item.type_meta.kind = "Pod".to_string();
            }
            let pod = finish_decoded_pod(item, url)?;
            pods.push(normalize_static_pod_from(pod, node_name, SOURCE_HTTP)?);
        }
        return Ok(pods);
    }
    let pod: Pod = serde_yaml::from_value(value).with_context(|| {
        format!(
            "{url}: received '{}', but couldn't parse as single or multiple pods",
            String::from_utf8_lossy(data)
        )
    })?;
    let pod = finish_decoded_pod(pod, url)?;
    Ok(vec![normalize_static_pod_from(
        pod,
        node_name,
        SOURCE_HTTP,
    )?])
}

/// Parse one manifest file (YAML or JSON) into a Pod. Rejects non-Pod kinds
/// and pods without a name.
pub fn parse_manifest(bytes: &[u8], file_name: &str) -> Result<Pod> {
    let pod: Pod = if file_name.ends_with(".json") {
        serde_json::from_slice(bytes).with_context(|| format!("parsing {file_name} as JSON"))?
    } else {
        serde_yaml::from_slice(bytes).with_context(|| format!("parsing {file_name} as YAML"))?
    };
    finish_decoded_pod(pod, file_name)
}

/// Kind/name checks plus the decode-time defaulting shared by the file and
/// URL sources (`tryDecodeSinglePod` / `tryDecodePodList`,
/// `pkg/kubelet/config/common.go`).
fn finish_decoded_pod(mut pod: Pod, file_name: &str) -> Result<Pod> {
    if pod.type_meta.kind != "Pod" {
        bail!("{file_name}: kind must be Pod");
    }
    if pod.metadata.name.is_empty() {
        bail!("{file_name}: metadata.name is required");
    }

    // Decoding a versioned object runs its defaulters: `tryDecodeSinglePod`
    // reads the manifest through `runtime.Decode` (pkg/kubelet/config/common.go),
    // which applies `SetObjectDefaults_Pod`. Serde has no such hook.
    // `pod_config_hash` runs after this, on the defaulted spec, as upstream
    // hashes the decoded pod.
    if let Some(spec) = pod.spec.as_mut() {
        apply_pod_defaults(spec);
        apply_pod_spec_defaults(spec);
    }

    Ok(pod)
}

fn hex_encode(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes.iter().fold(String::new(), |mut s, b| {
        let _ = write!(s, "{b:02x}");
        s
    })
}

/// Hash the pod's identity + spec (not status, not the hash annotations
/// themselves). Stable across kubelet restarts so mirrors don't churn.
pub fn pod_config_hash(pod: &Pod) -> String {
    let mut hasher = Sha256::new();
    hasher.update(pod.metadata.namespace.as_deref().unwrap_or("default"));
    hasher.update(b"/");
    hasher.update(&pod.metadata.name);
    hasher.update(serde_json::to_vec(&pod.spec).unwrap_or_default());
    hex_encode(&hasher.finalize()[..16])
}

/// Apply static-pod defaults, mirroring upstream applyDefaults
/// (pkg/kubelet/config/common.go): name suffix "-<node>", default namespace,
/// pin spec.nodeName, stamp config.source/config.hash, deterministic UID, the
/// file source's toleration and a Pending status. The result is then validated.
pub fn normalize_static_pod(pod: Pod, node_name: &str) -> Result<Pod> {
    normalize_static_pod_from(pod, node_name, SOURCE_FILE)
}

/// `applyDefaults` for a given source (`kubetypes.FileSource` /
/// `kubetypes.HTTPSource`); the source is stamped into
/// `kubernetes.io/config.source` and mixed into the derived UID.
pub fn normalize_static_pod_from(mut pod: Pod, node_name: &str, source: &str) -> Result<Pod> {
    // `generatePodName`.
    pod.metadata.name = format!("{}-{}", pod.metadata.name, node_name.to_lowercase());
    if pod.metadata.namespace.as_deref().unwrap_or("").is_empty() {
        pod.metadata.namespace = Some("default".to_string());
    }
    let spec = pod
        .spec
        .as_mut()
        .ok_or_else(|| anyhow::anyhow!("{}: spec is required", pod.metadata.name))?;
    spec.node_name = Some(node_name.to_string());

    let hash = pod_config_hash(&pod);
    // UID derived from the hash: stable while the manifest is unchanged, so
    // container labels and status writers agree across kubelet restarts.
    let uid_seed = if source == SOURCE_FILE {
        format!("static:{node_name}:{hash}")
    } else {
        format!("static-{source}:{node_name}:{hash}")
    };
    let h = Sha256::digest(uid_seed.as_bytes());
    pod.metadata.uid = format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        h[0], h[1], h[2], h[3], h[4], h[5], h[6], h[7], h[8], h[9], h[10], h[11], h[12], h[13], h[14], h[15]
    );

    let ann = pod.metadata.annotations.get_or_insert_with(HashMap::new);
    ann.insert(CONFIG_SOURCE_ANNOTATION.to_string(), source.to_string());
    ann.insert(CONFIG_HASH_ANNOTATION.to_string(), hash);
    if source == SOURCE_FILE {
        tolerate_no_execute(&mut pod);
    }
    pod.status = Some(PodStatus {
        phase: Some(Phase::Pending),
        ..Default::default()
    });
    validate_static_pod(&pod)?;
    Ok(pod)
}

/// "Applying the default Taint tolerations to static pods, so they are not
/// evicted when there are node problems" (`applyDefaults`): `Exists` for every
/// `NoExecute` taint, added as `helper.AddOrUpdateTolerationInPod` does.
fn tolerate_no_execute(pod: &mut Pod) {
    let Some(spec) = pod.spec.as_mut() else {
        return;
    };
    let tolerations = spec.tolerations.get_or_insert_with(Vec::new);
    let toleration = Toleration {
        key: None,
        operator: Some("Exists".to_string()),
        value: None,
        effect: Some("NoExecute".to_string()),
        toleration_seconds: None,
    };
    // `MatchToleration`: key, operator, value and effect identify one.
    let existing = tolerations.iter_mut().find(|t| {
        t.key.as_deref().unwrap_or("").is_empty()
            && t.operator == toleration.operator
            && t.value.as_deref().unwrap_or("").is_empty()
            && t.effect == toleration.effect
    });
    match existing {
        Some(t) => *t = toleration,
        None => tolerations.push(toleration),
    }
}

/// The checks `tryDecodeSinglePod` runs on the defaulted pod
/// (pkg/kubelet/config/common.go): `ValidatePodCreate`, then, behind
/// `PreventStaticPodAPIReferences`, `HasAPIObjectReference`.
fn validate_static_pod(pod: &Pod) -> Result<()> {
    let mut errs = validate_object_meta(
        &pod.metadata,
        true,
        name_is_dns_subdomain,
        &FieldPath::new("metadata"),
    );
    errs.extend(validate_pod_metadata_annotations(pod, None));
    errs.extend(validate_pod_create(
        pod,
        enabled(Feature::RelaxedDNSSearchValidation),
    ));
    if !errs.is_empty() {
        let errs: Vec<String> = errs.iter().map(ToString::to_string).collect();
        bail!("invalid pod: [{}]", errs.join(" "));
    }
    if gate_enabled("PreventStaticPodAPIReferences") == Some(true) {
        if let Some(resource) = api_object_reference(pod)? {
            bail!("static pods may not reference {resource}");
        }
    }
    Ok(())
}

/// `podutil.HasAPIObjectReference` (pkg/api/pod/util.go): the resource a pod
/// refers to through the API, if any. A volume or projected source that is not
/// known to be API-free is an error.
fn api_object_reference(pod: &Pod) -> Result<Option<&'static str>> {
    let Some(spec) = pod.spec.as_ref() else {
        return Ok(None);
    };
    if spec
        .service_account_name
        .as_deref()
        .is_some_and(|n| !n.is_empty())
    {
        return Ok(Some("serviceaccounts"));
    }
    if !visit_pod_secret_names(pod).is_empty() {
        return Ok(Some("secrets"));
    }
    if !visit_pod_configmap_names(pod).is_empty() {
        return Ok(Some("configmaps"));
    }
    if spec.resource_claims.iter().flatten().next().is_some() {
        return Ok(Some("resourceclaims"));
    }
    for v in spec.volumes.iter().flatten() {
        if is_local_volume(v) {
            continue;
        }
        let resource = if v.config_map.is_some() {
            "configmaps (via configmap volumes)"
        } else if v.secret.is_some() {
            "secrets (via secret volumes)"
        } else if v.csi.is_some() {
            "csidrivers (via CSI volumes)"
        } else if v.legacy_sources.glusterfs.is_some() {
            "endpoints (via glusterFS volumes)"
        } else if v.persistent_volume_claim.is_some() {
            "persistentvolumeclaims"
        } else if v.ephemeral.is_some() {
            "persistentvolumeclaims (via ephemeral volumes)"
        } else if v.legacy_sources.azure_file.is_some() {
            "secrets (via azureFile volumes)"
        } else if let Some(projected) = v.projected.as_ref() {
            for source in projected.sources.iter().flatten() {
                let resource = if source.config_map.is_some() {
                    "configmaps (via projected volumes)"
                } else if source.secret.is_some() {
                    "secrets (via projected volumes)"
                } else if source.service_account_token.is_some() {
                    "serviceaccounts (via projected volumes)"
                } else if source.cluster_trust_bundle.is_some() {
                    "clustertrustbundles"
                } else if source.pod_certificate.is_some() {
                    "podcertificates"
                } else if source.downward_api.is_some() {
                    continue;
                } else {
                    bail!("unknown source for projected volume {:?}", v.name);
                };
                return Ok(Some(resource));
            }
            continue;
        } else {
            bail!("unknown volume type for volume  {:?}", v.name);
        };
        return Ok(Some(resource));
    }
    Ok(None)
}

/// The volume sources `HasAPIObjectReference` knows to need no API object.
fn is_local_volume(v: &Volume) -> bool {
    let legacy = &v.legacy_sources;
    v.downward_api.is_some()
        || v.empty_dir.is_some()
        || v.host_path.is_some()
        || v.image.is_some()
        || v.iscsi.is_some()
        || v.nfs.is_some()
        || legacy.aws_elastic_block_store.is_some()
        || legacy.azure_disk.is_some()
        || legacy.cephfs.is_some()
        || legacy.cinder.is_some()
        || legacy.fc.is_some()
        || legacy.flex_volume.is_some()
        || legacy.flocker.is_some()
        || legacy.gce_persistent_disk.is_some()
        || legacy.git_repo.is_some()
        || legacy.photon_persistent_disk.is_some()
        || legacy.portworx_volume.is_some()
        || legacy.quobyte.is_some()
        || legacy.rbd.is_some()
        || legacy.scale_io.is_some()
        || legacy.storageos.is_some()
        || legacy.vsphere_volume.is_some()
}

/// The API-side projection of a static pod.
pub fn make_mirror_pod(static_pod: &Pod) -> Pod {
    let mut mirror = static_pod.clone();
    let hash = mirror
        .metadata
        .annotations
        .as_ref()
        .and_then(|a| a.get(CONFIG_HASH_ANNOTATION))
        .cloned()
        .unwrap_or_default();
    mirror
        .metadata
        .annotations
        .get_or_insert_with(HashMap::new)
        .insert(CONFIG_MIRROR_ANNOTATION.to_string(), hash);
    mirror
}

/// `IsMirrorPodOf` (pkg/kubelet/pod/pod_manager.go:306-316): same namespace
/// and name, and the mirror's `config.mirror` hash equals the static pod's
/// `config.hash`.
pub fn is_mirror_pod_of(mirror: &Pod, pod: &Pod) -> bool {
    let ns = |p: &Pod| {
        p.metadata
            .namespace
            .clone()
            .unwrap_or_else(|| "default".into())
    };
    if mirror.metadata.name != pod.metadata.name || ns(mirror) != ns(pod) {
        return false;
    }
    let annotation = |p: &Pod, key: &str| p.metadata.annotations.as_ref()?.get(key).cloned();
    match annotation(mirror, CONFIG_MIRROR_ANNOTATION) {
        Some(hash) => Some(hash) == annotation(pod, CONFIG_HASH_ANNOTATION),
        None => false,
    }
}

/// `kubecontainer.GetPodFullName` (`name_namespace`): the key of the pod
/// manager's full-name indexes (pod_manager.go:174-192). A pod with no
/// namespace is in `default`, as in [`is_mirror_pod_of`].
pub fn pod_full_name(pod: &Pod) -> String {
    full_name(
        &pod.metadata.name,
        pod.metadata.namespace.as_deref().unwrap_or("default"),
    )
}

/// `kubecontainer.BuildPodFullName`: `name_namespace`.
pub fn full_name(name: &str, namespace: &str) -> String {
    format!("{name}_{namespace}")
}

/// `podManager.TranslatePodUID` (pod_manager.go:266-278): the UID the runtime
/// records `pod`'s containers under. The runtime knows a static pod by the UID of
/// the config-source pod; its mirror in the API has a UID of its own, so a mirror
/// of the current static pod maps to the static pod's UID (the table
/// `updatePodsInternal` fills, :174-208, here keyed by [`pod_full_name`]).
/// Anything else keeps its own UID. The one translation shared by the CRI
/// runtime and the kubelet's streaming handlers (`findContainer`,
/// kubelet_pods.go:2696-2706), so the mirror-pod association lives in one place.
pub fn translate_pod_uid<'a>(
    static_pods: &std::collections::HashMap<String, Pod>,
    pod: &'a Pod,
) -> std::borrow::Cow<'a, str> {
    if is_mirror_pod(pod) {
        if let Some(sp) = static_pods
            .get(&pod_full_name(pod))
            .filter(|sp| is_mirror_pod_of(pod, sp))
        {
            return std::borrow::Cow::Owned(sp.metadata.uid.clone());
        }
    }
    std::borrow::Cow::Borrowed(pod.metadata.uid.as_str())
}

pub fn is_mirror_pod(pod: &Pod) -> bool {
    pod.metadata
        .annotations
        .as_ref()
        .map(|a| a.contains_key(CONFIG_MIRROR_ANNOTATION))
        .unwrap_or(false)
}

/// The pods of the manifest path, which is a directory of manifests or one
/// manifest file (`sourceFile.listConfig`, pkg/kubelet/config/file.go:121-151).
/// From a directory, every regular file whose name does not start with a dot
/// (`extractFromDir` globs `[^.]*`, :154-197). Invalid files are skipped with a
/// warning. Sorted by pod name, files of one name staying in file-name order.
pub fn load_static_pods(path: &Path, node_name: &str) -> Vec<Pod> {
    let unreadable = |e: std::io::Error| {
        warn!("static pods: cannot read {}: {}", path.display(), e);
        Vec::new()
    };
    let mut paths: Vec<_> = match std::fs::metadata(path) {
        Ok(meta) if meta.is_file() => vec![path.to_path_buf()],
        Ok(_) => match std::fs::read_dir(path) {
            Ok(entries) => entries
                .flatten()
                .filter(|e| !e.file_name().as_encoded_bytes().starts_with(b"."))
                .map(|e| e.path())
                .collect(),
            Err(e) => return unreadable(e),
        },
        Err(e) => return unreadable(e),
    };
    paths.sort();
    let mut pods = Vec::new();
    for path in paths {
        match load_manifest_file(&path, node_name) {
            Ok(pod) => pods.push(pod),
            Err(e) => warn!("static pods: skipping {}: {:#}", path.display(), e),
        }
    }
    pods.sort_by(|a, b| a.metadata.name.cmp(&b.metadata.name));
    pods
}

/// `sourceFile.extractFromFile` (file.go:200-236). `metadata` follows symlinks,
/// as `os.Stat` does; a directory or special file is not read.
fn load_manifest_file(path: &Path, node_name: &str) -> Result<Pod> {
    if !std::fs::metadata(path)?.is_file() {
        bail!("not a regular file");
    }
    let file_name = path.file_name().unwrap_or_default().to_string_lossy();
    let mut bytes = Vec::new();
    std::fs::File::open(path)?
        .take(MAX_CONFIG_LENGTH as u64 + 1)
        .read_to_end(&mut bytes)?;
    // `utilio.ReadAtMost` (file.go:220).
    if bytes.len() > MAX_CONFIG_LENGTH {
        bail!("the read limit is reached");
    }
    normalize_static_pod(parse_manifest(&bytes, &file_name)?, node_name)
}

/// `filterInvalidPods` (pkg/kubelet/config/config.go:337-353): the pods of one
/// source passed validation one by one, so only names can still conflict. The
/// first pod of a full name is kept; the second list holds the refused ones.
pub fn filter_invalid_pods(pods: Vec<Pod>) -> (Vec<Pod>, Vec<Pod>) {
    let mut names = std::collections::HashSet::new();
    pods.into_iter()
        .partition(|pod| names.insert(pod_full_name(pod)))
}

use kubernetes_rs_storage::{build_key, build_prefix, Storage};

/// Project `desired` static pods into storage as mirror pods and delete
/// stale mirrors for this node. Never touches non-mirror pods.
/// Upstream: pkg/kubelet/pod/mirror_client.go CreateMirrorPod /
/// DeleteMirrorPod (hash-compare via the config.mirror annotation).
pub async fn reconcile_mirror_pods<S: Storage>(
    storage: &S,
    node_name: &str,
    desired: &[Pod],
) -> Result<()> {
    for pod in desired {
        let ns = pod.metadata.namespace.as_deref().unwrap_or("default");
        let key = build_key("pods", Some(ns), &pod.metadata.name);
        let want_hash = pod
            .metadata
            .annotations
            .as_ref()
            .and_then(|a| a.get(CONFIG_HASH_ANNOTATION))
            .cloned()
            .unwrap_or_default();
        match storage.get::<Pod>(&key).await {
            Ok(existing) => {
                let have = existing
                    .metadata
                    .annotations
                    .as_ref()
                    .and_then(|a| a.get(CONFIG_MIRROR_ANNOTATION))
                    .cloned()
                    .unwrap_or_default();
                // Upstream tryReconcileMirrorPods (pkg/kubelet/kubelet.go:3333):
                // `mirrorPod.DeletionTimestamp != nil || !IsMirrorPodOf(..)` ->
                // delete the mirror (grace 0, mirror_client.go:133-134), then
                // recreate it. A client-deleted mirror must not stay Terminating.
                //
                // A mirror with a terminal phase is replaced too: a phase
                // inherited from the stored mirror is not authoritative for the
                // static pod (status_manager.go:784, TODO(#116484)); it is
                // recomputed from runtime state, which can itself yield a
                // terminal phase. The storage-side terminal-phase guards would
                // otherwise keep refusing that status (#5403). Not when the
                // static pod's own status (`pod.status`, from the status
                // manager) is terminal too.
                let terminal = |p: &Pod| {
                    matches!(
                        p.status.as_ref().and_then(|s| s.phase.as_ref()),
                        Some(Phase::Succeeded | Phase::Failed)
                    )
                };
                let terminal = terminal(&existing) && !terminal(pod);
                if have != want_hash || existing.metadata.deletion_timestamp.is_some() || terminal {
                    // manifest changed or mirror deleted: recreate it
                    let _ = storage.delete(&key).await;
                    storage.create(&key, &make_mirror_pod(pod)).await?;
                }
            }
            Err(_) => {
                storage.create(&key, &make_mirror_pod(pod)).await?;
            }
        }
    }

    // Delete orphaned mirrors: mirror-annotated pods on this node whose full
    // name no static pod has (`GetPodsAndMirrorPods`, pod_manager.go:221-231;
    // `HandlePodCleanups`, kubelet_pods.go).
    let desired_names: std::collections::HashSet<String> =
        desired.iter().map(pod_full_name).collect();
    let all: Vec<Pod> = storage.list(&build_prefix("pods", None)).await?;
    for pod in all {
        let on_node = pod
            .spec
            .as_ref()
            .and_then(|s| s.node_name.as_deref())
            .map(|n| n == node_name)
            .unwrap_or(false);
        if on_node && is_mirror_pod(&pod) && !desired_names.contains(&pod_full_name(&pod)) {
            let ns = pod.metadata.namespace.as_deref().unwrap_or("default");
            let _ = storage
                .delete(&build_key("pods", Some(ns), &pod.metadata.name))
                .await;
        }
    }
    Ok(())
}

/// Merge storage-sourced pods with file-sourced static pods for one node.
/// Mirror copies of static pods are dropped in favor of the file version
/// (the file source is authoritative; upstream never runs mirror pods).
/// Pods are told apart by full name, as the pod manager's indexes are
/// (`updatePodsInternal`, pod_manager.go:174-196).
pub fn merge_node_pods(storage_pods: &[Pod], static_pods: Vec<Pod>, node_name: &str) -> Vec<Pod> {
    let static_names: std::collections::HashSet<String> =
        static_pods.iter().map(pod_full_name).collect();
    // Only this node's pods are cloned: the list holds every pod in the
    // cluster and is scanned each sync pass.
    let mut merged: Vec<Pod> = storage_pods
        .iter()
        .filter(|p| {
            p.spec
                .as_ref()
                .and_then(|s| s.node_name.as_deref())
                .map(|n| n == node_name)
                .unwrap_or(false)
        })
        .filter(|p| !(is_mirror_pod(p) || static_names.contains(&pod_full_name(p))))
        .cloned()
        .collect();
    // The file-sourced pod carries no status of its own, so after a restart
    // every sync saw a Pending pod and never reported containers that were
    // already running (#5403). Upstream's status manager takes the stored
    // mirror's status as the previous status when it has none cached
    // (`updateStatusInternal`, pkg/kubelet/status/status_manager.go:781-800),
    // and `generateAPIPodStatus` starts from the previous status
    // (pkg/kubelet/kubelet_pods.go:1903-1905), falling back to `pod.Status`
    // only when there is none. The mirror must be one `IsMirrorPodOf` accepts
    // (pkg/kubelet/pod/pod_manager.go:306); a mirror being deleted is skipped,
    // as `tryReconcileMirrorPods` replaces it (kubelet.go:3333).
    //
    // A terminal phase inherited from the stored mirror is not authoritative
    // (`getPhase`'s `podIsTerminal` branch and status_manager.go:784 leave
    // static pods out, TODO(#116484)): the phase is recomputed from runtime
    // state, which can itself yield a terminal one. The reason and message
    // belong to the inherited phase and go with it.
    for mut pod in static_pods {
        let seeded = storage_pods
            .iter()
            .filter(|m| {
                m.metadata.deletion_timestamp.is_none()
                    && m.spec.as_ref().and_then(|s| s.node_name.as_deref()) == Some(node_name)
                    && is_mirror_pod_of(m, &pod)
            })
            .find_map(|m| m.status.clone());
        if let Some(mut status) = seeded {
            if matches!(status.phase, Some(Phase::Succeeded | Phase::Failed)) {
                status.phase = None;
                status.reason = None;
                status.message = None;
            }
            pod.status = Some(status);
        }
        merged.push(pod);
    }
    merged
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The `default` arm of `HasAPIObjectReference`'s volume switch. Decoding
    /// cannot reach it: `SetDefaults_Volume` makes a sourceless volume an
    /// emptyDir.
    #[test]
    fn a_volume_of_unknown_type_is_rejected() {
        let pod: Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": "p"},
            "spec": {"containers": [], "volumes": [{"name": "v"}]}
        }))
        .unwrap();
        let err = api_object_reference(&pod).unwrap_err();
        assert_eq!(err.to_string(), "unknown volume type for volume  \"v\"");
    }
}

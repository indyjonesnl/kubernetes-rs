//! external-provisioner `pkg/controller/snapshot_finalizer_controller.go`
//! (`SnapshotFinalizerController`, v6.3.0): a periodic sweep that removes the
//! provisioner's source-protection finalizer from VolumeSnapshots no Pending
//! claim restores from. It is left behind when the provisioner stops between
//! setting and removing it, when a second provisioning attempt fails for good,
//! or when the claim is deleted while it is being provisioned.
//!
//! Upstream reads snapshots from an informer and tolerates a missing `list` or
//! `update` permission; this process reads and writes storage directly, so
//! each sweep lists, and there is no RBAC case.

use crate::csi_provisioner::{
    finalizers_of, SNAPSHOT_API_GROUP, SNAPSHOT_KIND, SNAPSHOT_SOURCE_PROTECTION_FINALIZER,
    VOLUME_SNAPSHOTS,
};
use kubernetes_rs_common::resources::volume::PersistentVolumeClaimPhase;
use kubernetes_rs_common::resources::PersistentVolumeClaim;
use kubernetes_rs_storage::{build_key, build_prefix, Storage};
use std::collections::HashSet;
use tracing::{debug, info, warn};

/// `IsVolumeSnapshotV1Available` (external-provisioner
/// `pkg/features/features.go`): discovery lists `VolumeSnapshot` in
/// `snapshot.storage.k8s.io/v1`, that is, its CRD is Established and serves v1.
pub async fn volume_snapshot_v1_available<S: Storage>(storage: &S) -> bool {
    let key = build_key(
        "customresourcedefinitions",
        None,
        "volumesnapshots.snapshot.storage.k8s.io",
    );
    let Ok(crd) = storage.get::<serde_json::Value>(&key).await else {
        return false;
    };
    let any = |pointer: &str, test: &dyn Fn(&serde_json::Value) -> bool| {
        crd.pointer(pointer)
            .and_then(|v| v.as_array())
            .is_some_and(|items| items.iter().any(test))
    };
    any("/spec/versions", &|v| {
        v["name"] == "v1" && v["served"] == true
    }) && any("/status/conditions", &|c| {
        c["type"] == "Established" && c["status"] == "True"
    })
}

/// `namespace, name` of the snapshot a claim restores from, through
/// `dataSource` or `dataSourceRef` (`isSnapshotSourcePVC`,
/// `snapshotNameFromPVC`).
fn snapshot_of(claim: &PersistentVolumeClaim) -> Option<(&str, &str)> {
    let namespace = claim.metadata.namespace.as_deref().unwrap_or_default();
    let is_snapshot = |kind: &str, api_group: Option<&str>| {
        kind == SNAPSHOT_KIND && api_group.is_none_or(|g| g == SNAPSHOT_API_GROUP)
    };
    if let Some(ds) = &claim.spec.data_source {
        if is_snapshot(&ds.kind, ds.api_group.as_deref()) {
            return Some((namespace, &ds.name));
        }
    }
    let ds = claim.spec.data_source_ref.as_ref()?;
    is_snapshot(&ds.kind, ds.api_group.as_deref()).then(|| {
        let namespace = ds
            .namespace
            .as_deref()
            .filter(|n| !n.is_empty())
            .unwrap_or(namespace);
        (namespace, ds.name.as_str())
    })
}

/// `sweepOrphanedFinalizers`. Snapshots are read before claims, and each update
/// is conditional on the version read, as upstream's is; a conflict waits for
/// the next sweep.
pub async fn sweep_orphaned_finalizers<S: Storage>(storage: &S) {
    let snapshots: Vec<serde_json::Value> =
        match storage.list(&build_prefix(VOLUME_SNAPSHOTS, None)).await {
            Ok(s) => s,
            Err(e) => {
                debug!("SnapshotFinalizerProtection: failed to list VolumeSnapshots: {e}");
                return;
            }
        };
    // `buildPendingSnapshotIndex`. Upstream reads an informer's cache, which
    // cannot fail; without the claims nothing is known to be orphaned.
    let claims: Vec<PersistentVolumeClaim> = match storage
        .list(&build_prefix("persistentvolumeclaims", None))
        .await
    {
        Ok(c) => c,
        Err(e) => {
            debug!("SnapshotFinalizerProtection: failed to list PVCs: {e}");
            return;
        }
    };
    let pending: HashSet<(&str, &str)> = claims
        .iter()
        .filter(|c| {
            c.status
                .as_ref()
                .is_none_or(|s| matches!(s.phase, PersistentVolumeClaimPhase::Pending))
        })
        .filter_map(snapshot_of)
        .collect();

    for mut snapshot in snapshots {
        let mut finalizers = finalizers_of(&snapshot);
        if !finalizers
            .iter()
            .any(|f| f == SNAPSHOT_SOURCE_PROTECTION_FINALIZER)
        {
            continue;
        }
        let text = |field: &str| {
            snapshot["metadata"][field]
                .as_str()
                .unwrap_or_default()
                .to_string()
        };
        let (namespace, name) = (text("namespace"), text("name"));
        if pending.contains(&(namespace.as_str(), name.as_str())) {
            continue;
        }
        finalizers.retain(|f| f != SNAPSHOT_SOURCE_PROTECTION_FINALIZER);
        snapshot["metadata"]["finalizers"] = serde_json::json!(finalizers);
        let key = build_key(VOLUME_SNAPSHOTS, Some(&namespace), &name);
        match storage.update(&key, &snapshot).await {
            Ok(_) => info!(
                "SnapshotFinalizerProtection: removed orphaned finalizer from snapshot {namespace}/{name}"
            ),
            Err(
                e @ (kubernetes_rs_common::Error::NotFound(_)
                | kubernetes_rs_common::Error::Conflict(_)),
            ) => debug!(
                "SnapshotFinalizerProtection: transient error removing finalizer from snapshot {namespace}/{name}, will retry: {e}"
            ),
            Err(e) => warn!(
                "SnapshotFinalizerProtection: failed to remove finalizer from snapshot {namespace}/{name}: {e}"
            ),
        }
    }
}

//! ControllerRevision helpers.
//!
//! Port of `pkg/controller/history/controller_history.go`:
//! `ControllerRevisionName` (:51), `HashControllerRevision` (:94),
//! `SortControllerRevisions` / `byRevision` (:112, :140-148), `EqualRevision`
//! (:118) and `FindEqualRevisions` (:126), plus `rand.SafeEncodeString`
//! (`apimachinery/pkg/util/rand/rand.go:119-127`).
//!
//! Deviation: our `ControllerRevision.data` is a `serde_json::Value`, not
//! upstream's `RawExtension{Raw, Object}`, so the hashed bytes are the
//! value's compact JSON (map keys sorted, as serde_json's `Map` is ordered).

use std::collections::HashMap;

use kubernetes_rs_common::resources::ControllerRevision;
use kubernetes_rs_common::types::OwnerReference;

/// `ControllerRevisionHashLabel`.
pub const CONTROLLER_REVISION_HASH_LABEL: &str = "controller.kubernetes.io/hash";

/// `rand.alphanums`.
const ALPHANUMS: &[u8] = b"bcdfghjklmnpqrstvwxz2456789";

/// `rand.SafeEncodeString`.
pub fn safe_encode_string(s: &str) -> String {
    s.chars()
        .map(|c| ALPHANUMS[(c as usize) % ALPHANUMS.len()] as char)
        .collect()
}

/// `hash/fnv.New32` (FNV-1, not FNV-1a): multiply then xor.
pub fn fnv1_32(data: &[u8]) -> u32 {
    let mut h: u32 = 0x811c_9dc5;
    for b in data {
        h = h.wrapping_mul(0x0100_0193);
        h ^= u32::from(*b);
    }
    h
}

/// `HashControllerRevision`: FNV-1 over the data, then (when `probe` is set)
/// its decimal string, rendered with `SafeEncodeString`.
pub fn hash_controller_revision(revision: &ControllerRevision, probe: Option<i32>) -> String {
    let mut bytes = revision
        .data
        .as_ref()
        // `Data.Raw` as `getPatch` builds it: `json.Marshal` of a map. The
        // hash takes it as it is (controller_history.go:94-96); the numbers in
        // it are whatever `getPatch` decoded: `int64` for a DaemonSet
        // (daemon/update.go), `float64` for a StatefulSet
        // (statefulset/stateful_set_utils.go), which the producer of the data
        // has to apply.
        .map(|d| kubernetes_rs_common::go_json::marshal(d).into_bytes())
        .unwrap_or_default();
    if let Some(p) = probe {
        bytes.extend_from_slice(p.to_string().as_bytes());
    }
    safe_encode_string(&fnv1_32(&bytes).to_string())
}

/// The parent object a revision belongs to (`metav1.Object` + `schema.GroupVersionKind`
/// as consumed by `NewControllerRevision`).
pub struct RevisionParent<'a> {
    pub api_version: &'a str,
    pub kind: &'a str,
    pub name: &'a str,
    pub uid: &'a str,
}

/// `NewControllerRevision` (controller_history.go:66-88): copies the template
/// labels, sets a `metav1.NewControllerRef` owner reference (controller=true,
/// blockOwnerDeletion=true), the data and revision, then names the revision
/// `<parent>-<hash>` and stamps the hash label. Namespace is left to the caller
/// (upstream does not set it either).
pub fn new_controller_revision(
    parent: &RevisionParent<'_>,
    template_labels: &HashMap<String, String>,
    data: serde_json::Value,
    revision: i64,
    collision_count: Option<i32>,
) -> ControllerRevision {
    let mut cr = ControllerRevision::new("", "", revision);
    cr.metadata.namespace = None;
    cr.data = Some(data);
    let mut labels = template_labels.clone();
    cr.metadata.owner_references = Some(vec![OwnerReference {
        api_version: parent.api_version.to_string(),
        kind: parent.kind.to_string(),
        name: parent.name.to_string(),
        uid: parent.uid.to_string(),
        block_owner_deletion: Some(true),
        controller: Some(true),
    }]);
    let hash = hash_controller_revision(&cr, collision_count);
    cr.metadata.name = controller_revision_name(parent.name, &hash);
    labels.insert(CONTROLLER_REVISION_HASH_LABEL.to_string(), hash);
    cr.metadata.labels = Some(labels);
    cr
}

/// `ControllerRevisionName`: the prefix is cut to 223 bytes so
/// `<prefix>-<hash>` fits a name.
pub fn controller_revision_name(prefix: &str, hash: &str) -> String {
    let prefix = if prefix.len() > 223 {
        &prefix[..223]
    } else {
        prefix
    };
    format!("{prefix}-{hash}")
}

/// `SortControllerRevisions`: stable, by `revision`, then creation time
/// ascending (`Less` returns `j.CreationTimestamp.After(i.CreationTimestamp)`,
/// :145), then name (`byRevision.Less`, :140-148).
pub fn sort_controller_revisions(revisions: &mut [ControllerRevision]) {
    revisions.sort_by(|a, b| {
        a.revision
            .cmp(&b.revision)
            .then_with(|| {
                a.metadata
                    .creation_timestamp
                    .cmp(&b.metadata.creation_timestamp)
            })
            .then_with(|| a.metadata.name.cmp(&b.metadata.name))
    });
}

/// `EqualRevision`: equal data.
pub fn equal_revision(lhs: &ControllerRevision, rhs: &ControllerRevision) -> bool {
    lhs.data == rhs.data
}

/// `FindEqualRevisions`: the revisions whose data equals `needle`'s.
pub fn find_equal_revisions<'a>(
    revisions: &'a [ControllerRevision],
    needle: &ControllerRevision,
) -> Vec<&'a ControllerRevision> {
    revisions
        .iter()
        .filter(|r| equal_revision(r, needle))
        .collect()
}

/// Why a [`ControllerRevisionClient::create`] failed. `AlreadyExists` is the
/// `errors.IsAlreadyExists(err)` branch of `CreateControllerRevision`.
#[derive(Debug)]
pub enum CreateRevisionError {
    AlreadyExists,
    Other(anyhow::Error),
}

/// The slice of `AppsV1().ControllerRevisions(ns)` that `realHistory` uses
/// for `CreateControllerRevision`.
#[async_trait::async_trait]
pub trait ControllerRevisionClient: Send + Sync {
    async fn create(
        &self,
        namespace: &str,
        revision: &ControllerRevision,
    ) -> Result<ControllerRevision, CreateRevisionError>;
    async fn get(&self, namespace: &str, name: &str) -> anyhow::Result<ControllerRevision>;
}

/// `realHistory.CreateControllerRevision`
/// (`pkg/controller/history/controller_history.go:221-249`): create the
/// revision named `<parent>-<hash>`; on a name collision with different data
/// bump `collision_count` (folded into the hash) and try again, and on a
/// collision with identical data return the existing revision.
///
/// `collision_count` mirrors the Go `*int32`: `None` is the
/// "collisionCount should not be nil" error.
pub async fn create_controller_revision<C: ControllerRevisionClient>(
    client: &C,
    parent_name: &str,
    parent_namespace: &str,
    revision: &ControllerRevision,
    collision_count: Option<&mut i32>,
) -> anyhow::Result<ControllerRevision> {
    let Some(collision_count) = collision_count else {
        anyhow::bail!("collisionCount should not be nil");
    };
    // Clone the input; the hash is always taken from the original revision.
    let mut clone = revision.clone();
    loop {
        let hash = hash_controller_revision(revision, Some(*collision_count));
        clone.metadata.name = controller_revision_name(parent_name, &hash);
        match client.create(parent_namespace, &clone).await {
            Ok(created) => return Ok(created),
            Err(CreateRevisionError::AlreadyExists) => {
                let exists = client.get(parent_namespace, &clone.metadata.name).await?;
                if exists.data == clone.data {
                    return Ok(exists);
                }
                *collision_count += 1;
            }
            Err(CreateRevisionError::Other(e)) => return Err(e),
        }
    }
}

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

use kubernetes_rs_common::resources::ControllerRevision;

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
        .map(|d| serde_json::to_vec(d).unwrap_or_default())
        .unwrap_or_default();
    if let Some(p) = probe {
        bytes.extend_from_slice(p.to_string().as_bytes());
    }
    safe_encode_string(&fnv1_32(&bytes).to_string())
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

/// `SortControllerRevisions`: stable, by `revision`, then creation time, then
/// name (`byRevision.Less`).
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

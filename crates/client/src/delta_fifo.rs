//! DeltaFIFO delta lists and `dedupDeltas`.
//!
//! Port of `staging/src/k8s.io/client-go/tools/cache/delta_fifo.go`:
//! `DeltaType`, `Delta`, `DeletedFinalStateUnknown`, `dedupDeltas`, `isDup`,
//! `isDeletionDup` and the append step of `queueActionLocked`
//! (`newDeltas := append(oldDeltas, Delta{actionType, obj}); dedupDeltas`).
//!
//! A re-list can emit `Deleted(DeletedFinalStateUnknown)` for an object the
//! watch also reports as a real `Deleted`; the two coalesce into one delta
//! (the case pinned as rand-8 / rand-26 in
//! `conformance/oracle/watch/known-divergences.json`). The full queue
//! (`Pop`, `Replace`, `Resync`) is a follow-up; this is the list algebra it
//! sits on.

/// `DeltaType`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeltaType {
    Added,
    Updated,
    Deleted,
    /// Emitted by `Replace` when `EmitDeltaTypeReplaced` is set.
    Replaced,
    /// A periodic resync, or `Replace` without `EmitDeltaTypeReplaced`.
    Sync,
}

/// A delta's object: the object itself or `DeletedFinalStateUnknown`
/// (`delta_fifo.go:677`): the object was deleted while the watch was down, so
/// `last_known` is only the last state the store saw.
#[derive(Debug, Clone, PartialEq)]
pub enum DeltaObject<T> {
    Object(T),
    DeletedFinalStateUnknown { key: String, last_known: T },
}

/// `Delta`.
#[derive(Debug, Clone, PartialEq)]
pub struct Delta<T> {
    pub delta_type: DeltaType,
    pub object: DeltaObject<T>,
}

impl<T> Delta<T> {
    pub fn new(delta_type: DeltaType, object: DeltaObject<T>) -> Self {
        Self { delta_type, object }
    }
}

/// `isDeletionDup(a, b)`: two consecutive Deleted deltas collapse to one,
/// preferring the older one unless it only carries `DeletedFinalStateUnknown`.
fn is_deletion_dup<T: Clone>(a: &Delta<T>, b: &Delta<T>) -> Option<Delta<T>> {
    if b.delta_type != DeltaType::Deleted || a.delta_type != DeltaType::Deleted {
        return None;
    }
    if matches!(b.object, DeltaObject::DeletedFinalStateUnknown { .. }) {
        return Some(a.clone());
    }
    Some(b.clone())
}

/// `dedupDeltas`: only the last two deltas are examined.
pub fn dedup_deltas<T: Clone>(mut deltas: Vec<Delta<T>>) -> Vec<Delta<T>> {
    let n = deltas.len();
    if n < 2 {
        return deltas;
    }
    if let Some(out) = is_deletion_dup(&deltas[n - 1], &deltas[n - 2]) {
        deltas[n - 2] = out;
        deltas.truncate(n - 1);
    }
    deltas
}

/// The append step of `queueActionLocked`: add `delta` to an object's list and
/// dedup.
pub fn append_delta<T: Clone>(old: Vec<Delta<T>>, delta: Delta<T>) -> Vec<Delta<T>> {
    let mut deltas = old;
    deltas.push(delta);
    dedup_deltas(deltas)
}

#[cfg(test)]
mod tests {
    use super::*;
    use DeltaObject::*;
    use DeltaType::*;

    fn d(t: DeltaType, o: &str) -> Delta<String> {
        Delta::new(t, Object(o.to_string()))
    }
    fn unknown(o: &str) -> Delta<String> {
        Delta::new(
            Deleted,
            DeletedFinalStateUnknown {
                key: "k".into(),
                last_known: o.to_string(),
            },
        )
    }

    #[test]
    fn short_lists_are_untouched() {
        assert!(dedup_deltas::<String>(vec![]).is_empty());
        assert_eq!(dedup_deltas(vec![d(Added, "a")]), vec![d(Added, "a")]);
    }

    #[test]
    fn non_deletions_never_coalesce() {
        let l = vec![d(Added, "a"), d(Updated, "a"), d(Updated, "b")];
        assert_eq!(dedup_deltas(l.clone()), l);
        // A Deleted after an Updated stays.
        let l = vec![d(Updated, "a"), d(Deleted, "a")];
        assert_eq!(dedup_deltas(l.clone()), l);
    }

    #[test]
    fn real_deleted_then_unknown_keeps_the_older_real_one() {
        // isDeletionDup(a = newer, b = older): b is the real Deleted.
        let l = vec![d(Added, "a"), d(Deleted, "real"), unknown("stale")];
        assert_eq!(dedup_deltas(l), vec![d(Added, "a"), d(Deleted, "real")]);
    }

    #[test]
    fn unknown_then_real_deleted_keeps_the_newer_real_one() {
        let l = vec![unknown("stale"), d(Deleted, "real")];
        assert_eq!(dedup_deltas(l), vec![d(Deleted, "real")]);
    }

    #[test]
    fn two_real_deletions_keep_the_older() {
        let l = vec![d(Deleted, "first"), d(Deleted, "second")];
        assert_eq!(dedup_deltas(l), vec![d(Deleted, "first")]);
    }

    #[test]
    fn append_delta_dedups_as_queue_action_locked_does() {
        let l = append_delta(vec![d(Added, "a"), unknown("stale")], d(Deleted, "real"));
        assert_eq!(l, vec![d(Added, "a"), d(Deleted, "real")]);
    }
}

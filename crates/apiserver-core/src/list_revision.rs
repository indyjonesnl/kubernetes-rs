//! List-level resourceVersion helpers shared by every list handler, the
//! generic endpoint handlers and the list snapshot middleware. Moved out of
//! `handlers/mod.rs` so the shared base does not depend on `handlers`.

/// Compute the list-level resourceVersion from the max item resourceVersion.
/// This uses etcd mod_revisions (from individual items) rather than timestamps.
/// Using timestamps causes LIST+WATCH failures because watches start from a
/// revision that etcd never reaches.
pub fn list_resource_version<T: serde::Serialize>(items: &[T]) -> String {
    let mut max_rv: i64 = 0;
    for item in items {
        if let Ok(v) = serde_json::to_value(item) {
            if let Some(rv_str) = v
                .get("metadata")
                .and_then(|m| m.get("resourceVersion"))
                .and_then(|r| r.as_str())
            {
                if let Ok(rv) = rv_str.parse::<i64>() {
                    if rv > max_rv {
                        max_rv = rv;
                    }
                }
            }
        }
    }
    if max_rv > 0 {
        max_rv.to_string()
    } else {
        "1".to_string()
    }
}

/// Resolve the `metadata.resourceVersion` to stamp on a LIST collection
/// response.
///
/// Upstream Kubernetes semantics: a LIST's `metadata.resourceVersion` is the
/// store revision at which the list was taken (etcd's header revision).
/// client-go's `Reflector.ListAndWatch` (every informer, e.g. Lens) does
/// LIST -> read `list.metadata.resourceVersion` -> WATCH from it. An empty or
/// "0" value makes the reflector unable to start a watch and it falls into a
/// constant relist loop, so live updates never arrive.
///
/// This queries `storage.current_revision()` and renders it as a decimal
/// string. If that call fails (or returns a non-positive revision) it falls
/// back to the maximum item resourceVersion via [`list_resource_version`],
/// which itself never returns `""` (it falls back to `"1"`). The result is
/// therefore guaranteed to be a non-empty `^[0-9]+$` string.
///
/// **The result is never below an item the list returned.** The two sources
/// were previously independent — the revision came from the store, the items
/// from a separate read — so nothing tied them together, and a
/// `current_revision()` that answered even one revision stale handed back a
/// collection RV below an object in its own `items`. A client that then
/// watches from that RV (`Reflector.ListAndWatch`, and every e2e
/// `List` -> `Watch(ResourceVersion: list.ResourceVersion)` pair) gets that
/// object's CREATE replayed: the first event is `ADDED` where the client
/// expects `MODIFIED`. Verified against a rhino-backed api-server — a watch
/// one revision below an object's creation replays it as `ADDED` (#1824).
///
/// Upstream cannot express this bug: the list and its `ResourceVersion` come
/// from one etcd range response (`storage/etcd3.GetList` stamps
/// `getResp.Header.Revision`), so the RV is the revision the snapshot was
/// taken at by construction. Taking the max restores that invariant here.
pub async fn list_collection_resource_version<T: serde::Serialize>(
    storage: &kubernetes_rs_storage::StorageBackend,
    items: &[T],
) -> String {
    use kubernetes_rs_storage::Storage;
    let current = match storage.current_revision().await {
        Ok(rev) if rev > 0 => Some(rev),
        _ => None,
    };
    collection_resource_version(current, &list_resource_version(items))
}

/// `ValidateListOptions` for a list that is synthesized rather than read from
/// the store (metrics.k8s.io, componentstatuses, custom/external metrics).
/// Upstream `ListResource`
/// (`apiserver/pkg/endpoints/handlers/get.go`) validates the options of every
/// list; there is no resourceVersion floor here because nothing is read from
/// the store (#2814).
pub fn validate_synthesized_list_options(
    params: &std::collections::HashMap<String, String>,
) -> kubernetes_rs_common::Result<()> {
    let errs = crate::list_options::validate_list_options(params);
    if errs.is_empty() {
        return Ok(());
    }
    // `NewInvalid(meta.k8s.io ListOptions, "", errs)`, as `prepare_list`.
    Err(kubernetes_rs_common::Error::new_invalid(
        "meta.k8s.io",
        "ListOptions",
        "",
        errs,
    ))
}

/// The revision a LIST reads at, taken BEFORE the items so the RV stamped on
/// the response is the revision the items were read at (#3078). Lives here,
/// with the other sanctioned revision readers, because the list-handler guard
/// forbids list functions from touching `current_revision()` themselves.
pub async fn list_snapshot_revision<S: kubernetes_rs_storage::Storage + ?Sized>(
    storage: &S,
    prefix: &str,
) -> Option<i64> {
    match storage.current_revision_of(prefix).await {
        Ok(rev) if rev > 0 => Some(rev),
        _ => None,
    }
}

/// Pure core of [`list_collection_resource_version`]: the greater of the store
/// revision and the highest item resourceVersion, as a decimal string.
pub fn collection_resource_version(current_revision: Option<i64>, items_max_rv: &str) -> String {
    let items_rv = items_max_rv.parse::<i64>().unwrap_or(0);
    match current_revision {
        Some(rev) => rev.max(items_rv).to_string(),
        None => items_max_rv.to_string(),
    }
}

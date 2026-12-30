//! `ListOptions` handling shared by the list handlers and DELETE of a
//! collection (#2224, #2686: one `validate_list_options`).
//!
//! Upstream decodes `ListOptions`, runs `ValidateListOptions`, and hands the
//! options to the storage, which enforces the resourceVersion floor:
//!
//! * `ValidateListOptions`
//!   (apimachinery `pkg/apis/meta/internalversion/validation/validation.go:28-51`)
//!   rejects `resourceVersionMatch` without `resourceVersion`, with `continue`,
//!   with a value other than `Exact`/`NotOlderThan`, `Exact` with
//!   `resourceVersion=0`, and any `sendInitialEvents` on a list.
//! * The list's `resourceVersion` is a floor, not a pin: "Get the result from
//!   at least the specified resource version" (etcd3 `GetList` ->
//!   `validateMinimumResourceVersion`, storage/etcd3/store.go:1094-1108; the
//!   watch cache's `waitUntilFreshAndBlock`, cacher/watch_cache.go:448-488). A
//!   version the storage has not reached yet waits `blockTimeout`, then fails
//!   with `NewTooLargeResourceVersionError` (storage/errors.go:229-242).
//!
//! * `resourceVersionMatch=Exact` reads the collection AS OF that revision:
//!   `ValidateListOptions` sets `withRev = parsedRV`
//!   (`storage/interfaces.go:374-375`), `GetList` ranges at it
//!   (`etcd3/store.go:781-786`), and the list is stamped with it
//!   (`UpdateList(..., withRev, ...)`, `:898`). A revision the store has
//!   compacted is 410 `The resourceVersion for the provided list is too old.`
//!   (`etcd3/errors.go:53,68-72`). See [`list_items`] and
//!   [`list_resource_version`].

use kubernetes_rs_apiserver_registry::generic::{last_key_read, page_by_key};
use kubernetes_rs_apiserver_registry::rest::Object;
use kubernetes_rs_common::feature_gates::{enabled, Feature};
use std::collections::HashMap;

use kubernetes_rs_common::{Error, Result};
use kubernetes_rs_storage::Storage;
use kubernetes_rs_validation_base::field::{Error as FieldError, Path};

/// `ValidateListOptions` (apimachinery
/// `pkg/apis/meta/internalversion/validation/validation.go:28-76`) over the
/// query parameters `ListOptions` decodes. `isWatchListFeatureEnabled` is the
/// `WatchList` gate (get.go:199-200). With it on, `SetListOptionsDefaults`
/// (defaults.go:25-38) is applied first: a legacy watch (rv "" or "0") defaults to sendInitialEvents=true
/// with resourceVersionMatch=NotOlderThan.
pub fn validate_list_options(params: &HashMap<String, String>) -> Vec<FieldError> {
    let get = |k: &str| params.get(k).map(String::as_str).unwrap_or("");
    // `Convert_Slice_string_To_bool` (apimachinery runtime/conversion.go:79-95),
    // the conversion ListOptions applies to watch and sendInitialEvents: only
    // "0" and "false" (any case) are false; "" and "garbage" are true.
    let flag = kubernetes_rs_common::query::k8s_query_bool;
    let watch = params.get("watch").is_some_and(|v| flag(v));
    let rv = get("resourceVersion");
    let mut matched = get("resourceVersionMatch");
    let mut send_initial = params.get("sendInitialEvents").map(|v| flag(v));
    let cont = get("continue");

    let watch_list = enabled(Feature::WatchList);
    // SetListOptionsDefaults.
    if watch_list
        && send_initial.is_none()
        && matched.is_empty()
        && watch
        && (rv.is_empty() || rv == "0")
    {
        send_initial = Some(true);
        matched = "NotOlderThan";
    }

    let rvm = || Path::new("resourceVersionMatch");
    let mut errs = Vec::new();
    if watch {
        // validateWatchOptions (validation.go:53-76).
        if send_initial.is_some() && matched != "NotOlderThan" {
            errs.push(FieldError::forbidden(
                &rvm(),
                "sendInitialEvents requires setting resourceVersionMatch to NotOlderThan",
            ));
        }
        if send_initial.is_some() && !watch_list {
            errs.push(FieldError::forbidden(
                &Path::new("sendInitialEvents"),
                "sendInitialEvents is forbidden for watch unless the WatchList feature gate is enabled",
            ));
        }
        if !matched.is_empty() {
            if send_initial.is_none() {
                errs.push(FieldError::forbidden(
                    &rvm(),
                    "resourceVersionMatch is forbidden for watch unless sendInitialEvents is provided",
                ));
            }
            if matched != "NotOlderThan" {
                errs.push(FieldError::not_supported(
                    &rvm(),
                    matched.to_string(),
                    &["NotOlderThan"],
                ));
            }
            if !cont.is_empty() {
                errs.push(FieldError::forbidden(
                    &rvm(),
                    "resourceVersionMatch is forbidden when continue is provided",
                ));
            }
        }
        return errs;
    }
    if !matched.is_empty() {
        if rv.is_empty() {
            errs.push(FieldError::forbidden(
                &rvm(),
                "resourceVersionMatch is forbidden unless resourceVersion is provided",
            ));
        }
        if !cont.is_empty() {
            errs.push(FieldError::forbidden(
                &rvm(),
                "resourceVersionMatch is forbidden when continue is provided",
            ));
        }
        if matched != "Exact" && matched != "NotOlderThan" {
            errs.push(FieldError::not_supported(
                &rvm(),
                matched.to_string(),
                &["Exact", "NotOlderThan", ""],
            ));
        }
        if matched == "Exact" && rv == "0" {
            errs.push(FieldError::forbidden(
                &rvm(),
                "resourceVersionMatch \"exact\" is forbidden for resourceVersion \"0\"",
            ));
        }
    }
    if send_initial.is_some() {
        errs.push(FieldError::forbidden(
            &Path::new("sendInitialEvents"),
            "sendInitialEvents is forbidden for list",
        ));
    }
    errs
}

/// The decoded `continue` token of a list, refused as
/// `storage.ValidateListOptions` (storage/interfaces.go:346-360) refuses it.
fn continue_token(
    params: &HashMap<String, String>,
) -> Result<Option<kubernetes_rs_storage::ContinueToken>> {
    let Some(token) = params.get("continue").filter(|c| !c.is_empty()) else {
        return Ok(None);
    };
    let decoded = kubernetes_rs_storage::decode_default_token(token).map_err(|e| {
        let detail = match e {
            Error::InvalidResource(detail) => detail,
            other => other.to_string(),
        };
        Error::BadRequest(format!("invalid continue token: {detail}"))
    })?;
    if params
        .get("resourceVersion")
        .is_some_and(|rv| !rv.is_empty() && rv != "0")
    {
        return Err(Error::BadRequest(
            "specifying resource version is not allowed when using continue".to_string(),
        ));
    }
    Ok(Some(decoded))
}

/// The `continue` and `remainingItemCount` of one page's list metadata.
#[derive(Debug, Default)]
pub struct ListPage {
    pub continue_token: Option<String>,
    pub remaining_item_count: Option<i64>,
}

impl ListPage {
    pub fn apply(self, metadata: &mut kubernetes_rs_common::types::ListMeta) {
        metadata.continue_token = self.continue_token;
        metadata.remaining_item_count = self.remaining_item_count;
    }
}

/// Cut `items`, the matches of the request's selectors among what
/// [`list_items`] read, to the page `limit` and `continue` ask for, as
/// `GetList` does (etcd3/store.go:760-898). The token pins the revision the
/// first page was read at.
pub fn paginate_list<T: Object>(
    items: &mut Vec<T>,
    params: &HashMap<String, String>,
) -> Result<ListPage> {
    let revision = exact_list_revision(params)
        .or_else(recorded_list_snapshot)
        .unwrap_or(kubernetes_rs_storage::INCONSISTENT_CONTINUE_RV);
    let last_read = LIST_LAST_KEY
        .try_with(|c| c.borrow().clone())
        .ok()
        .flatten();
    let page = page_by_key(
        std::mem::take(items),
        params,
        revision,
        last_read.as_deref(),
    )?;
    *items = page.items;
    Ok(ListPage {
        continue_token: page.continue_token,
        remaining_item_count: page.remaining_item_count,
    })
}

/// Validate the list options, then wait for the storage to reach the
/// requested `resourceVersion`. Call after authorization and before reading
/// the collection.
pub async fn prepare_list<S: Storage + ?Sized>(
    storage: &S,
    params: &HashMap<String, String>,
) -> Result<()> {
    let errs = validate_list_options(params);
    if !errs.is_empty() {
        // `NewInvalid(meta.k8s.io ListOptions, "", errs)`.
        return Err(Error::new_invalid("meta.k8s.io", "ListOptions", "", errs));
    }
    // A continue token carries its own snapshot revision; the floor applies to
    // the first page only (ValidateListOptions forbids the match with it).
    if continue_token(params)?.is_some() {
        return Ok(());
    }
    let rv = params
        .get("resourceVersion")
        .map(String::as_str)
        .unwrap_or("");
    // `storage.ValidateListOptions` (storage/interfaces.go:366-369), run first
    // by `CacheDelegator.GetList` (cacher/delegator.go:179-182): an
    // unparseable version is `apierrors.NewBadRequest(fmt.Sprintf("invalid
    // resource version: %v", err))`, `err` being the `InvalidError` whose text
    // is the aggregate of its errors.
    if let Err(errs) = crate::registry::generic::store::parse_resource_version_str(rv) {
        return Err(Error::BadRequest(format!(
            "invalid resource version: {}",
            Error::aggregate_message(&errs)
        )));
    }
    crate::registry::generic::store::wait_until_resource_version(storage, rv).await
}

/// The revision a list pins to: `Some(rv)` for `resourceVersionMatch=Exact`
/// (`ValidateListOptions`, `storage/interfaces.go:374-375`), `None` for every
/// other combination (a floor, or a live read). Call after [`prepare_list`] has
/// validated the options.
pub fn exact_list_revision(params: &HashMap<String, String>) -> Option<i64> {
    if params.get("resourceVersionMatch").map(String::as_str) != Some("Exact") {
        return None;
    }
    params
        .get("resourceVersion")
        .and_then(|rv| rv.parse::<i64>().ok())
        .filter(|rv| *rv > 0)
}

tokio::task_local! {
    /// The store revision the current request's last LIST was read at
    /// ([`list_items`]) and that [`list_resource_version`] stamps.
    static LIST_SNAPSHOT_REV: std::cell::Cell<Option<i64>>;
    /// The [`last_key_read`] of that LIST, for [`paginate_list`]: it sees
    /// only the objects the selectors left.
    static LIST_LAST_KEY: std::cell::RefCell<Option<String>>;
}

/// Scope one request's list snapshot. Every handler pairs `list_items` with a
/// later `list_resource_version`; this carries the revision from the first to
/// the second so both describe one read (installed per request by
/// [`list_snapshot_middleware`]).
pub async fn with_list_snapshot<F: std::future::Future>(fut: F) -> F::Output {
    LIST_LAST_KEY
        .scope(
            std::cell::RefCell::new(None),
            LIST_SNAPSHOT_REV.scope(std::cell::Cell::new(None), fut),
        )
        .await
}

/// Axum layer wrapping each request in [`with_list_snapshot`].
pub async fn list_snapshot_middleware(
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    with_list_snapshot(next.run(req)).await
}

fn record_list_snapshot(rev: Option<i64>) {
    let _ = LIST_SNAPSHOT_REV.try_with(|c| c.set(rev));
}

fn recorded_list_snapshot() -> Option<i64> {
    LIST_SNAPSHOT_REV.try_with(|c| c.get()).ok().flatten()
}

/// Read the collection under `prefix` for a list request: as of the pinned
/// revision for `resourceVersionMatch=Exact` (etcd `WithRev`), otherwise as of
/// a revision read first.
///
/// Upstream's `GetList` takes the list and its `ResourceVersion` from one etcd
/// range response (`etcd3/store.go`: `getResp.Header.Revision` ->
/// `UpdateList(listObj, uint64(withRev), ...)`), so a write cannot land between
/// "the items" and "the RV". Reading the revision first and listing at it
/// (as `watch::watch_snapshot` does) gives the same property here; the
/// revision is remembered for [`list_resource_version`]. A backend that cannot
/// read at a revision falls back to a live list and the old behaviour.
pub async fn list_items<T, S>(
    storage: &S,
    prefix: &str,
    params: &HashMap<String, String>,
) -> Result<Vec<T>>
where
    T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync,
    S: Storage + ?Sized,
{
    let items = read_items(storage, prefix, params).await?;
    let last_read = last_key_read(&items, params);
    let _ = LIST_LAST_KEY.try_with(|c| c.replace(last_read));
    Ok(items)
}

async fn read_items<T, S>(
    storage: &S,
    prefix: &str,
    params: &HashMap<String, String>,
) -> Result<Vec<T>>
where
    T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync,
    S: Storage + ?Sized,
{
    // A later page is read at the first page's revision; a token of revision
    // -1 (`handleCompactedErrorForPaging`) reads the latest.
    if let Some(token) = continue_token(params)? {
        if let Some(rv) = token.compacted_at.filter(|rv| *rv > 0) {
            if storage
                .is_revision_compacted_of(prefix, rv)
                .await
                .unwrap_or(false)
            {
                return Err(kubernetes_rs_storage::compacted_continue_error(
                    &token.start_key,
                    rv,
                ));
            }
            // The revision can be compacted between the check above and this
            // read. Upstream classifies the range read's own error
            // (`GetList` -> `interpretListError`, etcd3/store.go and
            // etcd3/errors.go), so answer the same resumable 410.
            let items = storage.list_at_revision(prefix, rv).await.map_err(|e| {
                if kubernetes_rs_storage::is_compaction_error(&e) {
                    kubernetes_rs_storage::compacted_continue_error(&token.start_key, rv)
                } else {
                    e
                }
            })?;
            record_list_snapshot(Some(rv));
            return Ok(items);
        }
    }
    if let Some(rv) = exact_list_revision(params) {
        record_list_snapshot(None);
        return storage.list_at_revision(prefix, rv).await.map_err(|e| {
            // `interpretListError` without a continue token:
            // `NewResourceExpired(expired)` (etcd3/errors.go).
            if kubernetes_rs_storage::is_compaction_error(&e) {
                Error::Status(Box::new(kubernetes_rs_common::types::Status::failure(
                    "The resourceVersion for the provided list is too old.",
                    "Expired",
                    410,
                )))
            } else {
                e
            }
        });
    }
    if let Some(rev) = crate::list_revision::list_snapshot_revision(storage, prefix).await {
        if let Ok(items) = storage.list_at_revision(prefix, rev).await {
            record_list_snapshot(Some(rev));
            return Ok(items);
        }
    }
    record_list_snapshot(None);
    storage.list(prefix).await
}

/// The list's `metadata.resourceVersion`: the pinned revision for an Exact
/// list (`UpdateList(listObj, withRev, ...)`, `etcd3/store.go:898`), the
/// revision [`list_items`] read at when one was recorded for this request,
/// otherwise [`crate::list_revision::list_collection_resource_version`].
pub async fn list_resource_version<T: serde::Serialize>(
    storage: &kubernetes_rs_storage::StorageBackend,
    params: &HashMap<String, String>,
    items: &[T],
) -> String {
    if let Some(rv) = exact_list_revision(params) {
        return rv.to_string();
    }
    if let Some(rev) = recorded_list_snapshot() {
        // Never below an item returned (a backend whose `list_at_revision`
        // is a live read can hand back newer items; see #1824).
        return crate::list_revision::collection_resource_version(
            Some(rev),
            &crate::list_revision::list_resource_version(items),
        );
    }
    crate::list_revision::list_collection_resource_version(storage, items).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use kubernetes_rs_storage::{MemoryStorage, Storage};

    /// A store whose revision 1 can no longer be read although
    /// `is_revision_compacted` still says it can: what a compaction between
    /// that check and the pinned read looks like.
    async fn compacted_after_the_check() -> MemoryStorage {
        let storage = MemoryStorage::with_history_capacity(1);
        for name in ["a", "b", "c"] {
            storage
                .create(
                    &format!("/registry/things/{name}"),
                    &serde_json::json!({"metadata": {"name": name}}),
                )
                .await
                .unwrap();
        }
        assert!(!storage.is_revision_compacted(1).await.unwrap());
        storage
    }

    async fn list_error(params: &[(&str, &str)]) -> Error {
        let storage = compacted_after_the_check().await;
        let params: HashMap<String, String> = params
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        list_items::<serde_json::Value, _>(&storage, "/registry/things/", &params)
            .await
            .unwrap_err()
    }

    /// `handleCompactedErrorForPaging` (etcd3/errors.go).
    #[tokio::test]
    async fn compaction_during_a_continued_read_is_the_resumable_410() {
        let token = kubernetes_rs_storage::encode_default_token("a\0", 1);
        let err = list_error(&[("continue", &token)]).await;
        let Error::GoneWithContinue { continue_token, .. } = err else {
            panic!("{err:?}");
        };
        let next = kubernetes_rs_storage::decode_default_token(&continue_token).unwrap();
        assert_eq!(next.start_key, "a\0");
        assert_eq!(
            next.compacted_at,
            Some(kubernetes_rs_storage::INCONSISTENT_CONTINUE_RV)
        );
    }

    /// `interpretListError` without paging (etcd3/errors.go).
    #[tokio::test]
    async fn compaction_of_an_exact_read_is_expired() {
        let err = list_error(&[("resourceVersion", "1"), ("resourceVersionMatch", "Exact")]).await;
        assert_eq!(
            (err.status_code(), err.reason()),
            (410, "Expired"),
            "{err:?}"
        );
    }

    fn opts(q: &[(&str, &str)]) -> Vec<FieldError> {
        let m: HashMap<String, String> = q
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        validate_list_options(&m)
    }

    /// Any value but "0"/"false" is a watch, so watch validation applies.
    #[test]
    fn watch_is_parsed_like_convert_slice_string_to_bool() {
        for w in ["", "garbage", "1", "t", "yes", "true"] {
            assert!(
                !opts(&[
                    ("watch", w),
                    ("resourceVersion", "1"),
                    ("resourceVersionMatch", "Exact")
                ])
                .is_empty(),
                "watch={w:?} must be validated as a watch"
            );
        }
    }

    /// "0" and "false" (any case) are a list: Exact with a version is valid.
    #[test]
    fn watch_false_spellings_are_a_list() {
        for w in ["0", "false", "FALSE", "False"] {
            assert!(
                opts(&[
                    ("watch", w),
                    ("resourceVersion", "1"),
                    ("resourceVersionMatch", "Exact")
                ])
                .is_empty(),
                "watch={w:?} must be validated as a list"
            );
        }
        // List validation: sendInitialEvents is forbidden.
        assert!(!opts(&[("watch", "FALSE"), ("sendInitialEvents", "true")]).is_empty());
    }
}

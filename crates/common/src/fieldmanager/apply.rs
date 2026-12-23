//! The field manager's Apply path (#2736).
//!
//! Port of:
//!
//! - `sigs.k8s.io/structured-merge-diff/v6/merge/update.go` -- `Updater.Apply`
//!   (:209-254), `Updater.prune` (:256-282), `addBackOwnedItemsForVersion`
//!   (:313-337), `addBackDanglingItems` (:345-372) and the conflict half of
//!   `Updater.update` (:73-164, shared with the Update path).
//! - `internal/structuredmerge.go` -- `structuredMergeManager.Apply`
//!   (:107-176).
//! - `internal/managedfieldsupdater.go` -- `Apply` (:78-92): the entry is
//!   timestamped only when the object changed.
//! - `internal/buildmanagerinfo.go` -- `Apply` (:55-61) builds the `Apply`
//!   identifier; `internal/stripmeta.go` -- `Apply` (:66-74) strips the
//!   meta fields from the applier's entry; `internal/skipnonapplied.go` --
//!   `Apply` (:76-92) gives an object with no managers a `before-first-apply`
//!   Update entry; `internal/conflict.go` -- `NewConflictError`.
//!
//! DEVIATIONS, deliberate: (1) the sets come from the kind's schema where the
//! caller supplies one (#2734), else [`fieldset`]'s name-driven walker; (2) the
//! per-manager `versionConverter` is [`super::versionconverter`] when the
//! caller supplies a converter, the identity otherwise (#2736 part 1);
//! (3) for a kind with no converter `prune` is the net effect of `prune` +
//! `addBackOwnedItems` + `addBackDanglingItems` -- the fields the applier
//! owned last time, and no one owns now, are removed -- rather than three
//! passes over typed values; with a converter it is
//! [`FieldManager::prune_versioned`] (no `addBackDanglingItems`);
//! (4) `reconcileManagedFieldsWithSchemaChanges` needs the schema and is
//! skipped; (5) the live object's `managedFields` that do not decode (written
//! by the former engine) are treated as absent instead of failing the apply.

use std::collections::BTreeMap;

use chrono::{DateTime, SecondsFormat, SubsecRound, Utc};
use serde_json::{Map, Value};

use super::fieldset::{field_kind, key_value, typed_key_value, values_equal, FieldKind, Set};
use super::schema::{ListKind, Type};
use super::versionconverter::UpdateFailure;
use super::{
    build_manager_identifier, remove_managed_fields, strip_set, FieldManager, Managed,
    ManagerIdentity, VersionedSet, OPERATION_APPLY, OPERATION_UPDATE,
};
use crate::authz::reasons::quoted;
use crate::types::StatusCause;

/// `skipNonAppliedManager.beforeApplyManagerName` (skipnonapplied.go:47).
const BEFORE_FIRST_APPLY: &str = "before-first-apply";

/// The system-owned metadata is the live object's, whatever the applied
/// configuration says (the registry strategy's `PrepareForUpdate` /
/// `BeforeCreate` own these on a real server). Shared by the api-server's
/// apply and the direct storage backends' apply (#3292).
pub fn retain_live_system_metadata(applied: &mut Value, live: Option<&Value>) {
    if let (Some(meta), Some(live)) = (
        applied.get_mut("metadata").and_then(Value::as_object_mut),
        live.and_then(|c| c.get("metadata"))
            .and_then(Value::as_object),
    ) {
        for key in [
            "uid",
            "resourceVersion",
            "generation",
            "creationTimestamp",
            "deletionTimestamp",
            "deletionGracePeriodSeconds",
        ] {
            match live.get(key) {
                Some(v) => {
                    meta.insert(key.to_string(), v.clone());
                }
                None => {
                    meta.remove(key);
                }
            }
        }
    }
}

/// `GroupVersionKind.String()` of an `apiVersion` and `kind`
/// (apimachinery schema/group_version.go): `group/version, Kind=kind`.
fn gvk_string(api_version: &str, kind: &str) -> String {
    let (group, version) = api_version.split_once('/').unwrap_or(("", api_version));
    format!("{group}/{version}, Kind={kind}")
}

/// `objectGVKNN` (structuredmerge.go:79-88): `namespace/name; gvk`.
fn object_gvknn(obj: &Value) -> String {
    let field = |k: &str| {
        obj.pointer(&format!("/metadata/{k}"))
            .and_then(Value::as_str)
            .unwrap_or_default()
    };
    format!(
        "{}/{}; {}",
        field("namespace"),
        field("name"),
        gvk_string(
            obj.get("apiVersion")
                .and_then(Value::as_str)
                .unwrap_or_default(),
            obj.get("kind").and_then(Value::as_str).unwrap_or_default(),
        )
    )
}

/// One `merge.Conflict`: a path owned by another manager.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApplyConflict {
    /// The owner's manager name.
    pub manager: String,
    /// The owner's identifier (`BuildManagerIdentifier`), `Conflict.Manager`.
    pub identity: String,
    /// The owner as `printManager` renders it.
    pub printed: String,
    /// `Path.String()`, e.g. `.spec.holderIdentity`.
    pub path: String,
}

impl ApplyConflict {
    /// A conflict on `path` with the manager `identity`, last written at
    /// `time`.
    pub fn new(identity: &str, time: Option<DateTime<Utc>>, path: String) -> Self {
        let owner: ManagerIdentity = serde_json::from_str(identity).unwrap_or_default();
        Self {
            printed: print_manager(identity, time),
            manager: owner.manager,
            identity: identity.to_string(),
            path,
        }
    }
}

/// `printManager` (apimachinery/pkg/util/managedfields/internal/conflict.go).
fn print_manager(identity: &str, time: Option<DateTime<Utc>>) -> String {
    let Ok(entry) = serde_json::from_str::<ManagerIdentity>(identity) else {
        return quoted(identity);
    };
    let mut out = quoted(&entry.manager);
    if !entry.subresource.is_empty() {
        out = format!("{out} with subresource {}", quoted(&entry.subresource));
    }
    if entry.operation != OPERATION_UPDATE {
        return out;
    }
    match time {
        None => format!("{out} using {}", entry.api_version),
        Some(time) => format!(
            "{out} using {} at {}",
            entry.api_version,
            time.to_rfc3339_opts(SecondsFormat::Secs, true)
        ),
    }
}

/// `NewConflictError` with `getConflictMessage` (conflict.go): one
/// `FieldManagerConflict` cause per conflict, and a message naming the one
/// conflict or grouping them by manager identifier.
pub fn new_conflict_error(conflicts: &[ApplyConflict]) -> crate::Error {
    let causes = conflicts
        .iter()
        .map(|c| StatusCause {
            reason: Some("FieldManagerConflict".to_string()),
            message: Some(format!("conflict with {}", c.printed)),
            field: Some(c.path.clone()),
        })
        .collect();
    let message = match conflicts {
        [c] => format!(
            "Apply failed with 1 conflict: conflict with {}: {}",
            c.printed, c.path
        ),
        _ => {
            let mut by_manager: BTreeMap<&str, Vec<&ApplyConflict>> = BTreeMap::new();
            for c in conflicts {
                by_manager.entry(&c.identity).or_default().push(c);
            }
            let mut lines = vec![];
            for owned in by_manager.values() {
                lines.push(format!("conflicts with {}:", owned[0].printed));
                lines.extend(owned.iter().map(|c| format!("- {}", c.path)));
            }
            format!(
                "Apply failed with {} conflicts: {}",
                conflicts.len(),
                lines.join("\n")
            )
        }
    };
    crate::api_errors::new_apply_conflict(causes, &message)
}

impl FieldManager {
    /// `FieldManager.Apply` (fieldmanager.go:183-209) over JSON. `live` is
    /// `None` when the apply creates the object; `config` is the applied
    /// configuration. Returns the merged object with its new `managedFields`,
    /// or the conflicts when `force` is false.
    ///
    /// Layered as `NewDefaultFieldManager` does (fieldmanager.go:46-61): the
    /// last-applied updater (lastappliedupdater.go) wraps the last-applied
    /// manager (lastappliedmanager.go) wraps the rest, see
    /// [`super::lastapplied`].
    pub fn apply_value(
        &self,
        live: Option<&Value>,
        config: &Value,
        manager: &str,
        force: bool,
    ) -> Result<Value, UpdateFailure> {
        // versionCheckManager.Apply (versioncheck.go:46-52): the outermost
        // manager of `NewDefaultFieldManager`.
        if let Some((api_version, kind)) = &self.gvk {
            let applied_version = config
                .get("apiVersion")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let applied_kind = config
                .get("kind")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if applied_version != api_version || applied_kind != kind {
                return Err(UpdateFailure::BadRequest(format!(
                    "invalid object type: {}",
                    gvk_string(applied_version, applied_kind)
                )));
            }
        }
        let result = self.apply_value_last_applied(live, config, manager, force)?;
        Ok(super::lastapplied::last_applied_updater_apply(
            result, config, manager,
        ))
    }

    /// `FieldManager.Apply` below the last-applied manager.
    pub(super) fn apply_value_inner(
        &self,
        live: Option<&Value>,
        config: &Value,
        manager: &str,
        force: bool,
    ) -> Result<Value, UpdateFailure> {
        // structuredMergeManager.Apply (structuredmerge.go:111-113).
        if config
            .pointer("/metadata/managedFields")
            .is_some_and(|m| !m.is_null())
        {
            return Err(UpdateFailure::BadRequest(
                "metadata.managedFields must be nil".to_string(),
            ));
        }
        let mut live_json = live.cloned().unwrap_or_else(|| Value::Object(Map::new()));
        let managed = live
            .and_then(|l| l.pointer("/metadata/managedFields"))
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .and_then(|e: Vec<_>| Managed::decode(&e).ok())
            .unwrap_or_default();
        remove_managed_fields(&mut live_json);
        // structuredMergeManager.Apply (structuredmerge.go:123-126): the live
        // object is converted to the version being applied.
        if live.is_some() && self.converter.is_some() {
            live_json = self
                .convert_to(&live_json, &self.api_version)
                .map_err(|e| {
                    UpdateFailure::Convert(format!(
                        "failed to convert live object to proper version: {e}"
                    ))
                })?;
        }
        // `ObjectToTyped(patchObj)` (structuredmerge.go:133-136): the applied
        // configuration must fit the kind's schema, duplicates not allowed.
        if let Some(schema) = &self.schema {
            if let Some(errs) = super::validate::validate(config, schema) {
                return Err(UpdateFailure::Convert(format!(
                    "failed to create typed patch object ({}): {errs}",
                    object_gvknn(config)
                )));
            }
        }
        let mut config = config.clone();
        remove_managed_fields(&mut config);

        let (mut object, managed) =
            self.apply_managed(&live_json, live.is_some(), &config, managed, manager, force)?;
        if let Some(meta) = object.as_object_mut().and_then(|o| {
            o.entry("metadata")
                .or_insert_with(|| Value::Object(Map::new()))
                .as_object_mut()
        }) {
            match managed.encode() {
                Some(entries) => {
                    meta.insert(
                        "managedFields".to_string(),
                        serde_json::to_value(entries).unwrap_or(Value::Null),
                    );
                }
                None => {
                    meta.remove("managedFields");
                }
            }
        }
        Ok(object)
    }

    /// The managers below `FieldManager.Apply`, outermost first.
    fn apply_managed(
        &self,
        live: &Value,
        live_exists: bool,
        config: &Value,
        mut managed: Managed,
        manager: &str,
        force: bool,
    ) -> Result<(Value, Managed), UpdateFailure> {
        // skipNonAppliedManager.Apply: an object with no managers first gets
        // an Update entry for the fields it already has.
        if managed.fields.is_empty() && live_exists {
            managed = self
                .update_managed(
                    &Value::Object(Map::new()),
                    live,
                    managed,
                    BEFORE_FIRST_APPLY,
                    true,
                )
                .map_err(UpdateFailure::Convert)?;
        }

        // buildManagerInfoManager.Apply.
        let manager_name = if manager.is_empty() {
            "unknown"
        } else {
            manager
        };
        let id = build_manager_identifier(
            manager_name,
            OPERATION_APPLY,
            &self.api_version,
            &self.subresource,
        );

        // Updater.Apply (update.go:209-254).
        let mut merged = self.merge(live, config).map_err(UpdateFailure::Convert)?;
        let last = managed
            .fields
            .get(&id)
            .map(|vs| (vs.set.clone(), vs.api_version.clone()));
        let mut set = self.fields_of(config).to_field_set();
        if let Some(reset) = self.reset_filter() {
            set = reset.filter(&set);
        }
        managed.fields.insert(
            id.clone(),
            VersionedSet {
                set,
                api_version: self.api_version.clone(),
                applied: true,
            },
        );
        if let Some((last, last_version)) = last.filter(|(s, _)| !s.is_empty()) {
            if self.converter.is_some() {
                merged = self.prune_versioned(&merged, &managed, &last, &last_version)?;
            } else {
                // prune: what the applier owned last time, and no manager
                // owns now (its own new set included), goes.
                let mut owned = Set::new();
                for vs in managed.fields.values() {
                    owned = owned.union(&vs.set);
                }
                for path in last.difference(&owned).members() {
                    remove_path(&mut merged, &path);
                }
            }
        }

        // Updater.update (update.go:73-164), conflict half.
        self.update_versions(live, &merged, &mut managed, Some(&id), force)?;

        // stripMetaManager.Apply.
        if let Some(vs) = managed.fields.get_mut(&id) {
            vs.set = vs.set.difference(&strip_set());
        }
        if managed.fields.get(&id).is_some_and(|vs| vs.set.is_empty()) {
            managed.fields.remove(&id);
        }

        // managedFieldsUpdater.Apply: the time moves only when the object
        // changed (`newObject == nil` on a no-op, update.go:246-248, by
        // `value.Equals`: `1` and `1.0` are the same number).
        if !super::fieldset::values_equal(&merged, live) {
            managed.times.insert(id, Some(Utc::now().trunc_subsecs(0)));
            Ok((merged, managed))
        } else {
            Ok((live.clone(), managed))
        }
    }
}

impl FieldManager {
    /// `TypedValue.Merge` over the kind's schema, or the name table without one.
    pub(crate) fn merge(&self, live: &Value, config: &Value) -> Result<Value, String> {
        match &self.schema {
            Some(t) => merge_typed(live, config, t),
            None => merge_values(live, config, ""),
        }
    }
}

/// The merge of two values of one field: typed when the schema has a type for
/// it, by name otherwise.
fn merge_field(
    live: &Value,
    config: &Value,
    name: &str,
    ty: Option<&Type>,
) -> Result<Value, String> {
    match ty {
        None | Some(Type::Legacy) => merge_values(live, config, name),
        Some(t) => merge_typed(live, config, t),
    }
}

/// `TypedValue.Merge` (typed/merge.go) driven by the schema: structs and
/// granular maps merge field by field, `x-kubernetes-list-type: map` lists by
/// item key, sets by union; scalars, atomic structs and atomic lists are
/// replaced by the config.
///
/// An error only where upstream does not terminate (see [`merge_keyed`]).
pub fn merge_typed(live: &Value, config: &Value, ty: &Type) -> Result<Value, String> {
    Ok(match (live, config, ty) {
        (Value::Object(_), Value::Object(_), Type::Struct(s)) if s.atomic => config.clone(),
        (Value::Object(_), Value::Object(_), Type::Map { atomic: true, .. }) => config.clone(),
        (
            Value::Object(l),
            Value::Object(c),
            Type::Struct(_) | Type::Map { .. } | Type::Deduced,
        ) => {
            let mut out = l.clone();
            for (k, cv) in c {
                if cv.is_null() {
                    out.remove(k);
                    continue;
                }
                let merged = match l.get(k) {
                    Some(lv) => merge_field(lv, cv, k, ty.field(k))?,
                    None => cv.clone(),
                };
                out.insert(k.clone(), merged);
            }
            Value::Object(out)
        }
        (Value::Array(l), Value::Array(c), Type::List { elem, kind }) => match kind {
            ListKind::Map(keys) => merge_keyed(
                l,
                c,
                |i| typed_key_value(keys, i),
                |a, b| merge_typed(a, b, elem),
            )?
            .unwrap_or_else(|| config.clone()),
            ListKind::Set if c.iter().chain(l).all(|i| !i.is_object() && !i.is_array()) => {
                union_scalars(l, c)?
            }
            _ => config.clone(),
        },
        // Legacy: no schema for this node.
        (_, _, Type::Legacy) => merge_values(live, config, "")?,
        _ => config.clone(),
    })
}

/// A `x-kubernetes-list-type: set` list: a set item's path element is its
/// value (`v:`), so the merge is `visitListItems` over those (typed/merge.go
/// :196-296), whose order follows the applied list for the shared items
/// (merge/set_test.go "apply_twice_reorder", "apply_update_apply_reorder").
/// A duplicated applied item is an error upstream: the config replaces the list.
fn union_scalars(l: &[Value], c: &[Value]) -> Result<Value, String> {
    Ok(
        merge_keyed(l, c, |i| Some(i.clone()), |_, applied| Ok(applied.clone()))?
            .unwrap_or_else(|| Value::Array(c.to_vec())),
    )
}

/// Merge two associative lists by item identity: `mergingWalker.visitListItems`
/// (structured-merge-diff typed/merge.go:196-296, v6). The merged list keeps the
/// live order for items the live list has alone, and follows the applied order
/// for the items both lists share (`sharedOrder` / `nextShared`), so an apply
/// that lists `[c2, c1]` reorders a live `[c1, c2]`
/// (merge/multiple_appliers_test.go "reorder", "apply order").
///
/// `key` is the identity of an item (its `PathElement`: the key fields of a map
/// item, the value of a set item). Identities are compared as
/// `PathElement.Equals` does, by `value.Equals` ([`IdentityMap`]), so `1` and
/// `1.0` are one item and so are the int `9007199254740993` and the float
/// `9007199254740992.0`, while the ints `...992` and `...993` are two.
///
/// `None` when an item has no identity or the applied list has a duplicate
/// (`indexListPathElements`, merge.go:298-326: an error, and the caller
/// replaces the list); a live list with duplicates is allowed: a duplicate is
/// merged as an absent live item (smd_test.go: "apply configuration modify
/// existing env variable").
fn merge_keyed(
    l: &[Value],
    c: &[Value],
    key: impl Fn(&Value) -> Option<Value>,
    merge_item: impl Fn(&Value, &Value) -> Result<Value, String>,
) -> Result<Option<Value>, String> {
    use super::fieldset::{values_equal, IdentityMap};
    let Some(lk) = l.iter().map(&key).collect::<Option<Vec<Value>>>() else {
        return Ok(None);
    };
    let Some(ck) = c.iter().map(&key).collect::<Option<Vec<Value>>>() else {
        return Ok(None);
    };
    // observedRHS: a duplicate is an error.
    let mut observed_r: IdentityMap<()> = IdentityMap::new();
    for k in &ck {
        if observed_r.contains(k) {
            return Ok(None);
        }
        observed_r.insert(k.clone(), ());
    }
    // observedLHS: the first item of an identity, `None` once it is duplicated.
    let mut observed_l: IdentityMap<Option<usize>> = IdentityMap::new();
    for (i, k) in lk.iter().enumerate() {
        match observed_l.get(k) {
            Some(_) => observed_l.insert(k.clone(), None),
            None => observed_l.insert(k.clone(), Some(i)),
        }
    }
    // sharedOrder: the applied items the live list has, in applied order.
    let mut shared_order = (0..ck.len())
        .filter(|&i| observed_l.contains(&ck[i]))
        .collect::<Vec<_>>()
        .into_iter();
    let mut next_shared: Option<usize> = shared_order.next();

    let mut out: Vec<Value> = Vec::with_capacity(l.len().max(c.len()));
    let mut merged_rhs: IdentityMap<()> = IdentityMap::new();
    let (l_len, r_len) = (lk.len(), ck.len());
    // mergeListItem(pe, lChild, rChild): a missing or duplicated live item
    // merges as absent.
    let merge_with = |ri: usize| match observed_l.get(&ck[ri]) {
        Some(Some(i)) => merge_item(&l[*i], &c[ri]),
        _ => Ok(c[ri].clone()),
    };
    let (mut li, mut ri) = (0, 0);
    let mut last = (usize::MAX, usize::MAX, usize::MAX);
    while li < l_len || ri < r_len {
        // The one intentional safety deviation from upstream: with
        // identities whose equality is not transitive (ints and floats above
        // 2^53) the loop of `visitListItems` can stop advancing (a live item
        // that observedRHS "has" but mergedRHS never records), which loops
        // forever in Go (no timeout, panic or fallback). No progress in a
        // round is reported as an internal error (a 500, never a silent
        // replacement of the list).
        if (li, ri, out.len()) == last {
            return Err(
                "internal error: merging the applied list made no progress: its item \
                 identities are numbers above 2^53 whose equality is not transitive \
                 (an int equal to a float but not to another int)"
                    .to_string(),
            );
        }
        last = (li, ri, out.len());
        if li < l_len && ri < r_len {
            if values_equal(&lk[li], &ck[ri]) {
                merged_rhs.insert(lk[li].clone(), ());
                out.push(merge_with(ri)?);
                li += 1;
                ri += 1;
                next_shared = shared_order.next();
                continue;
            }
            if observed_r.contains(&lk[li])
                && next_shared.is_some_and(|n| !values_equal(&ck[n], &lk[li]))
            {
                // A shared item, but not the one wanted in this round.
                li += 1;
                continue;
            }
        }
        if li < l_len {
            if !observed_r.contains(&lk[li]) {
                out.push(l[li].clone());
                li += 1;
                continue;
            } else if merged_rhs.contains(&lk[li]) {
                // Already merged with the applied item.
                li += 1;
            }
        }
        if ri < r_len {
            merged_rhs.insert(ck[ri].clone(), ());
            out.push(merge_with(ri)?);
            if next_shared.is_some_and(|n| values_equal(&ck[n], &ck[ri])) {
                next_shared = shared_order.next();
            }
            ri += 1;
        }
    }
    Ok(Some(Value::Array(out)))
}

/// `TypedValue.Merge` (typed/merge.go): maps merge key by key, associative
/// lists by item key, sets by union; scalars and atomic lists are replaced by
/// the config. Name-driven: the shapes come from [`field_kind`].
pub fn merge_values(live: &Value, config: &Value, name: &str) -> Result<Value, String> {
    Ok(match (live, config) {
        (Value::Object(_), Value::Object(_)) if field_kind(name) == FieldKind::Atomic => {
            config.clone()
        }
        (Value::Object(l), Value::Object(c)) => {
            let mut out = l.clone();
            for (k, cv) in c {
                if cv.is_null() {
                    out.remove(k);
                    continue;
                }
                let merged = match l.get(k) {
                    Some(lv) => merge_values(lv, cv, k)?,
                    None => cv.clone(),
                };
                out.insert(k.clone(), merged);
            }
            Value::Object(out)
        }
        (Value::Array(l), Value::Array(c)) => match field_kind(name) {
            FieldKind::KeyedList(keys) => {
                merge_keyed(l, c, |i| key_value(keys, i), |a, b| merge_values(a, b, ""))?
                    .unwrap_or_else(|| config.clone())
            }
            FieldKind::ScalarSet if c.iter().chain(l).all(|i| !i.is_object() && !i.is_array()) => {
                union_scalars(l, c)?
            }
            _ => config.clone(),
        },
        _ => config.clone(),
    })
}

fn is_empty_container(v: &Value) -> bool {
    match v {
        Value::Object(m) => m.is_empty(),
        Value::Array(a) => a.is_empty(),
        _ => false,
    }
}

/// `RemoveItems` for one path element chain: drop the field, list item or
/// set value the path names.
pub fn remove_path(value: &mut Value, path: &[String]) {
    let Some((first, rest)) = path.split_first() else {
        return;
    };
    if let Some(name) = first.strip_prefix("f:") {
        let Some(map) = value.as_object_mut() else {
            return;
        };
        if rest.is_empty() {
            map.remove(name);
        } else if let Some(child) = map.get_mut(name) {
            let was_empty = is_empty_container(child);
            remove_path(child, rest);
            // `removingWalker.doMap` / `doList` (typed/remove.go:112-176) keep
            // `w.out` only `if len(newMap) > 0`: a container the removal emptied
            // is gone, not left as `{}` / `[]`.
            if !was_empty && is_empty_container(child) {
                map.remove(name);
            }
        }
    } else if let Some(key) = first.strip_prefix("k:") {
        let Some(want) = serde_json::from_str::<Map<String, Value>>(key).ok() else {
            return;
        };
        let Some(items) = value.as_array_mut() else {
            return;
        };
        let matches = |item: &Value| {
            want.iter()
                .all(|(k, v)| item.get(k).is_some_and(|w| values_equal(w, v)))
        };
        if rest.is_empty() {
            items.retain(|i| !matches(i));
        } else if let Some(item) = items.iter_mut().find(|i| matches(i)) {
            remove_path(item, rest);
        }
    } else if let Some(v) = first.strip_prefix("v:") {
        let Some(want) = serde_json::from_str::<Value>(v).ok() else {
            return;
        };
        if let (true, Some(items)) = (rest.is_empty(), value.as_array_mut()) {
            items.retain(|i| !values_equal(i, &want));
        }
    }
}

/// `Path.String()` (fieldpath/path.go): `.spec.containers[name="c"]`.
pub(super) fn path_string(path: &[String]) -> String {
    let mut out = String::new();
    for element in path {
        let element = &super::fieldset::wire_element(element);
        if let Some(name) = element.strip_prefix("f:") {
            out.push('.');
            out.push_str(name);
        } else if let Some(key) = element.strip_prefix("k:") {
            let pairs = serde_json::from_str::<Map<String, Value>>(key).unwrap_or_default();
            let inner: Vec<String> = pairs.iter().map(|(k, v)| format!("{k}={v}")).collect();
            out.push_str(&format!("[{}]", inner.join(",")));
        } else if let Some(v) = element.strip_prefix("v:") {
            out.push_str(&format!("[={v}]"));
        } else if let Some(i) = element.strip_prefix("i:") {
            out.push_str(&format!("[{i}]"));
        }
    }
    out
}

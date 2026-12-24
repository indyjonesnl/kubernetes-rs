//! Migration of client-side-apply field ownership to server-side apply.
//!
//! Port of `staging/src/k8s.io/client-go/util/csaupgrade/upgrade.go`. Objects
//! are their JSON form; only `metadata.managedFields` is read or written.

use kubernetes_rs_common::fieldmanager::fieldset::Set;
use kubernetes_rs_common::types::ManagedFieldsEntry;
use serde_json::{json, Value};
use std::collections::BTreeSet;

const UPDATE: &str = "Update";
const APPLY: &str = "Apply";

/// The `metadata.managedFields` of `object`.
pub fn managed_fields(object: &Value) -> Result<Vec<ManagedFieldsEntry>, serde_json::Error> {
    match object.pointer("/metadata/managedFields") {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(fields) => serde_json::from_value(fields.clone()),
    }
}

/// `FindFieldsOwners`: the entries of `operation` which own all of `fields`.
/// An entry whose field set does not decode does not match.
pub fn find_fields_owners<'a>(
    managed_fields: &'a [ManagedFieldsEntry],
    operation: &str,
    fields: &Set,
) -> Vec<&'a ManagedFieldsEntry> {
    managed_fields
        .iter()
        .filter(|entry| entry.operation.as_deref() == Some(operation))
        .filter(|entry| field_set(entry).is_some_and(|owned| fields.difference(&owned).is_empty()))
        .collect()
}

/// `UpgradeManagedFields`: hands the fields the `csa_managers` own through
/// `Update` operations to `ssa_manager`'s `Apply` entry. `subresource` is `""`
/// for the main resource.
pub fn upgrade_managed_fields(
    object: &mut Value,
    csa_managers: &BTreeSet<String>,
    ssa_manager: &str,
    subresource: &str,
) -> anyhow::Result<()> {
    let entries = upgraded(
        managed_fields(object)?,
        csa_managers,
        ssa_manager,
        subresource,
    )?;
    let Some(metadata) = object.get_mut("metadata").and_then(Value::as_object_mut) else {
        anyhow::bail!("object does not implement the Object interfaces");
    };
    if entries.is_empty() {
        metadata.remove("managedFields");
    } else {
        metadata.insert("managedFields".into(), serde_json::to_value(entries)?);
    }
    Ok(())
}

/// `UpgradeManagedFieldsPatch`: the JSON patch doing
/// [`upgrade_managed_fields`] on the server, or `None` when there is nothing to
/// do.
pub fn upgrade_managed_fields_patch(
    object: &Value,
    csa_managers: &BTreeSet<String>,
    ssa_manager: &str,
    subresource: &str,
) -> anyhow::Result<Option<Value>> {
    let original = managed_fields(object)?;
    let entries = upgraded(original.clone(), csa_managers, ssa_manager, subresource)?;
    if serde_json::to_value(&original)? == serde_json::to_value(&entries)? {
        return Ok(None);
    }
    let resource_version = object
        .pointer("/metadata/resourceVersion")
        .and_then(Value::as_str)
        .unwrap_or("");
    let entries = if entries.is_empty() {
        Value::Null
    } else {
        serde_json::to_value(entries)?
    };
    // "replace" rather than "test" on the resourceVersion, so that a change in
    // between is rejected as a conflict.
    Ok(Some(json!([
        {"op": "replace", "path": "/metadata/managedFields", "value": entries},
        {"op": "replace", "path": "/metadata/resourceVersion", "value": resource_version},
    ])))
}

fn upgraded(
    mut entries: Vec<ManagedFieldsEntry>,
    csa_managers: &BTreeSet<String>,
    ssa_manager: &str,
    subresource: &str,
) -> anyhow::Result<Vec<ManagedFieldsEntry>> {
    for csa_manager in csa_managers {
        upgrade_one(&mut entries, csa_manager, ssa_manager, subresource)?;
    }
    Ok(entries)
}

/// `upgradedManagedFields`.
fn upgrade_one(
    entries: &mut Vec<ManagedFieldsEntry>,
    csa_manager: &str,
    ssa_manager: &str,
    subresource: &str,
) -> anyhow::Result<()> {
    let is = |entry: &ManagedFieldsEntry, manager: &str, operation: &str| {
        entry.manager.as_deref().unwrap_or("") == manager
            && entry.operation.as_deref() == Some(operation)
            && entry.subresource.as_deref().unwrap_or("") == subresource
    };
    let target = match entries.iter().position(|e| is(e, ssa_manager, APPLY)) {
        Some(target) => target,
        None => {
            // Entries are sorted most recent first.
            let Some(target) = entries.iter().position(|e| is(e, csa_manager, UPDATE)) else {
                return Ok(());
            };
            entries[target].operation = Some(APPLY.to_string());
            entries[target].manager = Some(ssa_manager.to_string());
            target
        }
    };
    union_manager_into(entries, target, |e| is(e, csa_manager, UPDATE))?;
    entries.retain(|e| !is(e, csa_manager, UPDATE));
    Ok(())
}

/// `unionManagerIntoIndex`: adds the fields of the first client-side entry with
/// the target's apiVersion to the target.
fn union_manager_into(
    entries: &mut [ManagedFieldsEntry],
    target: usize,
    is_csa: impl Fn(&ManagedFieldsEntry) -> bool,
) -> anyhow::Result<()> {
    let decode = |entry: &ManagedFieldsEntry| {
        field_set(entry).ok_or_else(|| anyhow::anyhow!("failed to convert fields to set"))
    };
    let mut fields = decode(&entries[target])?;
    if let Some(csa) = entries
        .iter()
        .find(|e| is_csa(e) && e.api_version == entries[target].api_version)
    {
        fields = fields.union(&decode(csa)?);
    }
    entries[target].fields_v1 = Some(fields.to_fields_v1());
    Ok(())
}

fn field_set(entry: &ManagedFieldsEntry) -> Option<Set> {
    Set::from_fields_v1(entry.fields_v1.as_ref()?)
}

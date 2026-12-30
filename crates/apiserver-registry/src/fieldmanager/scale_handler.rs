//! `ScaleHandler`: the managedFields of a scalable resource's replicas field,
//! seen from and written back by its `/scale` subresource.
//!
//! Port of `staging/src/k8s.io/apimachinery/pkg/util/managedfields/scalehandler.go`.

use std::collections::BTreeMap;

use kubernetes_rs_common::fieldmanager::VersionedSet;
use kubernetes_rs_common::types::ManagedFieldsEntry;

use super::{fieldset::Set, Managed};

/// `scaleGroupVersion`.
const SCALE_API_VERSION: &str = "autoscaling/v1";

/// `ResourcePathMappings`: a group/version to its replicas path. `None` is a
/// custom resource version without a scale subresource.
pub type ResourcePathMappings = BTreeMap<String, Option<Vec<String>>>;

/// A `FieldsV1` path from its field names (`fieldpath.MakePathOrDie`).
pub fn replicas_path<'a>(fields: impl IntoIterator<Item = &'a str>) -> Vec<String> {
    fields.into_iter().map(|f| format!("f:{f}")).collect()
}

fn path_set(path: &[String]) -> Set {
    let mut set = Set::new();
    set.insert(path);
    set
}

/// `ScaleHandler` converts managed fields between a main resource and its
/// scale subresource.
pub struct ScaleHandler<'a> {
    parent_entries: &'a [ManagedFieldsEntry],
    /// The group/version of the request.
    api_version: &'a str,
    mappings: &'a ResourcePathMappings,
}

impl<'a> ScaleHandler<'a> {
    pub fn new(
        parent_entries: &'a [ManagedFieldsEntry],
        api_version: &'a str,
        mappings: &'a ResourcePathMappings,
    ) -> Self {
        Self {
            parent_entries,
            api_version,
            mappings,
        }
    }

    /// `ToSubresource`: the parent's owners of the replicas path, moved to the
    /// path and version of Scale.
    pub fn to_subresource(&self) -> Result<Option<Vec<ManagedFieldsEntry>>, String> {
        let managed = Managed::decode(self.parent_entries)?;
        let scale_path = replicas_path(["spec", "replicas"]);
        let mut out = Managed::default();
        for (manager, versioned) in &managed.fields {
            // "Skip the entry if the APIVersion is unknown".
            let Some(Some(path)) = self.mappings.get(&versioned.api_version) else {
                continue;
            };
            if versioned.set.has(path) {
                out.fields.insert(
                    manager.clone(),
                    VersionedSet {
                        set: path_set(&scale_path),
                        api_version: SCALE_API_VERSION.to_string(),
                        applied: versioned.applied,
                    },
                );
                out.times.insert(
                    manager.clone(),
                    managed.times.get(manager).copied().flatten(),
                );
            }
        }
        Ok(out.encode())
    }

    /// `ToParent`: merge the entries of a written Scale with those of the
    /// main resource.
    pub fn to_parent(
        &self,
        scale_entries: &[ManagedFieldsEntry],
    ) -> Result<Option<Vec<ManagedFieldsEntry>>, String> {
        let parent = Managed::decode(self.parent_entries)?;
        let mut scale_fields = Managed::decode(scale_entries)?.fields;
        let time = |manager: &String| parent.times.get(manager).copied().flatten();
        let mut out = Managed::default();

        for (manager, versioned) in &parent.fields {
            // "Drop the entry if the APIVersion is unknown."
            let Some(path) = self.mappings.get(&versioned.api_version) else {
                continue;
            };
            let owned = path.as_ref().filter(|p| versioned.set.has(p));
            let kept = match owned {
                // No replicas path here: keep the entry as it is.
                None => versioned.clone(),
                // Not stolen by the scale write.
                Some(_) if scale_fields.remove(manager).is_some() => versioned.clone(),
                // "Steal" the replicas path from the main resource entry.
                Some(path) => {
                    let set = versioned.set.difference(&path_set(path));
                    if set.is_empty() {
                        continue;
                    }
                    VersionedSet {
                        set,
                        ..versioned.clone()
                    }
                }
            };
            out.fields.insert(manager.clone(), kept);
            out.times.insert(manager.clone(), time(manager));
        }

        let scale_path = replicas_path(["spec", "replicas"]);
        for (manager, versioned) in &scale_fields {
            if !versioned.set.has(&scale_path) {
                continue;
            }
            let path = self.mappings.get(self.api_version).cloned().flatten();
            out.fields.insert(
                manager.clone(),
                VersionedSet {
                    set: path.map(|p| path_set(&p)).unwrap_or_default(),
                    api_version: self.api_version.to_string(),
                    applied: versioned.applied,
                },
            );
            out.times.insert(manager.clone(), time(manager));
        }
        Ok(out.encode())
    }
}

#[cfg(test)]
#[path = "scale_handler_tests.rs"]
mod tests;

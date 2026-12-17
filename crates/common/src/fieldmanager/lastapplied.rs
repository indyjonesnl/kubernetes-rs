//! The last-applied manager: client-side apply to server-side apply migration.
//!
//! Port of `staging/src/k8s.io/apimachinery/pkg/util/managedfields/internal/lastappliedmanager.go`
//! (release-1.35) `lastAppliedManager.Apply` (:57-90) and
//! `allowedConflictsFromLastApplied` (:92-160), layered as in
//! `NewDefaultFieldManager` (fieldmanager.go:46-61). When `kubectl apply
//! --server-side` (field manager `kubectl`) conflicts with fields that a
//! client-side `kubectl apply` set, and the object's
//! `kubectl.kubernetes.io/last-applied-configuration` annotation says that
//! those fields were set by that apply and still hold the applied value, the
//! apply is forced instead of reporting conflicts.

use std::collections::HashSet;

use serde_json::Value;

use super::apply::path_string;
use super::fieldset::Set;
use super::versionconverter::UpdateFailure;
use super::FieldManager;
use kubernetes_rs_validation_base::objectmeta::validate_annotations_size;

/// `LastAppliedConfigAnnotation` (lastapplied.go:31).
pub const LAST_APPLIED_CONFIG_ANNOTATION: &str = "kubectl.kubernetes.io/last-applied-configuration";

impl FieldManager {
    /// `lastAppliedManager.Apply` (lastappliedmanager.go:57).
    pub(super) fn apply_value_last_applied(
        &self,
        live: Option<&Value>,
        config: &Value,
        manager: &str,
        force: bool,
    ) -> Result<Value, UpdateFailure> {
        let result = self.apply_value_inner(live, config, manager, force);
        // Upgrade the client-side apply annotation only from kubectl
        // server-side-apply. To opt out, specify a different field manager.
        if manager != "kubectl" {
            return result;
        }
        let Err(UpdateFailure::Conflicts(conflicts)) = &result else {
            return result;
        };
        let Ok(allowed) = self.allowed_conflicts_from_last_applied(live) else {
            return result;
        };
        let allowed: HashSet<String> = allowed.members().iter().map(|p| path_string(p)).collect();
        // conflictsDifference: the conflicts last-applied does not excuse.
        let remaining: Vec<_> = conflicts
            .iter()
            .filter(|c| !allowed.contains(&c.path))
            .cloned()
            .collect();
        if !remaining.is_empty() {
            return Err(UpdateFailure::Conflicts(remaining));
        }
        self.apply_value_inner(live, config, manager, true)
    }

    /// `allowedConflictsFromLastApplied` (lastappliedmanager.go:92): the
    /// fields of the last-applied configuration that the live object still
    /// matches. Any problem is an error, which the caller treats as "no
    /// fields are excused".
    fn allowed_conflicts_from_last_applied(&self, live: Option<&Value>) -> Result<Set, String> {
        let live = live.ok_or("no last applied annotation")?;
        let last_applied = live
            .pointer("/metadata/annotations")
            .and_then(|a| a.get(LAST_APPLIED_CONFIG_ANNOTATION))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or("no last applied annotation")?;

        let live_versioned = self
            .convert_to(live, &self.api_version)
            .map_err(|e| format!("failed to convert live obj to versioned: {e}"))?;

        let last_applied_obj: Value = serde_json::from_str(last_applied)
            .map_err(|e| format!("failed to decode last applied obj: {e} in '{last_applied}'"))?;
        let got = last_applied_obj
            .get("apiVersion")
            .and_then(Value::as_str)
            .unwrap_or("");
        if got != self.api_version {
            return Err(format!(
                "expected version of last applied to match live object '{}', but got '{}'",
                self.api_version, got
            ));
        }

        let live_fields = self.fields_of(&live_versioned);
        let last_fields = self.fields_of(&last_applied_obj);
        let comparison = last_fields.compare(&live_fields);

        // Remove fields in last applied that are different, added, or missing
        // in the live object: those are not owned by the client-side apply.
        Ok(last_fields
            .set
            .difference(&comparison.modified)
            .difference(&comparison.added)
            .difference(&comparison.removed))
    }
}

/// `hasLastApplied` (lastappliedupdater.go:70): the annotation is present and
/// non-empty.
fn has_last_applied(obj: &Value) -> bool {
    obj.pointer("/metadata/annotations")
        .and_then(|a| a.get(LAST_APPLIED_CONFIG_ANNOTATION))
        .and_then(Value::as_str)
        .is_some_and(|s| !s.is_empty())
}

/// `buildLastApplied` (lastappliedupdater.go:83): the applied object without
/// the annotation, encoded as `runtime.Encode(UnstructuredJSONScheme, obj)`
/// does, i.e. `json.Encoder.Encode`: HTML-escaped (`<`, `>`, `&`, U+2028,
/// U+2029) and newline-terminated.
fn build_last_applied(config: &Value) -> String {
    let mut obj = config.clone();
    if let Some(annotations) = obj
        .pointer_mut("/metadata/annotations")
        .and_then(Value::as_object_mut)
    {
        annotations.remove(LAST_APPLIED_CONFIG_ANNOTATION);
    }
    let encoded = serde_json::to_string(&obj).unwrap_or_default();
    let mut out = String::with_capacity(encoded.len() + 1);
    for c in encoded.chars() {
        match c {
            '<' => out.push_str("\\u003c"),
            '>' => out.push_str("\\u003e"),
            '&' => out.push_str("\\u0026"),
            '\u{2028}' => out.push_str("\\u2028"),
            '\u{2029}' => out.push_str("\\u2029"),
            c => out.push(c),
        }
    }
    out.push('\n');
    out
}

/// `SetLastApplied` (lastapplied.go:35): set the annotation, and drop it again
/// when the object's annotations then exceed `ValidateAnnotationsSize`.
fn set_last_applied(obj: &mut Value, value: String) {
    let Some(root) = obj.as_object_mut() else {
        return;
    };
    let Some(meta) = root
        .entry("metadata")
        .or_insert_with(|| Value::Object(Default::default()))
        .as_object_mut()
    else {
        return;
    };
    let annotations = meta
        .entry("annotations")
        .or_insert_with(|| Value::Object(Default::default()));
    let Some(annotations) = annotations.as_object_mut() else {
        return;
    };
    annotations.insert(
        LAST_APPLIED_CONFIG_ANNOTATION.to_string(),
        Value::String(value),
    );
    let strings: std::collections::HashMap<String, String> = annotations
        .iter()
        .filter_map(|(k, v)| v.as_str().map(|v| (k.clone(), v.to_string())))
        .collect();
    if validate_annotations_size(&strings).is_some() {
        annotations.remove(LAST_APPLIED_CONFIG_ANNOTATION);
    }
}

/// `lastAppliedUpdater.Apply` (lastappliedupdater.go:43-65), after the inner
/// apply succeeded: sync the client-side apply annotation only from `kubectl`
/// server-side apply, and only when the annotation already exists. To opt out,
/// users specify a different field manager.
pub(super) fn last_applied_updater_apply(mut live: Value, config: &Value, manager: &str) -> Value {
    if manager == "kubectl" && has_last_applied(&live) {
        set_last_applied(&mut live, build_last_applied(config));
    }
    live
}

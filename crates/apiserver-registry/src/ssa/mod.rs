//! Server-Side Apply (SSA).
//!
//! The `apply-patch+yaml` and `apply-patch+json` PATCH paths route here.
//! [`apply_legacy`] applies through the field manager
//! (`kubernetes_rs_common::fieldmanager`), the port of
//! `managedfields.NewDefaultFieldManager`
//! (staging/src/k8s.io/apimachinery/pkg/util/managedfields/internal/fieldmanager.go),
//! for every resource.
//!
//! # Upstream references
//!
//! - `staging/src/k8s.io/apimachinery/pkg/util/managedfields/internal/`
//! - `staging/src/k8s.io/apiserver/pkg/endpoints/handlers/patch.go`
//! - `staging/src/k8s.io/apiserver/pkg/registry/generic/registry/store.go`
//!   (the `mutateObjectUpdateFn` that runs SSA before storage Update.)
//!
//! # Wire format
//!
//! Two content-types map onto this module:
//!
//! | Content-Type                       | Body shape          |
//! |------------------------------------|---------------------|
//! | `application/apply-patch+yaml`     | YAML document       |
//! | `application/apply-patch+json`     | JSON document       |
//!
//! Both are decoded into `serde_json::Value`.

use kubernetes_rs_common::fieldmanager::apply::ApplyConflict;
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::Value;
use thiserror::Error;

pub use kubernetes_rs_common::fieldmanager::ResetFields;

/// Per-request SSA options sourced from query parameters.
///
/// `fieldManager` is required by upstream when `Content-Type` is
/// `apply-patch+*`; the handler should reject the request with HTTP 400
/// before constructing this struct if it is missing.
#[derive(Debug, Clone)]
pub struct ApplyOptions {
    /// The manager name claiming ownership (`?fieldManager=`).
    pub field_manager: String,
    /// Whether to force-resolve conflicts (`?force=true`).
    pub force: bool,
    /// The serving endpoint's `GetResetFields()` — upstream's
    /// `NewDefaultFieldManager(..., resetFields)` argument
    /// (`endpoints/installer.go:697-722`).
    pub reset_fields: ResetFields,
    /// The subresource being applied (`/status`, `/scale`); upstream
    /// `buildManagerInfoManager.subresource` (buildmanagerinfo.go:55-61).
    pub subresource: Option<String>,
    /// The kind's `typeConverter` when the serving storage supplies one (a
    /// custom resource's structural schema); a built-in's comes from
    /// [`crate::fieldmanager::schemas::builtin`].
    pub schema: Option<std::sync::Arc<kubernetes_rs_common::fieldmanager::schema::Type>>,
    /// The kind's version converter when it is served at several versions
    /// (#2736).
    pub converter:
        Option<std::sync::Arc<dyn kubernetes_rs_common::fieldmanager::versionconverter::Converter>>,
    /// The served `(apiVersion, kind)`: `NewVersionCheckManager`'s `gvk`
    /// (versioncheck.go). `None` skips the check.
    pub gvk: Option<(String, String)>,
}

impl ApplyOptions {
    pub fn new(field_manager: impl Into<String>) -> Self {
        Self {
            field_manager: field_manager.into(),
            force: false,
            reset_fields: ResetFields::new(),
            subresource: None,
            schema: None,
            converter: None,
            gvk: None,
        }
    }

    pub fn with_gvk(mut self, api_version: &str, kind: &str) -> Self {
        self.gvk = Some((api_version.to_string(), kind.to_string()));
        self
    }

    pub fn with_converter(
        mut self,
        converter: Option<
            std::sync::Arc<dyn kubernetes_rs_common::fieldmanager::versionconverter::Converter>,
        >,
    ) -> Self {
        self.converter = converter;
        self
    }

    pub fn with_schema(
        mut self,
        schema: Option<std::sync::Arc<kubernetes_rs_common::fieldmanager::schema::Type>>,
    ) -> Self {
        self.schema = schema;
        self
    }

    pub fn with_subresource(mut self, subresource: Option<&str>) -> Self {
        self.subresource = subresource.map(str::to_string);
        self
    }

    pub fn with_reset_fields(mut self, reset_fields: ResetFields) -> Self {
        self.reset_fields = reset_fields;
        self
    }

    pub fn with_force(mut self, force: bool) -> Self {
        self.force = force;
        self
    }
}

/// Outcome of a server-side apply against an existing or new object.
///
/// The object is boxed to keep the enum compact: a typed Kubernetes resource
/// (TypeMeta + ObjectMeta + payload + managedFields) is hundreds of bytes,
/// so an unboxed variant would make every `Conflicts` value carry the same
/// dead weight and trip clippy's `large_enum_variant`.
#[derive(Debug)]
pub enum ApplyOutcome<T> {
    /// The merge succeeded. The contained object is ready for persistence.
    Applied { object: Box<T> },

    /// One or more leaves are owned by other managers and `force` was not
    /// set. The caller should translate this into HTTP 409 with an Apply
    /// conflict status body.
    Conflicts(Vec<ApplyConflict>),
}

/// Errors that can be returned by the `apply_*` family.
#[derive(Debug, Error)]
pub enum ApplyError {
    #[error("apply body is not a valid {kind}: {message}")]
    InvalidBody { kind: &'static str, message: String },

    #[error("internal serialisation error: {0}")]
    Internal(String),

    /// A plain Go `error` from the field manager (`fmt.Errorf`, e.g. "failed to
    /// create typed patch object"): not an `APIStatus`.
    #[error("{0}")]
    Unknown(String),

    /// `errors.NewBadRequest` from the field manager.
    #[error("{0}")]
    BadRequest(String),
}

impl ApplyError {
    fn invalid_body(kind: &'static str, message: impl Into<String>) -> Self {
        ApplyError::InvalidBody {
            kind,
            message: message.into(),
        }
    }
}

/// Apply through the field manager's Apply path
/// ([`crate::fieldmanager::FieldManager::apply_value`], a port of
/// structured-merge-diff's `Updater.Apply`).
/// Ownership is tracked per field path in real `FieldsV1`, the same
/// `Set`/`Managed` types the Update path decodes. It does not create `kubectl.kubernetes.io/last-applied-configuration`:
/// that annotation belongs to kubectl's client-side apply. As upstream's
/// `lastAppliedUpdater` does, `FieldManager::apply_value` only refreshes an
/// existing annotation, and only for the `kubectl` field manager.
pub fn apply_legacy<T: Serialize + DeserializeOwned>(
    current: Option<&T>,
    desired: &Value,
    opts: &ApplyOptions,
) -> Result<ApplyOutcome<T>, ApplyError> {
    let current = current
        .map(serde_json::to_value)
        .transpose()
        .map_err(|e| ApplyError::Internal(e.to_string()))?;
    // The set for the version being applied (`f.groupVersion`; the apply body
    // must carry it, structuredmerge.go Apply).
    let version = desired
        .get("apiVersion")
        .or_else(|| current.as_ref().and_then(|c| c.get("apiVersion")))
        .and_then(Value::as_str)
        .unwrap_or_default();
    let kind = desired
        .get("kind")
        .or_else(|| current.as_ref().and_then(|c| c.get("kind")))
        .and_then(Value::as_str)
        .unwrap_or_default();
    let schema = opts
        .schema
        .clone()
        .or_else(|| crate::fieldmanager::schemas::builtin(version, kind));
    let field_manager = crate::fieldmanager::FieldManager::new(
        version,
        opts.subresource.as_deref(),
        opts.reset_fields.clone(),
    )
    .with_schema(schema)
    .with_converter(opts.converter.clone());
    let field_manager = match &opts.gvk {
        Some((api_version, kind)) => field_manager.with_gvk(api_version, kind),
        None => field_manager,
    };
    match field_manager.apply_value(current.as_ref(), desired, &opts.field_manager, opts.force) {
        Ok(mut applied) => {
            kubernetes_rs_common::fieldmanager::apply::retain_live_system_metadata(
                &mut applied,
                current.as_ref(),
            );
            let object = serde_json::from_value(applied)
                .map_err(|e| ApplyError::invalid_body(std::any::type_name::<T>(), e.to_string()))?;
            Ok(ApplyOutcome::Applied {
                object: Box::new(object),
            })
        }
        Err(kubernetes_rs_common::fieldmanager::versionconverter::UpdateFailure::Convert(e)) => {
            Err(ApplyError::Unknown(e))
        }
        Err(kubernetes_rs_common::fieldmanager::versionconverter::UpdateFailure::BadRequest(e)) => {
            Err(ApplyError::BadRequest(e))
        }
        Err(kubernetes_rs_common::fieldmanager::versionconverter::UpdateFailure::Conflicts(
            conflicts,
        )) => Ok(ApplyOutcome::Conflicts(conflicts)),
    }
}

pub fn decode_apply_body(content_type: &str, body: &[u8]) -> Result<Value, ApplyError> {
    if content_type.contains("apply-patch+yaml") || content_type.contains("+yaml") {
        serde_yaml::from_slice::<Value>(body)
            .map_err(|e| ApplyError::invalid_body("Resource", format!("invalid YAML: {e}")))
    } else {
        serde_json::from_slice::<Value>(body)
            .map_err(|e| ApplyError::invalid_body("Resource", format!("invalid JSON: {e}")))
    }
}

/// The 1-based line of the second `key:` of the mapping that starts at
/// `from_line`: the first line at or after it that spells `key` fixes the
/// indentation, the next one at that indentation is the repeat.
fn duplicate_key_line(body: &[u8], from_line: usize, key: &str) -> Option<usize> {
    let text = std::str::from_utf8(body).ok()?;
    let mut indent: Option<usize> = None;
    for (i, line) in text.lines().enumerate().skip(from_line.saturating_sub(1)) {
        let trimmed = line.trim_start();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let at = line.len() - trimmed.len();
        let trimmed = trimmed
            .strip_prefix("- ")
            .map(str::trim_start)
            .unwrap_or(trimmed);
        let is_key = trimmed
            .strip_prefix(key)
            .or_else(|| trimmed.strip_prefix(&format!("\"{key}\"")))
            .or_else(|| trimmed.strip_prefix(&format!("'{key}'")))
            .is_some_and(|rest| rest.trim_start().starts_with(':'));
        match indent {
            None if is_key => indent = Some(at),
            Some(first) if at < first => return None,
            Some(first) if at == first && is_key => return Some(i + 1),
            _ => {}
        }
    }
    None
}

/// `applyPatcher`'s `unmarshalStrictFn(p.patch, &map[string]interface{}{})`
/// (patch.go:517-527): the apply body decoded strictly, which refuses a
/// mapping that repeats a key. yaml.v2's strict mode reports
/// `line N: key "k" already set in map`, which sigs.k8s.io/yaml wraps as
/// `error converting YAML to JSON: yaml: unmarshal errors:\n  <that>`.
/// Returns that message on a duplicate.
pub fn strict_decode_apply_body(body: &[u8]) -> Result<(), String> {
    use serde::de::{Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
    use std::collections::HashSet;
    use std::fmt;

    struct Walk;
    struct Key(String);

    impl<'de> Deserialize<'de> for Key {
        fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            struct KeyVisitor;
            impl Visitor<'_> for KeyVisitor {
                type Value = Key;
                fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                    f.write_str("a scalar key")
                }
                fn visit_str<E>(self, v: &str) -> Result<Key, E> {
                    Ok(Key(v.to_string()))
                }
                fn visit_bool<E>(self, v: bool) -> Result<Key, E> {
                    Ok(Key(v.to_string()))
                }
                fn visit_i64<E>(self, v: i64) -> Result<Key, E> {
                    Ok(Key(v.to_string()))
                }
                fn visit_u64<E>(self, v: u64) -> Result<Key, E> {
                    Ok(Key(v.to_string()))
                }
                fn visit_f64<E>(self, v: f64) -> Result<Key, E> {
                    Ok(Key(v.to_string()))
                }
                fn visit_unit<E>(self) -> Result<Key, E> {
                    Ok(Key("null".to_string()))
                }
            }
            d.deserialize_any(KeyVisitor)
        }
    }

    impl<'de> Deserialize<'de> for Walk {
        fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            struct V;
            impl<'de> Visitor<'de> for V {
                type Value = Walk;
                fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                    f.write_str("any YAML value")
                }
                fn visit_bool<E>(self, _: bool) -> Result<Walk, E> {
                    Ok(Walk)
                }
                fn visit_i64<E>(self, _: i64) -> Result<Walk, E> {
                    Ok(Walk)
                }
                fn visit_u64<E>(self, _: u64) -> Result<Walk, E> {
                    Ok(Walk)
                }
                fn visit_f64<E>(self, _: f64) -> Result<Walk, E> {
                    Ok(Walk)
                }
                fn visit_str<E>(self, _: &str) -> Result<Walk, E> {
                    Ok(Walk)
                }
                fn visit_unit<E>(self) -> Result<Walk, E> {
                    Ok(Walk)
                }
                fn visit_none<E>(self) -> Result<Walk, E> {
                    Ok(Walk)
                }
                fn visit_some<D2: Deserializer<'de>>(self, d: D2) -> Result<Walk, D2::Error> {
                    Walk::deserialize(d)
                }
                fn visit_seq<A: SeqAccess<'de>>(self, mut a: A) -> Result<Walk, A::Error> {
                    while a.next_element::<Walk>()?.is_some() {}
                    Ok(Walk)
                }
                fn visit_map<A: MapAccess<'de>>(self, mut a: A) -> Result<Walk, A::Error> {
                    let mut seen = HashSet::new();
                    while let Some(Key(k)) = a.next_key::<Key>()? {
                        if !seen.insert(k.clone()) {
                            return Err(serde::de::Error::custom(format!(
                                "key {k:?} already set in map"
                            )));
                        }
                        a.next_value::<Walk>()?;
                    }
                    Ok(Walk)
                }
            }
            d.deserialize_any(V)
        }
    }

    match serde_yaml::from_slice::<Walk>(body) {
        Ok(_) => Ok(()),
        Err(e) => {
            let msg = e.to_string();
            // serde_yaml locates the error at the mapping's first event, not
            // at the repeated key, so the key's own line is found by
            // scanning from there (yaml.v2 reports the second key's line).
            let key = msg
                .find("key \"")
                .zip(msg.find("\" already set in map"))
                .map(|(s, t)| msg[s + 5..t].to_string());
            match (key, e.location()) {
                (Some(key), Some(loc)) => {
                    let line = duplicate_key_line(body, loc.line(), &key).unwrap_or(loc.line());
                    Err(format!(
                        "error converting YAML to JSON: yaml: unmarshal errors:\n  line {line}: key {key:?} already set in map"
                    ))
                }
                _ => Err(format!("error converting YAML to JSON: yaml: {msg}")),
            }
        }
    }
}

//! Pure custom-resource schema serving, defaulting and validation, split out of
//! `handlers::custom_resource` so the registry strategies
//! ([`super::customresource`]) do not depend on the HTTP handlers.
//!
//! Upstream: `apiextensions-apiserver/pkg/apiserver/customresource_handler.go`
//! (`structuralSchemas`, `unstructuredDefaulter`),
//! `pkg/registry/customresource/{strategy,validator}.go`, and
//! `pkg/apiserver/validation/ratcheting.go`. Behaviour is unchanged; the
//! functions are moved verbatim and re-exported from
//! `handlers::custom_resource` so existing paths keep working.

use kubernetes_rs_common::resources::{CustomResource, CustomResourceDefinition};
use kubernetes_rs_common::Result;
use tracing::warn;

/// Reject `fieldSelector=<path>=<val>` when `<path>` is neither
/// `metadata.name` / `metadata.namespace` nor declared in the CRD version's
/// `x-kubernetes-selectable-fields`. Mirrors the upstream apiextensions
/// validator that gates which CR paths the apiserver indexes.
///
/// Ports `crConverter.ConvertFieldLabel`
/// (`apiextensions-apiserver/pkg/apiserver/conversion/converter.go:126`):
/// `metadata.namespace` is only accepted when the CRD is namespaced. A
/// failure is a 400 BadRequest (`apiserver/pkg/endpoints/handlers/get.go:218-221`,
/// `NewBadRequest(err.Error())`), not a 422.
pub fn validate_field_selector_paths(
    crd: &CustomResourceDefinition,
    version: &str,
    field_selector: &str,
) -> Result<()> {
    // Built-in fields always selectable on any resource.
    let cluster_scoped = matches!(
        crd.spec.scope,
        kubernetes_rs_common::resources::ResourceScope::Cluster
    );
    let builtin: &[&str] = if cluster_scoped {
        &["metadata.name"]
    } else {
        &["metadata.name", "metadata.namespace"]
    };

    // Selectable JSONPaths declared by this CRD version. Strip the leading
    // `.` so `.spec.color` lines up with the dot-notation the FieldSelector
    // parser uses internally.
    let selectable: Vec<&str> = crd
        .spec
        .versions
        .iter()
        .find(|v| v.name == version)
        .and_then(|v| v.selectable_fields.as_ref())
        .map(|sf| {
            sf.iter()
                .map(|f| f.json_path.trim_start_matches('.'))
                .collect()
        })
        .unwrap_or_default();

    let parsed = kubernetes_rs_common::field_selector::FieldSelector::parse(field_selector)
        .map_err(|e| kubernetes_rs_common::Error::BadRequest(format!("{e}")))?;

    for requirement in parsed.requirements() {
        let path = requirement.field();
        if builtin.contains(&path) || selectable.contains(&path) {
            continue;
        }
        return Err(kubernetes_rs_common::Error::BadRequest(format!(
            "field label not supported: {path}"
        )));
    }
    Ok(())
}

/// `structuralSchemas[v.Name]` (customresource_handler.go:665-681): the
/// version's structural schema with its defaults pruned against the schema
/// (`structuraldefaulting.PruneDefaults`), the latter skipped when the CRD has
/// `preserveUnknownFields`. `None` when the version has no schema or it is not
/// structural.
pub fn serving_structural_schema(
    crd: &CustomResourceDefinition,
    version: &str,
) -> Option<kubernetes_rs_common::validation::structural::Structural> {
    let schema = crd
        .spec
        .versions
        .iter()
        .find(|v| v.name == version)?
        .schema
        .as_ref()?
        .open_apiv3_schema
        .as_ref()?;
    let mut structural =
        kubernetes_rs_common::validation::structural::new_structural(schema).ok()?;
    if crd.spec.preserve_unknown_fields != Some(true) {
        // "This should never happen" upstream: validation has rejected a CRD
        // whose defaults cannot be pruned.
        kubernetes_rs_common::validation::structural::defaulting::prune_defaults(&mut structural)
            .ok()?;
    }
    Some(structural)
}

/// `unstructuredDefaulter.Default` (customresource_handler.go:1240-1249):
/// `structuraldefaulting.Default(u.UnstructuredContent(),
/// structuralSchemas[version])` over the whole object.
pub fn apply_schema_defaults(
    crd: &CustomResourceDefinition,
    version: &str,
    cr: &mut CustomResource,
) {
    let Some(structural) = serving_structural_schema(crd, version) else {
        return;
    };
    let Ok(mut value) = serde_json::to_value(&*cr) else {
        return;
    };
    kubernetes_rs_common::validation::structural::defaulting::default(
        &mut value,
        Some(&structural),
    );
    if let Ok(defaulted) = serde_json::from_value(value) {
        *cr = defaulted;
    }
}

/// Validate a custom resource against its CRD schema.
///
/// On UPDATE/PATCH callers should use [`validate_custom_resource_with_old`]
/// so transition rules (`oldSelf`) are evaluated against the prior version.
pub fn validate_custom_resource(
    crd: &CustomResourceDefinition,
    version: &str,
    cr: &CustomResource,
) -> Result<()> {
    validate_custom_resource_with_old(crd, version, cr, None)
}

/// Like [`validate_custom_resource`] but also evaluates `x-kubernetes-validations`
/// transition rules using `old_cr` as the prior version for `oldSelf` bindings.
///
/// When `old_cr` is `Some` (UPDATE/PATCH), validation runs in *ratcheting*
/// mode (KEP-4008): schema and non-transition CEL rule failures whose path
/// resolves to a sub-tree that is unchanged from the prior object — and
/// every parent of which correlates between old and new — are dropped.
/// Transition rules (those that reference `oldSelf`) are never ratcheted.
///
/// Upstream: `apiextensions-apiserver/pkg/apiserver/validation/ratcheting.go`.
pub fn validate_custom_resource_with_old(
    crd: &CustomResourceDefinition,
    version: &str,
    cr: &CustomResource,
    old_cr: Option<&CustomResource>,
) -> Result<()> {
    validate_custom_resource_phase(crd, version, cr, old_cr, CrPhase::Schema)?;
    validate_custom_resource_phase(crd, version, cr, old_cr, CrPhase::Cel)
}

/// Which half of custom resource validation to run. Upstream's strategies run
/// the OpenAPI validator first and the CEL validator last, only when
/// `hasBlockingErr` finds no blocking error among everything before it
/// (`registry/customresource/strategy.go:216-224`), so the two halves must be
/// callable apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrPhase {
    /// The OpenAPI v3 schema checks (`validator.Validate`).
    Schema,
    /// The `x-kubernetes-validations` rules (`celValidator.Validate`).
    Cel,
}

/// [`validate_custom_resource_with_old`] restricted to one [`CrPhase`].
pub fn validate_custom_resource_phase(
    crd: &CustomResourceDefinition,
    version: &str,
    cr: &CustomResource,
    old_cr: Option<&CustomResource>,
    phase: CrPhase,
) -> Result<()> {
    match old_cr {
        None => match phase {
            CrPhase::Schema => validate_custom_resource_schema(crd, version, cr),
            CrPhase::Cel => {
                kubernetes_rs_apiserver_defaults::cel_validation::validate_cr_cel_upstream(
                    crd, version, cr, None,
                )
            }
        },
        Some(old) => validate_custom_resource_with_ratcheting(crd, version, cr, old, phase),
    }
}

/// Whether the version's schema carries any `x-kubernetes-validations` rule,
/// i.e. upstream's `celValidator != nil` (`cel.NewValidator` returns nil when
/// the schema has no rules).
pub fn has_cel_rules(crd: &CustomResourceDefinition, version: &str) -> bool {
    crd.spec
        .versions
        .iter()
        .find(|v| v.name == version)
        .and_then(|v| v.schema.as_ref())
        .and_then(|s| s.open_apiv3_schema.as_ref())
        .is_some_and(kubernetes_rs_apiserver_defaults::cel_validation::schema_has_rules)
}

/// Ratcheting-aware validation used on UPDATE/PATCH. Walks each top-level
/// property schema (spec/status/extra) twice:
///
///   1. Schema pass — one `ValidateCustomResourceUpdate` over the whole
///      object (`openapi_validate::validate_custom_resource_update`), which
///      drops errors on sub-trees that correlate with, and equal, the old
///      object, and reports the full upstream `field.ErrorList`.
///   2. CEL-rule pass — `celValidator.Validate` with its own
///      `CorrelatedObject` ratcheting; transition rules never ratchet.
fn validate_custom_resource_with_ratcheting(
    crd: &CustomResourceDefinition,
    version: &str,
    cr: &CustomResource,
    old_cr: &CustomResource,
    phase: CrPhase,
) -> Result<()> {
    let Some(crd_version) = crd.spec.versions.iter().find(|v| v.name == version) else {
        return Err(kubernetes_rs_common::Error::InvalidResource(format!(
            "Version {} not found in CRD",
            version
        )));
    };
    if !crd_version.served {
        return Err(kubernetes_rs_common::Error::InvalidResource(format!(
            "Version {} is not served",
            version
        )));
    }
    // CEL rules: one `celValidator.Validate` over the whole object
    // (strategy.go:305-312), which does its own CorrelatedObject ratcheting.
    if phase == CrPhase::Cel {
        return kubernetes_rs_apiserver_defaults::cel_validation::validate_cr_cel_upstream(
            crd,
            version,
            cr,
            Some(old_cr),
        );
    }
    let Some(root_schema) = crd_version
        .schema
        .as_ref()
        .and_then(|s| s.open_apiv3_schema.as_ref())
    else {
        return Ok(());
    };
    let crd_preserves = crd.spec.preserve_unknown_fields == Some(true);
    let schema_preserves = root_schema.x_kubernetes_preserve_unknown_fields == Some(true);
    if crd_preserves || schema_preserves {
        // K8s skips structural validation when preserve-unknown-fields is set.
        return Ok(());
    }

    // `customResourceValidator.ValidateUpdate` runs one
    // `ValidateCustomResourceUpdate(nil, new, old, schemaValidator,
    // WithRatcheting(NewCorrelatedObject(new, old, structural)))` over the
    // whole object (`registry/customresource/validator.go`), and reports the
    // full `field.ErrorList` as `errors.NewInvalid` (see `openapi_validate`).
    let encode = |c: &CustomResource| {
        serde_json::to_value(c).map_err(|e| {
            kubernetes_rs_common::Error::InvalidResource(format!(
                "cannot encode custom resource: {e}"
            ))
        })
    };
    let errs = kubernetes_rs_common::openapi_validate::validate_custom_resource_update(
        root_schema,
        &encode(cr)?,
        &encode(old_cr)?,
    );
    if !errs.is_empty() {
        return Err(kubernetes_rs_common::Error::new_invalid(
            &crd.spec.group,
            &crd.spec.names.kind,
            &cr.metadata.name,
            errs,
        ));
    }
    Ok(())
}

/// Schema-only portion of CR validation, kept as a separate helper so the
/// CEL pass can run after structural validation is known to succeed.
fn validate_custom_resource_schema(
    crd: &CustomResourceDefinition,
    version: &str,
    cr: &CustomResource,
) -> Result<()> {
    // Find the version in the CRD
    let crd_version = crd
        .spec
        .versions
        .iter()
        .find(|v| v.name == version)
        .ok_or_else(|| {
            kubernetes_rs_common::Error::InvalidResource(format!(
                "Version {} not found in CRD",
                version
            ))
        })?;

    // Check if version is served
    if !crd_version.served {
        warn!("Version {} is not served", version);
        return Err(kubernetes_rs_common::Error::InvalidResource(format!(
            "Version {} is not served",
            version
        )));
    }

    // Validate against schema if present.
    // K8s skips structural pruning/validation when CRD has preserveUnknownFields: true
    // (line 1432 in customresource_handler.go). Only metadata coercion runs.
    // Also skip if the schema root has x-kubernetes-preserve-unknown-fields: true.
    let crd_preserves = crd.spec.preserve_unknown_fields == Some(true);
    if let Some(root_schema) = crd_version
        .schema
        .as_ref()
        .and_then(|s| s.open_apiv3_schema.as_ref())
    {
        let schema_preserves = root_schema.x_kubernetes_preserve_unknown_fields == Some(true);

        if !crd_preserves && !schema_preserves {
            // One `ValidateCustomResource(nil, u.UnstructuredContent(), validator)` over
            // the whole object (`registry/customresource/validator.go`
            // `customResourceValidator.Validate`), reported as `errors.NewInvalid`
            // with upstream's exact `field.ErrorList` (see `openapi_validate`).
            let whole = serde_json::to_value(cr).map_err(|e| {
                kubernetes_rs_common::Error::InvalidResource(format!(
                    "cannot encode custom resource: {e}"
                ))
            })?;
            let errs = kubernetes_rs_common::openapi_validate::validate_custom_resource(
                root_schema,
                &whole,
            );
            if !errs.is_empty() {
                return Err(kubernetes_rs_common::Error::new_invalid(
                    &crd.spec.group,
                    &crd.spec.names.kind,
                    &cr.metadata.name,
                    errs,
                ));
            }
        }
        // When preserveUnknownFields is true, skip structural validation.
        // K8s only runs metadata coercion (CoerceWithOptions) in this case.
    }

    Ok(())
}

// Filtering helpers for list operations
//
// Provides common logic for filtering resources by field selectors and label selectors

use kubernetes_rs_common::field_label::{fields_for, transform_for, ResourceType};
use kubernetes_rs_common::field_selector::FieldSelector;
use kubernetes_rs_common::label_selector::LabelSelector;
use serde::Serialize;
use std::collections::HashMap;

/// Parse a `fieldSelector` and run it through the kind's field label
/// conversion, exactly as upstream does before listing, watching or deleting a
/// collection (`endpoints/handlers/get.go:212-224`): an unsupported label is a
/// 400 with upstream's message and aliases (`spec.host`) are resolved.
pub fn parse_field_selector(
    raw: &str,
    rt: ResourceType,
) -> Result<FieldSelector, kubernetes_rs_common::Error> {
    let selector = FieldSelector::parse(raw).map_err(|e| {
        kubernetes_rs_common::Error::BadRequest(format!("Invalid field selector: {}", e))
    })?;
    transform_for(&selector, rt.group, rt.version, rt.kind)
        .map_err(kubernetes_rs_common::Error::BadRequest)
}

/// Custom resources have no registry strategy: their field labels are
/// validated against the CRD's `selectableFields` before listing (see
/// `custom_resource.rs`) and matched by JSON path.
pub fn apply_custom_resource_selectors<T: Serialize>(
    resources: &mut Vec<T>,
    params: &HashMap<String, String>,
) -> Result<(), kubernetes_rs_common::Error> {
    if let Some(raw) = params.get("fieldSelector") {
        let selector = FieldSelector::parse(raw).map_err(|e| {
            kubernetes_rs_common::Error::BadRequest(format!("Invalid field selector: {}", e))
        })?;
        if !selector.is_empty() {
            resources.retain(|r| selector.matches(&serde_json::to_value(r).unwrap_or_default()));
        }
    }
    apply_label_selector(resources, params)
}

/// Does `resource_json` match `selector`, evaluated against the kind's
/// `ToSelectableFields` set (`SelectionPredicate.Matches`)?
pub fn field_selector_matches(
    selector: &FieldSelector,
    rt: ResourceType,
    resource_json: &serde_json::Value,
) -> bool {
    selector.matches_set(&fields_for(rt.kind, resource_json))
}

/// Apply field selector filtering to a list of resources
///
/// If field_selector_str is None or empty, no filtering is applied.
/// If parsing fails, returns an error.
pub fn apply_field_selector<T: Serialize>(
    resources: &mut Vec<T>,
    params: &HashMap<String, String>,
    rt: ResourceType,
) -> Result<(), kubernetes_rs_common::Error> {
    if let Some(field_selector_str) = params.get("fieldSelector") {
        let selector = parse_field_selector(field_selector_str, rt)?;

        if !selector.is_empty() {
            resources.retain(|resource| {
                let resource_json = serde_json::to_value(resource).unwrap_or_default();
                field_selector_matches(&selector, rt, &resource_json)
            });
        }
    }

    Ok(())
}

/// Apply label selector filtering to a list of resources.
///
/// Uses direct struct field access for label matching when possible,
/// falling back to JSON serialization only for the field selector path.
/// If label_selector_str is None or empty, no filtering is applied.
/// If parsing fails, returns an error.
pub fn apply_label_selector<T: Serialize>(
    resources: &mut Vec<T>,
    params: &HashMap<String, String>,
) -> Result<(), kubernetes_rs_common::Error> {
    if let Some(label_selector_str) = params.get("labelSelector") {
        let selector = LabelSelector::parse(label_selector_str)
            .map_err(|e| kubernetes_rs_common::Error::BadRequest(e.to_string()))?;

        if !selector.is_empty() {
            resources.retain(|resource| {
                // Try to extract labels without full serialization by serializing
                // just enough to read metadata.labels. We serialize to Value only
                // to access the labels HashMap — this is unavoidable for generic T.
                let resource_json = serde_json::to_value(resource).unwrap_or_default();
                selector.matches_resource(&resource_json)
            });
        }
    }

    Ok(())
}

/// Apply both field and label selector filtering to a list of resources.
///
/// Serializes each resource to JSON at most once (instead of twice when
/// field and label selectors are both present). Field selectors are
/// evaluated first, then label selectors on the same JSON value.
pub fn apply_selectors<T: Serialize>(
    resources: &mut Vec<T>,
    params: &HashMap<String, String>,
    rt: ResourceType,
) -> Result<(), kubernetes_rs_common::Error> {
    let has_field_selector = params.get("fieldSelector").is_some_and(|s| !s.is_empty());
    let has_label_selector = params.get("labelSelector").is_some_and(|s| !s.is_empty());

    // Fast path: no selectors
    if !has_field_selector && !has_label_selector {
        return Ok(());
    }

    let field_selector = if has_field_selector {
        Some(parse_field_selector(
            params.get("fieldSelector").unwrap(),
            rt,
        )?)
    } else {
        None
    };

    let label_selector = if has_label_selector {
        Some(
            LabelSelector::parse(params.get("labelSelector").unwrap())
                .map_err(|e| kubernetes_rs_common::Error::BadRequest(e.to_string()))?,
        )
    } else {
        None
    };

    // Single pass: serialize each resource once, apply both selectors
    resources.retain(|resource| {
        let resource_json = serde_json::to_value(resource).unwrap_or_default();

        if let Some(ref fs) = field_selector {
            if !fs.is_empty() && !field_selector_matches(fs, rt, &resource_json) {
                return false;
            }
        }

        if let Some(ref ls) = label_selector {
            if !ls.is_empty() && !ls.matches_resource(&resource_json) {
                return false;
            }
        }

        true
    });

    Ok(())
}

#[cfg(test)]
mod malformed_selector_tests {
    use super::*;
    use kubernetes_rs_common::field_label::ResourceType;

    /// `fields.ParseSelector` failures are `errors.NewBadRequest`
    /// (`endpoints/handlers/get.go:212-220`), never a 422 `Invalid`.
    #[test]
    fn malformed_field_selector_is_bad_request() {
        let rt = ResourceType::new("", "v1", "Pod");
        let err = parse_field_selector("metadata.name", rt).unwrap_err();
        assert!(matches!(err, kubernetes_rs_common::Error::BadRequest(_)));

        let params = HashMap::from([("fieldSelector".to_string(), "metadata.name".to_string())]);
        let mut items: Vec<serde_json::Value> = vec![];
        let err = apply_custom_resource_selectors(&mut items, &params).unwrap_err();
        assert!(matches!(err, kubernetes_rs_common::Error::BadRequest(_)));
    }
}

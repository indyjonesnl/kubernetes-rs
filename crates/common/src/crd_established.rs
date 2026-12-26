//! `IsCRDConditionTrue(crd, Established)` over a stored CRD document
//! (apiextensions-apiserver pkg/apihelpers/helpers.go).

/// customresource_discovery_controller.go `sync` skips every CRD that is not
/// Established, so its group/versions/resources are not in discovery:
///
/// ```go
/// if !apiextensionshelpers.IsCRDConditionTrue(crd, apiextensionsv1.Established) {
///     continue
/// }
/// ```
pub fn crd_established(crd: &serde_json::Value) -> bool {
    crd_condition_true(crd, "Established")
}

/// `IsCRDConditionTrue(crd, conditionType)`.
pub fn crd_condition_true(crd: &serde_json::Value, condition: &str) -> bool {
    crd.pointer("/status/conditions")
        .and_then(|c| c.as_array())
        .is_some_and(|cs| {
            cs.iter().any(|c| {
                c.get("type").and_then(|t| t.as_str()) == Some(condition)
                    && c.get("status").and_then(|t| t.as_str()) == Some("True")
            })
        })
}

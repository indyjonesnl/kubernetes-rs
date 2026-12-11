//! Conversion webhook support for Custom Resource Definitions
//!
//! This module implements Kubernetes-compatible conversion webhooks that allow
//! automatic conversion between different versions of custom resources.

use kubernetes_rs_common::resources::{
    CustomResource, CustomResourceDefinition, WebhookClientConfig,
};
use kubernetes_rs_common::Result;
use kubernetes_rs_storage::Storage;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, info};

/// ConversionReview is the request/response object for conversion webhooks
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConversionReview {
    pub api_version: String,
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request: Option<ConversionRequest>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub response: Option<ConversionResponse>,
}

/// ConversionRequest describes the conversion request
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConversionRequest {
    /// UID is an identifier for the conversion request
    pub uid: String,
    /// DesiredAPIVersion is the version to convert to.
    ///
    /// Wire field is `desiredAPIVersion` (uppercase `API`), matching the
    /// upstream apiextensions.k8s.io/v1 `ConversionRequest` schema —
    /// `staging/src/k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1/types.go`.
    #[serde(rename = "desiredAPIVersion")]
    pub desired_api_version: String,
    /// Objects is the list of custom resources to convert.
    ///
    /// Tolerate an explicit `null` on deserialize: webhook responses echo the
    /// request with `objects: null`, and we only read the `response` field, so a
    /// null here must not fail the whole parse.
    #[serde(
        default,
        deserialize_with = "kubernetes_rs_common::serde_helpers::null_default"
    )]
    pub objects: Vec<serde_json::Value>,
}

/// ConversionResponse describes the conversion response
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConversionResponse {
    /// UID echoes the request UID
    pub uid: String,
    /// ConvertedObjects is the list of converted custom resources
    pub converted_objects: Vec<serde_json::Value>,
    /// Result indicates whether the conversion succeeded
    pub result: ConversionResult,
}

/// ConversionResult indicates the success or failure of a conversion
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConversionResult {
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<i32>,
}

impl ConversionResult {
    pub fn success() -> Self {
        Self {
            status: "Success".to_string(),
            message: None,
            reason: None,
            code: None,
        }
    }

    pub fn failure(message: String) -> Self {
        Self {
            status: "Failure".to_string(),
            message: Some(message),
            reason: Some("ConversionError".to_string()),
            code: Some(500),
        }
    }
}

/// Conversion webhook client
pub struct ConversionWebhookClient {}

impl ConversionWebhookClient {
    /// Create a new conversion webhook client
    pub fn new() -> Self {
        Self {}
    }

    /// Convert custom resources using a webhook
    pub async fn convert<S: Storage>(
        &self,
        crd: &CustomResourceDefinition,
        objects: Vec<CustomResource>,
        desired_version: &str,
        storage: &Arc<S>,
    ) -> Result<Vec<CustomResource>> {
        // Check if conversion is enabled
        let conversion = crd.spec.conversion.as_ref().ok_or_else(|| {
            kubernetes_rs_common::Error::InvalidResource(
                "Conversion not configured for CRD".to_string(),
            )
        })?;

        // Get webhook configuration
        let webhook = conversion.webhook.as_ref().ok_or_else(|| {
            kubernetes_rs_common::Error::InvalidResource(
                "Webhook conversion strategy requires webhook configuration".to_string(),
            )
        })?;

        // `webhookConverter`'s client (apiextensions-apiserver
        // pkg/apiserver/conversion/webhook_converter.go) is
        // `ClientManager.HookClient`: a service is dialed at the address
        // `ServiceResolver.ResolveEndpoint` returns, through the egress
        // selector's `Cluster` lookup; a URL through `ControlPlane`.
        let target = self.build_webhook_target(&webhook.client_config)?;
        let target =
            kubernetes_rs_admission_webhook::AdmissionWebhookClient::resolve_webhook_target(
                target, storage,
            )
            .await;
        let url = target.url.clone();

        info!(
            "Calling conversion webhook at {} for CRD {} to version {}",
            url, crd.metadata.name, desired_version
        );

        // Prepare conversion request
        let request = ConversionRequest {
            uid: uuid::Uuid::new_v4().to_string(),
            desired_api_version: format!("{}/{}", crd.spec.group, desired_version),
            objects: objects
                .iter()
                .map(|obj| serde_json::to_value(obj).unwrap())
                .collect(),
        };

        let review = ConversionReview {
            api_version: "apiextensions.k8s.io/v1".to_string(),
            kind: "ConversionReview".to_string(),
            request: Some(request.clone()),
            response: None,
        };

        // `caBundle` is `[]byte`, base64 on the wire.
        let ca_data = webhook.client_config.ca_bundle.as_ref().map(|ca_b64| {
            use base64::Engine;
            base64::engine::general_purpose::STANDARD
                .decode(ca_b64)
                .unwrap_or_else(|_| ca_b64.as_bytes().to_vec())
        });

        // Call webhook
        debug!("Sending conversion request: {:?}", review);

        // A failed conversion webhook is a hard error (surfaced as 500) — it must
        // NOT silently pass through the stored objects unconverted, which would
        // serve the wrong apiVersion than the client requested.
        let body = serde_json::to_vec(&review).map_err(|e| {
            kubernetes_rs_common::Error::Internal(format!(
                "failed to encode conversion request: {e}"
            ))
        })?;
        let response = kubernetes_rs_admission_webhook::transport::transport()
            .post_json(
                kubernetes_rs_admission_webhook::transport::WebhookHttpRequest {
                    target: &target,
                    body,
                    timeout: Duration::from_secs(30),
                    ca_bundle: ca_data.as_deref(),
                },
            )
            .await
            .map_err(|e| {
                kubernetes_rs_common::Error::Network(format!(
                    "Conversion webhook {url} unreachable: {}",
                    e.message
                ))
            })?;

        if !(200..300).contains(&response.status) {
            return Err(kubernetes_rs_common::Error::Network(format!(
                "Conversion webhook {url} returned status {}",
                response.status
            )));
        }

        // Parse with a universal deserializer: K8s webhooks (notably the e2e
        // CRD conversion webhook) may reply with YAML rather than JSON, and the
        // upstream apiserver tolerates both. serde_yaml accepts JSON too (JSON
        // is a YAML subset), so it covers both content types.
        let body = String::from_utf8_lossy(&response.body).into_owned();
        let review_response: ConversionReview = serde_yaml::from_str(&body).map_err(|e| {
            kubernetes_rs_common::Error::Network(format!("Failed to parse webhook response: {e}"))
        })?;

        debug!("Received conversion response: {:?}", review_response);

        // Extract response
        let conv_response = review_response.response.ok_or_else(|| {
            kubernetes_rs_common::Error::Network(
                "Webhook response missing response field".to_string(),
            )
        })?;

        // Check result
        if conv_response.result.status != "Success" {
            return Err(kubernetes_rs_common::Error::Network(format!(
                "Conversion failed: {}",
                conv_response
                    .result
                    .message
                    .unwrap_or_else(|| "Unknown error".to_string())
            )));
        }

        // Deserialize converted objects
        let converted_objects: Vec<CustomResource> = conv_response
            .converted_objects
            .into_iter()
            .map(serde_json::from_value)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| {
                kubernetes_rs_common::Error::Network(format!(
                    "Failed to deserialize converted objects: {}",
                    e
                ))
            })?;

        info!(
            "Successfully converted {} objects to version {}",
            converted_objects.len(),
            desired_version
        );

        Ok(converted_objects)
    }

    /// `hookClientConfig` (util/webhook/client.go): see
    /// [`kubernetes_rs_admission_webhook::AdmissionWebhookClient::build_webhook_target`].
    pub fn build_webhook_target(
        &self,
        config: &WebhookClientConfig,
    ) -> Result<kubernetes_rs_admission_webhook::transport::WebhookTarget> {
        kubernetes_rs_admission_webhook::AdmissionWebhookClient::new().build_webhook_target(config)
    }
}

impl Default for ConversionWebhookClient {
    fn default() -> Self {
        Self::new()
    }
}

/// Convert a custom resource to a different version.
///
/// Mirrors the upstream apiextensions-apiserver behavior:
/// - If the stored object is already at `target_version`, return it as-is.
/// - If `spec.conversion` is unset, default to `None` strategy (no schema change,
///   just rewrite `apiVersion`).
/// - For `None` strategy, rewrite the `apiVersion` field on the wire object.
/// - For `Webhook` strategy, POST a `ConversionReview` to the configured
///   webhook URL and return the converted object from the response.
pub async fn convert_custom_resource<S: Storage>(
    crd: &CustomResourceDefinition,
    resource: CustomResource,
    target_version: &str,
    storage: &Arc<S>,
) -> Result<CustomResource> {
    convert_custom_resources(crd, vec![resource], target_version, storage)
        .await
        .map(|mut v| v.remove(0))
}

/// Batch version of [`convert_custom_resource`] — converts a list of CRs in a
/// single ConversionReview round-trip when the strategy is Webhook.
pub async fn convert_custom_resources<S: Storage>(
    crd: &CustomResourceDefinition,
    resources: Vec<CustomResource>,
    target_version: &str,
    storage: &Arc<S>,
) -> Result<Vec<CustomResource>> {
    if resources.is_empty() {
        return Ok(resources);
    }

    // Default strategy is None when spec.conversion — or its strategy — is
    // unset, matching `SetDefaults_CustomResourceDefinitionSpec`
    // (`apiextensions/v1/defaults.go:48-52`).
    let strategy = crd
        .spec
        .conversion
        .as_ref()
        .and_then(|c| c.strategy.clone())
        .unwrap_or(kubernetes_rs_common::resources::ConversionStrategyType::None);

    match strategy {
        kubernetes_rs_common::resources::ConversionStrategyType::None
        | kubernetes_rs_common::resources::ConversionStrategyType::Unknown(_) => {
            // An unknown strategy is refused at admission (validateEnumStrings,
            // validation.go:617); treat any stored one like None.
            // No conversion - just update the API version on objects that need it.
            let target_api_version = format!("{}/{}", crd.spec.group, target_version);
            Ok(resources
                .into_iter()
                .map(|mut r| {
                    if extract_version(&r.api_version) != target_version {
                        r.api_version = target_api_version.clone();
                    }
                    r
                })
                .collect())
        }
        kubernetes_rs_common::resources::ConversionStrategyType::Webhook => {
            // Webhook strategy: only objects whose stored version differs from
            // the target need to round-trip through the webhook. Preserve
            // input order when stitching converted objects back into the result.
            let mut needs_idx: Vec<usize> = Vec::new();
            let mut needs_obj: Vec<CustomResource> = Vec::new();
            let mut passthrough: Vec<(usize, CustomResource)> = Vec::new();
            for (i, r) in resources.into_iter().enumerate() {
                if extract_version(&r.api_version) == target_version {
                    passthrough.push((i, r));
                } else {
                    needs_idx.push(i);
                    needs_obj.push(r);
                }
            }

            let converted = if needs_obj.is_empty() {
                Vec::new()
            } else {
                ConversionWebhookClient::new()
                    .convert(crd, needs_obj, target_version, storage)
                    .await?
            };

            let mut indexed: Vec<(usize, CustomResource)> = passthrough;
            indexed.extend(needs_idx.into_iter().zip(converted));
            indexed.sort_by_key(|(i, _)| *i);
            Ok(indexed.into_iter().map(|(_, r)| r).collect())
        }
    }
}

/// Extract version from API version string (e.g., "stable.example.com/v1" -> "v1")
pub fn extract_version(api_version: &str) -> &str {
    api_version.split('/').next_back().unwrap_or(api_version)
}

/// [`EquivalenceProvider`] over the served versions of CustomResourceDefinitions
/// (`EquivalentResourcesFor` / `KindFor` / `ConvertToGVK` for CRs), installed
/// for admission webhooks' `matchPolicy: Equivalent`
/// (generic/webhook.go `ShouldCallHook`).
pub struct CrdEquivalence<S: Storage> {
    pub storage: Arc<S>,
}

impl<S: Storage + 'static> CrdEquivalence<S> {
    /// A storage error is an error, not an empty CRD list: it must not turn
    /// into "no equivalents" and silently skip a webhook.
    async fn crds(&self) -> std::result::Result<Vec<CustomResourceDefinition>, String> {
        self.storage
            .list::<CustomResourceDefinition>("/registry/customresourcedefinitions/")
            .await
            .map_err(|e| format!("unable to list CustomResourceDefinitions: {e}"))
    }
}

impl<S: Storage + 'static> kubernetes_rs_admission_webhook::equivalent::EquivalenceProvider
    for CrdEquivalence<S>
{
    fn equivalents<'a>(
        &'a self,
        r: &'a kubernetes_rs_common::admission::GroupVersionResource,
    ) -> kubernetes_rs_admission_webhook::equivalent::EquivFuture<
        'a,
        std::result::Result<
            Vec<(
                kubernetes_rs_common::admission::GroupVersionResource,
                kubernetes_rs_common::admission::GroupVersionKind,
            )>,
            String,
        >,
    > {
        use kubernetes_rs_common::admission::{GroupVersionKind, GroupVersionResource};
        Box::pin(async move {
            let Some(crd) = self
                .crds()
                .await?
                .into_iter()
                .find(|c| c.spec.group == r.group && c.spec.names.plural == r.resource)
            else {
                return Ok(builtin_equivalents(r));
            };
            Ok(crd
                .spec
                .versions
                .iter()
                .filter(|v| v.served && v.name != r.version)
                .map(|v| {
                    (
                        GroupVersionResource {
                            group: r.group.clone(),
                            version: v.name.clone(),
                            resource: r.resource.clone(),
                        },
                        GroupVersionKind {
                            group: r.group.clone(),
                            version: v.name.clone(),
                            kind: crd.spec.names.kind.clone(),
                        },
                    )
                })
                .collect())
        })
    }

    fn convert<'a>(
        &'a self,
        object: serde_json::Value,
        to: &'a kubernetes_rs_common::admission::GroupVersionKind,
    ) -> kubernetes_rs_admission_webhook::equivalent::EquivFuture<
        'a,
        std::result::Result<serde_json::Value, String>,
    > {
        Box::pin(async move {
            let Some(crd) = self
                .crds()
                .await?
                .into_iter()
                .find(|c| c.spec.group == to.group && c.spec.names.kind == to.kind)
            else {
                return builtin_convert(object, to);
            };
            let cr: CustomResource = serde_json::from_value(object).map_err(|e| e.to_string())?;
            let out = convert_custom_resource(&crd, cr, &to.version, &self.storage)
                .await
                .map_err(|e| e.to_string())?;
            serde_json::to_value(out).map_err(|e| e.to_string())
        })
    }
}

/// Built-in resources whose served versions share one schema, so the
/// equivalent version is the same object under another `apiVersion`
/// (upstream converts through the scheme's generated conversion functions,
/// which for these types are field-for-field). Versions whose schemas differ
/// (autoscaling v1/v2 HPA, resource.k8s.io v1/v1alpha3, ...) are left out:
/// without a real conversion they stay Exact rather than send a mangled object.
const SAME_SCHEMA_BUILTINS: &[(&str, &str)] = &[
    (
        "admissionregistration.k8s.io",
        "validatingadmissionpolicies",
    ),
    (
        "admissionregistration.k8s.io",
        "validatingadmissionpolicybindings",
    ),
    ("admissionregistration.k8s.io", "mutatingadmissionpolicies"),
    (
        "admissionregistration.k8s.io",
        "mutatingadmissionpolicybindings",
    ),
    ("certificates.k8s.io", "clustertrustbundles"),
];

/// `EquivalentResourcesFor` + `KindFor` for the allow-listed built-ins, from
/// the served group versions.
fn builtin_equivalents(
    r: &kubernetes_rs_common::admission::GroupVersionResource,
) -> Vec<(
    kubernetes_rs_common::admission::GroupVersionResource,
    kubernetes_rs_common::admission::GroupVersionKind,
)> {
    use kubernetes_rs_common::admission::{GroupVersionKind, GroupVersionResource};
    if !SAME_SCHEMA_BUILTINS.contains(&(r.group.as_str(), r.resource.as_str())) {
        return Vec::new();
    }
    kubernetes_rs_discovery::registered_kinds()
        .into_iter()
        .filter(|k| {
            k.subresource.is_empty()
                && k.group == r.group
                && k.resource == r.resource
                && k.version != r.version
        })
        .map(|k| {
            (
                GroupVersionResource {
                    group: k.group.clone(),
                    version: k.version.clone(),
                    resource: k.resource.clone(),
                },
                GroupVersionKind {
                    group: k.kind_group,
                    version: k.kind_version,
                    kind: k.kind,
                },
            )
        })
        .collect()
}

/// Convert an allow-listed built-in by rewriting its `apiVersion`.
fn builtin_convert(
    mut object: serde_json::Value,
    to: &kubernetes_rs_common::admission::GroupVersionKind,
) -> std::result::Result<serde_json::Value, String> {
    let known = kubernetes_rs_discovery::registered_kinds()
        .into_iter()
        .any(|k| {
            k.subresource.is_empty()
                && k.kind_group == to.group
                && k.kind_version == to.version
                && k.kind == to.kind
                && SAME_SCHEMA_BUILTINS.contains(&(k.group.as_str(), k.resource.as_str()))
        });
    if !known {
        return Err(format!("unable to convert to {}: unknown kind", to.kind));
    }
    let api_version = if to.group.is_empty() {
        to.version.clone()
    } else {
        format!("{}/{}", to.group, to.version)
    };
    object["apiVersion"] = serde_json::Value::String(api_version);
    Ok(object)
}

#[cfg(test)]
mod equivalence_tests {
    use super::*;
    use kubernetes_rs_common::admission::{GroupVersionKind, GroupVersionResource};

    #[test]
    fn built_in_equivalents_are_other_served_versions_of_same_schema_types() {
        let r = GroupVersionResource {
            group: "admissionregistration.k8s.io".into(),
            version: "v1".into(),
            resource: "validatingadmissionpolicies".into(),
        };
        let eq = builtin_equivalents(&r);
        assert!(eq
            .iter()
            .all(|(g, k)| g.version != "v1" && k.kind == "ValidatingAdmissionPolicy"));
        // pods have no other version.
        let pods = GroupVersionResource {
            group: String::new(),
            version: "v1".into(),
            resource: "pods".into(),
        };
        assert!(builtin_equivalents(&pods).is_empty());
        if let Some((_, k)) = eq.first() {
            let out = builtin_convert(
                serde_json::json!({"apiVersion": "admissionregistration.k8s.io/v1", "kind": k.kind}),
                k,
            )
            .unwrap();
            assert_eq!(
                out["apiVersion"],
                format!("admissionregistration.k8s.io/{}", k.version)
            );
        }
        let bad = GroupVersionKind {
            group: String::new(),
            version: "v1".into(),
            kind: "Pod".into(),
        };
        assert!(builtin_convert(serde_json::json!({}), &bad).is_err());
    }
}

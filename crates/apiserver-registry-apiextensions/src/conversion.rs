//! Conversion webhook support for Custom Resource Definitions
//!
//! This module implements Kubernetes-compatible conversion webhooks that allow
//! automatic conversion between different versions of custom resources.

use crate::conversion_metrics::ConversionWebhookFailure;
use kubernetes_rs_common::resources::{
    CustomResource, CustomResourceDefinition, WebhookClientConfig,
};
use kubernetes_rs_common::Result;
use kubernetes_rs_storage::Storage;
use kubernetes_rs_validation::objectmeta::validate_annotations;
use kubernetes_rs_validation_base::field::Path;
use kubernetes_rs_validation_base::metav1::validate_labels;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::{Duration, Instant};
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
    /// UID echoes the request UID (a v1beta1 webhook need not).
    #[serde(default)]
    pub uid: String,
    /// ConvertedObjects is the list of converted custom resources
    #[serde(
        default,
        deserialize_with = "kubernetes_rs_common::serde_helpers::null_default"
    )]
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

/// `getConvertedObjectsFromResponse` (webhook_converter.go). A v1beta1
/// response is not checked for GVK or UID, as upstream.
fn converted_objects(
    review: ConversionReview,
    review_version: &str,
    uid: &str,
) -> std::result::Result<Vec<serde_json::Value>, String> {
    let v1 = review_version == "v1";
    if v1 && (review.api_version != "apiextensions.k8s.io/v1" || review.kind != "ConversionReview")
    {
        return Err(format!(
            "expected webhook response of apiextensions.k8s.io/v1, Kind=ConversionReview, got {}, Kind={}",
            review.api_version, review.kind
        ));
    }
    let response = review.response.ok_or("no response provided")?;
    if v1 && response.uid != uid {
        return Err(format!(
            "expected response.uid={uid:?}, got {:?}",
            response.uid
        ));
    }
    if response.result.status != "Success" {
        return Err(match response.result.message {
            Some(message) if !message.is_empty() => message,
            _ => format!(
                "response.result.status was '{}', not 'Success'",
                response.result.status
            ),
        });
    }
    Ok(response.converted_objects)
}

/// The per-object checks of `webhookConverter.Convert`, then
/// `validateConvertedObject` and `restoreObjectMeta`: the webhook may change
/// the labels and annotations, nothing else in `metadata`.
fn accept_converted(
    original: &CustomResource,
    value: serde_json::Value,
    desired_api_version: &str,
) -> std::result::Result<CustomResource, String> {
    let mut converted: CustomResource = serde_json::from_value(value).map_err(|e| e.to_string())?;
    if converted.api_version != desired_api_version {
        return Err(format!(
            "invalid groupVersion (expected {desired_api_version}, received {})",
            converted.api_version
        ));
    }
    if converted.kind != original.kind {
        return Err(format!(
            "invalid kind (expected {}, received {})",
            original.kind, converted.kind
        ));
    }
    let (was, is) = (&original.metadata, &converted.metadata);
    for (field, before, after) in [
        ("name", was.name.as_str(), is.name.as_str()),
        (
            "namespace",
            was.namespace.as_deref().unwrap_or(""),
            is.namespace.as_deref().unwrap_or(""),
        ),
        ("UID", was.uid.as_str(), is.uid.as_str()),
    ] {
        if before != after {
            return Err(format!("must have the same {field}: {before} != {after}"));
        }
    }

    let labels = converted.metadata.labels.take();
    let annotations = converted.metadata.annotations.take();
    // Only what the webhook changed is validated.
    if let Some(labels) = labels.as_ref().filter(|&l| Some(l) != was.labels.as_ref()) {
        let errs = validate_labels(labels, &Path::new("metadata").child("labels"));
        if !errs.is_empty() {
            return Err(kubernetes_rs_common::Error::aggregate_message(&errs));
        }
    }
    if let Some(annotations) = annotations
        .as_ref()
        .filter(|&a| Some(a) != was.annotations.as_ref())
    {
        let errs = validate_annotations(annotations, &Path::new("metadata").child("annotation"));
        if !errs.is_empty() {
            return Err(kubernetes_rs_common::Error::aggregate_message(&errs));
        }
    }
    converted.metadata = original.metadata.clone();
    converted.metadata.labels = labels;
    converted.metadata.annotations = annotations;
    Ok(converted)
}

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

        // `createConversionReviewObjects`: the first listed version we know.
        let review_version = webhook
            .conversion_review_versions
            .iter()
            .find(|v| matches!(v.as_str(), "v1" | "v1beta1"))
            .ok_or_else(|| {
                kubernetes_rs_common::Error::Internal(
                    "no supported conversion review versions".to_string(),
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
        let started = Instant::now();
        let gvk = objects
            .first()
            .map(|o| format!("{}, Kind={}", o.api_version, o.kind))
            .unwrap_or_default();
        let request = ConversionRequest {
            uid: uuid::Uuid::new_v4().to_string(),
            desired_api_version: format!("{}/{}", crd.spec.group, desired_version),
            objects: objects
                .iter()
                .map(|obj| serde_json::to_value(obj).unwrap())
                .collect(),
        };

        let review = ConversionReview {
            api_version: format!("apiextensions.k8s.io/{review_version}"),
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
        // converter/webhook.go: an empty `AuthenticationInfoResolver` (no kubeConfigFile).
        let credentials = kubernetes_rs_admission_webhook::auth_info::credentials_for_cluster(
            kubernetes_rs_admission_webhook::transport::Plugin::None,
            &target.credentials_key(),
            &target.exec_cluster(ca_data.as_deref()),
        )
        .map_err(|e| {
            kubernetes_rs_common::Error::Network(format!(
                "Conversion webhook {url}: could not get REST client: {e}"
            ))
        })?;
        let failed = |failure: ConversionWebhookFailure, message: String| {
            crate::conversion_metrics::observe_failure(started.elapsed(), failure);
            kubernetes_rs_common::Error::Network(format!("conversion webhook for {gvk} {message}"))
        };
        use ConversionWebhookFailure::{Call, InvalidConvertedObject, Malformed, Partial};

        let response = kubernetes_rs_admission_webhook::transport::post_json_with_retries(
            kubernetes_rs_admission_webhook::transport::transport().as_ref(),
            kubernetes_rs_admission_webhook::transport::WebhookHttpRequest {
                target: &target,
                body,
                timeout: Duration::from_secs(30),
                ca_bundle: ca_data.as_deref(),
                credentials: &credentials,
            },
        )
        .await
        .map_err(|e| failed(Call, format!("failed: {url} unreachable: {}", e.message)))?;
        credentials.on_unauthorized(response.status);

        if !(200..300).contains(&response.status) {
            return Err(failed(
                Call,
                format!("failed: {url} returned status {}", response.status),
            ));
        }

        // Parse with a universal deserializer: K8s webhooks (notably the e2e
        // CRD conversion webhook) may reply with YAML rather than JSON, and the
        // upstream apiserver tolerates both. serde_yaml accepts JSON too (JSON
        // is a YAML subset), so it covers both content types.
        let body = String::from_utf8_lossy(&response.body).into_owned();
        let review_response: ConversionReview = serde_yaml::from_str(&body)
            .map_err(|e| failed(Call, format!("failed: invalid response: {e}")))?;

        debug!("Received conversion response: {:?}", review_response);

        let converted = converted_objects(review_response, review_version, &request.uid)
            .map_err(|e| failed(Malformed, format!("failed: {e}")))?;

        if converted.len() != objects.len() {
            return Err(failed(
                Partial,
                format!(
                    "returned {} objects, expected {}",
                    converted.len(),
                    objects.len()
                ),
            ));
        }

        let converted_objects = objects
            .iter()
            .zip(converted)
            .enumerate()
            .map(|(i, (original, value))| {
                accept_converted(original, value, &request.desired_api_version).map_err(|e| {
                    failed(
                        InvalidConvertedObject,
                        format!("returned invalid converted object at index {i}: {e}"),
                    )
                })
            })
            .collect::<Result<Vec<_>>>()?;

        crate::conversion_metrics::observe_success(started.elapsed());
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
                // `objCount == 0` is a success too.
                crate::conversion_metrics::observe_success(Duration::ZERO);
                Vec::new()
            } else {
                // `converterMetric.Convert` (conversion/metrics.go).
                let from = extract_version(&needs_obj[0].api_version).to_string();
                let started = Instant::now();
                let converted = ConversionWebhookClient::new()
                    .convert(crd, needs_obj, target_version, storage)
                    .await;
                crate::conversion_metrics::observe_crd_conversion(
                    &crd.metadata.name,
                    &from,
                    target_version,
                    converted.is_ok(),
                    started.elapsed(),
                );
                converted?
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
        subresource: &'a str,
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
                return Ok(builtin_equivalents(r, subresource));
            };
            // customresource_handler.go:762-769 RegisterKindFor: "" and
            // "status" -> the CRD's kind (status only when the version enables
            // it), "scale" -> autoscaling/v1 Scale (only when the version
            // enables it). Any other subresource is not registered, so it has
            // no equivalents.
            Ok(crd
                .spec
                .versions
                .iter()
                .filter(|v| v.served && v.name != r.version)
                .filter_map(|v| {
                    let sub = v.subresources.as_ref();
                    let (group, version, kind) = match subresource {
                        "" => (r.group.clone(), v.name.clone(), crd.spec.names.kind.clone()),
                        "status" if sub.is_some_and(|s| s.status.is_some()) => {
                            (r.group.clone(), v.name.clone(), crd.spec.names.kind.clone())
                        }
                        "scale" if sub.is_some_and(|s| s.scale.is_some()) => {
                            ("autoscaling".into(), "v1".into(), "Scale".into())
                        }
                        _ => return None,
                    };
                    Some((
                        GroupVersionResource {
                            group: r.group.clone(),
                            version: v.name.clone(),
                            resource: r.resource.clone(),
                        },
                        GroupVersionKind {
                            group,
                            version,
                            kind,
                        },
                    ))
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
            // The /scale subresource's object is already autoscaling/v1 Scale
            // (customresource_handler.go:768), so converting it to that kind
            // is the identity (ConvertToGVK to the same GVK).
            if to.group == "autoscaling" && to.version == "v1" && to.kind == "Scale" {
                return Ok(object);
            }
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
/// (resource.k8s.io v1/v1alpha3, ...; HPA is [`HPA`]) are left out:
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

/// The built-in whose served versions differ in schema and have a conversion
/// here (`pkg/apis/autoscaling/v1/conversion.go`).
const HPA: (&str, &str) = ("autoscaling", "horizontalpodautoscalers");

/// `EquivalentResourcesFor` + `KindFor` for the allow-listed built-ins, from
/// the served group versions.
fn builtin_equivalents(
    r: &kubernetes_rs_common::admission::GroupVersionResource,
    subresource: &str,
) -> Vec<(
    kubernetes_rs_common::admission::GroupVersionResource,
    kubernetes_rs_common::admission::GroupVersionKind,
)> {
    use kubernetes_rs_common::admission::{GroupVersionKind, GroupVersionResource};
    let key = (r.group.as_str(), r.resource.as_str());
    if key != HPA && !SAME_SCHEMA_BUILTINS.contains(&key) {
        return Vec::new();
    }
    kubernetes_rs_discovery::registered_kinds()
        .into_iter()
        .filter(|k| {
            k.subresource == subresource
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

/// Convert a built-in of [`builtin_equivalents`]: an HPA between its two
/// schemas, the others by rewriting `apiVersion`.
fn builtin_convert(
    mut object: serde_json::Value,
    to: &kubernetes_rs_common::admission::GroupVersionKind,
) -> std::result::Result<serde_json::Value, String> {
    if to.group == HPA.0 && to.kind == "HorizontalPodAutoscaler" {
        use kubernetes_rs_common::resources::autoscaling_v1::{hpa_v1_to_v2, hpa_v2_to_v1};
        let from = object["apiVersion"].as_str().unwrap_or_default();
        return Ok(match (from, to.version.as_str()) {
            ("autoscaling/v2", "v1") => hpa_v2_to_v1(&object),
            ("autoscaling/v1", "v2") => {
                let mut out = hpa_v1_to_v2(&object);
                out["apiVersion"] = serde_json::json!("autoscaling/v2");
                out
            }
            _ => object,
        });
    }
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

    fn crd_two_versions() -> CustomResourceDefinition {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "apiextensions.k8s.io/v1",
            "kind": "CustomResourceDefinition",
            "metadata": {"name": "widgets.example.com"},
            "spec": {
                "group": "example.com",
                "scope": "Namespaced",
                "names": {"plural": "widgets", "singular": "widget", "kind": "Widget"},
                "versions": [
                    {"name": "v1", "served": true, "storage": true,
                     "schema": {"openAPIV3Schema": {"type": "object"}},
                     "subresources": {"status": {}, "scale": {
                         "specReplicasPath": ".spec.replicas",
                         "statusReplicasPath": ".status.replicas"}}},
                    {"name": "v2", "served": true, "storage": false,
                     "schema": {"openAPIV3Schema": {"type": "object"}},
                     "subresources": {"status": {}, "scale": {
                         "specReplicasPath": ".spec.replicas",
                         "statusReplicasPath": ".status.replicas"}}},
                    {"name": "v3", "served": true, "storage": false,
                     "schema": {"openAPIV3Schema": {"type": "object"}}}
                ]
            }
        }))
        .unwrap()
    }

    /// The real `CrdEquivalence` through a mutating webhook on a `/scale`
    /// request. As upstream (update.go admission runs on the object the
    /// `/scale` REST storage serves; etcd.go `scaleUpdatedObjectInfo`
    /// converts to the CR only afterwards), the request scope's kind is
    /// autoscaling/v1 Scale and the admission object is the Scale, so the
    /// equivalent match to another version's `widgets/scale` hands the
    /// webhook a real Scale, and a patch of `spec.replicas` comes back as a
    /// Scale (the request GVK).
    #[tokio::test]
    async fn real_provider_scale_request_reaches_mutating_webhook_as_scale() {
        use base64::Engine;
        use kubernetes_rs_admission_webhook::AdmissionWebhookManager;
        use kubernetes_rs_common::admission::{
            GroupVersionKind, GroupVersionResource, Operation, UserInfo,
        };
        use kubernetes_rs_storage::MemoryStorage;
        use std::sync::Mutex;

        let seen: Arc<Mutex<Vec<serde_json::Value>>> = Arc::new(Mutex::new(Vec::new()));
        let patch = serde_json::json!([{"op": "replace", "path": "/spec/replicas", "value": 7}]);
        let patch_b64 = base64::engine::general_purpose::STANDARD.encode(patch.to_string());
        let app = axum::Router::new()
            .route(
                "/mutate",
                axum::routing::post(
                    move |axum::extract::State(seen): axum::extract::State<
                        Arc<Mutex<Vec<serde_json::Value>>>,
                    >,
                          axum::Json(review): axum::Json<serde_json::Value>| {
                        let patch_b64 = patch_b64.clone();
                        async move {
                            let req = review["request"].clone();
                            let uid = req["uid"].clone();
                            seen.lock().unwrap().push(req);
                            axum::Json(serde_json::json!({
                                "apiVersion": "admission.k8s.io/v1",
                                "kind": "AdmissionReview",
                                "response": {"uid": uid, "allowed": true,
                                    "patchType": "JSONPatch", "patch": patch_b64}
                            }))
                        }
                    },
                ),
            )
            .with_state(seen.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app.into_make_service()).await;
        });

        let storage = Arc::new(MemoryStorage::new());
        storage
            .create(
                "/registry/customresourcedefinitions/widgets.example.com",
                &crd_two_versions(),
            )
            .await
            .unwrap();
        let cfg: kubernetes_rs_common::resources::MutatingWebhookConfiguration =
            serde_json::from_value(serde_json::json!({
                "apiVersion": "admissionregistration.k8s.io/v1",
                "kind": "MutatingWebhookConfiguration",
                "metadata": {"name": "eq"},
                "webhooks": [{
                    "name": "eq.example.com",
                    "clientConfig": {"url": format!("http://{addr}/mutate")},
                    "rules": [{"operations": ["*"], "apiGroups": ["example.com"],
                               "apiVersions": ["v2"], "resources": ["widgets/scale"]}],
                    "failurePolicy": "Fail",
                    "sideEffects": "None",
                    "timeoutSeconds": 5,
                    "admissionReviewVersions": ["v1"]
                }]
            }))
            .unwrap();
        storage
            .create("/registry/mutatingwebhookconfigurations/eq", &cfg)
            .await
            .unwrap();

        let manager = AdmissionWebhookManager::new(storage.clone())
            .with_equivalence_provider(Arc::new(CrdEquivalence { storage }));
        let scale = serde_json::json!({
            "apiVersion": "autoscaling/v1", "kind": "Scale",
            "metadata": {"name": "w", "namespace": "default"},
            "spec": {"replicas": 3}
        });
        let (resp, mutated) = manager
            .run_mutating_webhooks(
                &Operation::Update,
                &GroupVersionKind {
                    group: "autoscaling".into(),
                    version: "v1".into(),
                    kind: "Scale".into(),
                },
                &GroupVersionResource {
                    group: "example.com".into(),
                    version: "v1".into(),
                    resource: "widgets/scale".into(),
                },
                Some("default"),
                "w",
                Some(scale.clone()),
                Some(scale),
                &UserInfo {
                    username: "u".into(),
                    uid: "1".into(),
                    groups: vec![],
                    extra: Default::default(),
                },
            )
            .await
            .unwrap();
        server.abort();
        assert!(resp.is_allowed());
        let seen = seen.lock().unwrap();
        assert_eq!(
            seen.len(),
            1,
            "webhook must be called through the equivalent"
        );
        assert_eq!(seen[0]["kind"]["group"], "autoscaling");
        assert_eq!(seen[0]["kind"]["kind"], "Scale");
        assert_eq!(seen[0]["resource"]["version"], "v2");
        assert_eq!(seen[0]["subResource"], "scale");
        assert_eq!(seen[0]["object"]["apiVersion"], "autoscaling/v1");
        assert_eq!(seen[0]["object"]["kind"], "Scale");
        assert_eq!(seen[0]["oldObject"]["kind"], "Scale");
        let m = mutated.expect("mutated");
        assert_eq!(m["kind"], "Scale");
        assert_eq!(m["apiVersion"], "autoscaling/v1");
        assert_eq!(m["spec"]["replicas"], 7);
    }

    /// customresource_handler.go:762-769 RegisterKindFor + generic/webhook.go
    /// `KindFor(equivalent, attr.GetSubresource())`: scale is autoscaling/v1
    /// Scale, status the CRD kind, and only versions that enable the
    /// subresource are equivalents for it.
    #[tokio::test]
    async fn crd_equivalent_kind_is_subresource_aware() {
        use kubernetes_rs_admission_webhook::equivalent::EquivalenceProvider;
        use kubernetes_rs_common::admission::GroupVersionResource;
        use kubernetes_rs_storage::MemoryStorage;
        let storage = Arc::new(MemoryStorage::new());
        let crd = crd_two_versions();
        storage
            .create(
                "/registry/customresourcedefinitions/widgets.example.com",
                &crd,
            )
            .await
            .unwrap();
        let p = CrdEquivalence { storage };
        let r = GroupVersionResource {
            group: "example.com".into(),
            version: "v1".into(),
            resource: "widgets".into(),
        };
        let main = p.equivalents(&r, "").await.unwrap();
        assert_eq!(
            main.iter()
                .map(|(g, k)| (g.version.as_str(), k.kind.as_str(), k.group.as_str()))
                .collect::<Vec<_>>(),
            vec![
                ("v2", "Widget", "example.com"),
                ("v3", "Widget", "example.com")
            ]
        );
        let status = p.equivalents(&r, "status").await.unwrap();
        assert_eq!(status.len(), 1);
        assert_eq!(status[0].1.kind, "Widget");
        let scale = p.equivalents(&r, "scale").await.unwrap();
        assert_eq!(scale.len(), 1);
        assert_eq!(scale[0].0.version, "v2");
        assert_eq!(
            (
                scale[0].1.group.as_str(),
                scale[0].1.version.as_str(),
                scale[0].1.kind.as_str()
            ),
            ("autoscaling", "v1", "Scale")
        );
        assert!(p.equivalents(&r, "bogus").await.unwrap().is_empty());
        // Converting a Scale object to the Scale kind is the identity.
        let obj = serde_json::json!({"apiVersion": "autoscaling/v1", "kind": "Scale", "spec": {"replicas": 3}});
        assert_eq!(p.convert(obj.clone(), &scale[0].1).await.unwrap(), obj);
    }

    /// generic/webhook.go `ShouldCallHook`: a failed lookup of the equivalent
    /// resources is an internal error, never "no match". A CRD list failing
    /// under the real provider must therefore fail admission instead of
    /// skipping a `matchPolicy: Equivalent` webhook.
    #[tokio::test]
    async fn real_provider_storage_failure_fails_mutating_admission() {
        use kubernetes_rs_admission_webhook::AdmissionWebhookManager;
        use kubernetes_rs_common::admission::{Operation, UserInfo};
        use kubernetes_rs_storage::MemoryStorage;

        let webhooks = Arc::new(MemoryStorage::new());
        let cfg: kubernetes_rs_common::resources::MutatingWebhookConfiguration =
            serde_json::from_value(serde_json::json!({
                "apiVersion": "admissionregistration.k8s.io/v1",
                "kind": "MutatingWebhookConfiguration",
                "metadata": {"name": "eq"},
                "webhooks": [{
                    "name": "eq.example.com",
                    "clientConfig": {"url": "http://127.0.0.1:1/mutate"},
                    "rules": [{"operations": ["*"], "apiGroups": ["example.com"],
                               "apiVersions": ["v2"], "resources": ["widgets"]}],
                    "failurePolicy": "Ignore",
                    "sideEffects": "None",
                    "admissionReviewVersions": ["v1"]
                }]
            }))
            .unwrap();
        webhooks
            .create("/registry/mutatingwebhookconfigurations/eq", &cfg)
            .await
            .unwrap();
        let crds = Arc::new(MemoryStorage::new());
        crds.inject_list_errors(1);

        let manager = AdmissionWebhookManager::new(webhooks)
            .with_equivalence_provider(Arc::new(CrdEquivalence { storage: crds }));
        let widget = serde_json::json!({
            "apiVersion": "example.com/v1", "kind": "Widget",
            "metadata": {"name": "w", "namespace": "default"}
        });
        let err = manager
            .run_mutating_webhooks(
                &Operation::Create,
                &GroupVersionKind {
                    group: "example.com".into(),
                    version: "v1".into(),
                    kind: "Widget".into(),
                },
                &GroupVersionResource {
                    group: "example.com".into(),
                    version: "v1".into(),
                    resource: "widgets".into(),
                },
                Some("default"),
                "w",
                Some(widget),
                None,
                &UserInfo {
                    username: "u".into(),
                    uid: "1".into(),
                    groups: vec![],
                    extra: Default::default(),
                },
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("unable to determine equivalent resources of widgets")
                && err.contains("unable to list CustomResourceDefinitions"),
            "{err}"
        );
    }

    use kubernetes_rs_common::admission::{GroupVersionKind, GroupVersionResource};

    /// `autoscaling` v1 and v2 HPAs are equivalents of each other, converted by
    /// `pkg/apis/autoscaling/{v1,v2}/conversion.go`.
    #[test]
    fn hpa_versions_are_equivalent_and_converted() {
        let v1 = GroupVersionResource {
            group: "autoscaling".into(),
            version: "v1".into(),
            resource: "horizontalpodautoscalers".into(),
        };
        for subresource in ["", "status"] {
            let eq = builtin_equivalents(&v1, subresource);
            assert_eq!(eq.len(), 1, "{subresource:?}");
            assert_eq!(eq[0].0.version, "v2");
            assert_eq!(eq[0].1.kind, "HorizontalPodAutoscaler");
        }
        let to = |version: &str| GroupVersionKind {
            group: "autoscaling".into(),
            version: version.into(),
            kind: "HorizontalPodAutoscaler".into(),
        };
        let object = serde_json::json!({
            "apiVersion": "autoscaling/v1", "kind": "HorizontalPodAutoscaler",
            "spec": {"maxReplicas": 3, "targetCPUUtilizationPercentage": 60}
        });
        let v2 = builtin_convert(object.clone(), &to("v2")).unwrap();
        assert_eq!(v2["apiVersion"], "autoscaling/v2");
        assert_eq!(
            v2["spec"]["metrics"][0]["resource"]["target"]["averageUtilization"],
            60
        );
        let back = builtin_convert(v2, &to("v1")).unwrap();
        assert_eq!(back["apiVersion"], "autoscaling/v1");
        assert_eq!(back["spec"]["targetCPUUtilizationPercentage"], 60);
        // Already in the wanted version.
        assert_eq!(builtin_convert(object.clone(), &to("v1")).unwrap(), object);
    }

    #[test]
    fn built_in_equivalents_are_other_served_versions_of_same_schema_types() {
        let r = GroupVersionResource {
            group: "admissionregistration.k8s.io".into(),
            version: "v1".into(),
            resource: "validatingadmissionpolicies".into(),
        };
        let eq = builtin_equivalents(&r, "");
        assert!(eq
            .iter()
            .all(|(g, k)| g.version != "v1" && k.kind == "ValidatingAdmissionPolicy"));
        // pods have no other version.
        let pods = GroupVersionResource {
            group: String::new(),
            version: "v1".into(),
            resource: "pods".into(),
        };
        assert!(builtin_equivalents(&pods, "").is_empty());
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

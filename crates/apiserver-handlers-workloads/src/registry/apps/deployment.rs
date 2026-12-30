//! Deployment strategies and storage — port of
//! `pkg/registry/apps/deployment/strategy.go` and
//! `pkg/registry/apps/deployment/storage/storage.go`.

use std::num::IntErrorKind;
use std::sync::Arc;

use kubernetes_rs_common::equality::semantic_equal;
use kubernetes_rs_common::pod_warnings::get_warnings_for_pod_template;
use kubernetes_rs_common::resources::deployment::DEPRECATED_ROLLBACK_TO;
use kubernetes_rs_common::resources::{
    Deployment, DeploymentStatus, Scale, ScaleSpec, ScaleStatus,
};
use kubernetes_rs_common::types::{ObjectMeta, TypeMeta};
use kubernetes_rs_storage::StorageBackend;
use kubernetes_rs_validation::apps::{
    validate_deployment, validate_deployment_status_update, validate_deployment_update,
};
use kubernetes_rs_validation_base::field::{go_quote, ErrorList, Path};
use kubernetes_rs_validation_base::metav1::is_dns1123_label;

use kubernetes_rs_apiserver_registry::generic::Store;
use kubernetes_rs_apiserver_registry::rest::{
    GarbageCollectionPolicy, GroupResource, NamespaceScopedStrategy, RequestContext,
    RestCreateStrategy, RestDeleteStrategy, RestUpdateStrategy,
};
use kubernetes_rs_apiserver_registry::scale::{Scalable, ScaleRest};
use kubernetes_rs_common::fieldmanager::ResetFields;

/// The v1 defaulting a decoded Deployment goes through: `SetDefaults_Deployment`
/// (pkg/apis/apps/v1/defaults.go:38-73) and the pod template's defaults.
pub fn convert_to_internal(deployment: &mut Deployment) {
    kubernetes_rs_apiserver_defaults::defaults::apply_deployment_defaults(deployment);
}

/// The rollback annotation half of `Convert_v1_Deployment_To_apps_Deployment`
/// (pkg/apis/apps/v1/conversion.go:39-60) and back (:62-80): the revision must
/// parse as an int64 and is written back in canonical form; an empty value is
/// no `rollbackTo`, so the annotation goes.
pub fn convert_rollback_annotation(deployment: &mut Deployment) -> std::result::Result<(), String> {
    let Some(annotations) = deployment.metadata.annotations.as_mut() else {
        return Ok(());
    };
    let Some(revision) = annotations.get_mut(DEPRECATED_ROLLBACK_TO) else {
        return Ok(());
    };
    if revision.is_empty() {
        annotations.remove(DEPRECATED_ROLLBACK_TO);
        return Ok(());
    }
    let parsed: i64 = revision.parse().map_err(|e: std::num::ParseIntError| {
        let reason = match e.kind() {
            IntErrorKind::PosOverflow | IntErrorKind::NegOverflow => "value out of range",
            _ => "invalid syntax",
        };
        format!(
            "failed to parse annotation[{DEPRECATED_ROLLBACK_TO}]={revision} as int64: \
             strconv.ParseInt: parsing {}: {reason}",
            go_quote(revision)
        )
    })?;
    *revision = parsed.to_string();
    Ok(())
}

/// `deploymentStrategy` (strategy.go:38-46).
pub struct Strategy;

impl NamespaceScopedStrategy for Strategy {
    fn namespace_scoped(&self) -> bool {
        true
    }
}

impl RestCreateStrategy<Deployment> for Strategy {
    /// strategy.go:72-79, including `DropDisabledTemplateFields` (:79).
    fn prepare_for_create(&self, _ctx: &RequestContext, obj: &mut Deployment) {
        obj.status = Some(DeploymentStatus::default());
        obj.metadata.generation = Some(1);
        kubernetes_rs_common::pod_drop_disabled::drop_disabled_template_fields(
            &mut obj.spec.template,
            None,
        );
    }

    fn validate(&self, _ctx: &RequestContext, obj: &Deployment) -> ErrorList {
        validate_deployment(obj)
    }

    /// strategy.go:88-96: the name warning, then
    /// `GetWarningsForPodTemplate(spec.template)`.
    fn warnings_on_create(&self, _ctx: &RequestContext, obj: &Deployment) -> Vec<String> {
        let msgs = is_dns1123_label(&obj.metadata.name);
        let mut warnings = Vec::new();
        if !msgs.is_empty() {
            warnings.push(format!(
                "metadata.name: this is used in Pod names and hostnames, which can result in surprising behavior; a DNS label is recommended: [{}]",
                msgs.join(" ")
            ));
        }
        warnings.extend(get_warnings_for_pod_template(
            &Path::new("spec").child("template"),
            &obj.spec.template,
            None,
        ));
        warnings
    }
}

impl RestUpdateStrategy<Deployment> for Strategy {
    fn allow_create_on_update(&self) -> bool {
        false
    }

    /// strategy.go:108-123: status is kept, and a change to the spec or the
    /// annotations — which are copied onto the ReplicaSets — bumps the
    /// generation.
    fn prepare_for_update(&self, _ctx: &RequestContext, obj: &mut Deployment, old: &Deployment) {
        obj.status = old.status.clone();
        kubernetes_rs_common::pod_drop_disabled::drop_disabled_template_fields(
            &mut obj.spec.template,
            Some(&old.spec.template),
        );
        if !semantic_equal(&obj.spec, &old.spec)
            || !semantic_equal(&obj.metadata.annotations, &old.metadata.annotations)
        {
            obj.metadata.generation = Some(old.metadata.generation.unwrap_or(0) + 1);
        }
    }

    fn validate_update(
        &self,
        _ctx: &RequestContext,
        obj: &Deployment,
        old: &Deployment,
    ) -> ErrorList {
        validate_deployment_update(obj, old)
    }

    /// strategy.go:133-140: only a generation change (a spec or annotation
    /// change) re-evaluates the pod template.
    fn warnings_on_update(
        &self,
        _ctx: &RequestContext,
        obj: &Deployment,
        old: &Deployment,
    ) -> Vec<String> {
        if obj.metadata.generation == old.metadata.generation {
            return Vec::new();
        }
        get_warnings_for_pod_template(
            &Path::new("spec").child("template"),
            &obj.spec.template,
            Some(&old.spec.template),
        )
    }

    fn allow_unconditional_update(&self) -> bool {
        true
    }

    /// `GetResetFields` (strategy.go:63-71): `status`.
    fn get_reset_fields(&self) -> ResetFields {
        ResetFields::new().with("apps/v1", &[&["status"]])
    }
}

/// strategy.go:51-54.
impl RestDeleteStrategy<Deployment> for Strategy {
    fn default_garbage_collection_policy(
        &self,
        _ctx: &RequestContext,
    ) -> Option<GarbageCollectionPolicy> {
        Some(GarbageCollectionPolicy::DeleteDependents)
    }
}

/// `deploymentStatusStrategy` (strategy.go:142-185): the update strategy of
/// `/status`.
pub struct StatusStrategy;

impl NamespaceScopedStrategy for StatusStrategy {
    fn namespace_scoped(&self) -> bool {
        true
    }
}

impl RestUpdateStrategy<Deployment> for StatusStrategy {
    fn allow_create_on_update(&self) -> bool {
        false
    }

    /// strategy.go:162-169: only status may change. `dropDisabledStatusFields`
    /// drops `terminatingReplicas` when its gate is off.
    fn prepare_for_update(&self, _ctx: &RequestContext, obj: &mut Deployment, old: &Deployment) {
        obj.spec = old.spec.clone();
        obj.metadata.labels = old.metadata.labels.clone();
        drop_disabled_status_fields(&mut obj.status, &old.status);
    }

    fn validate_update(
        &self,
        _ctx: &RequestContext,
        obj: &Deployment,
        old: &Deployment,
    ) -> ErrorList {
        validate_deployment_status_update(obj, old)
    }

    fn allow_unconditional_update(&self) -> bool {
        true
    }

    /// `GetResetFields` (strategy.go:161-168). `metadata.labels` is a deeper
    /// path than the apply engine's per-top-level-key ownership can exclude,
    /// so only `spec` takes effect there.
    fn get_reset_fields(&self) -> ResetFields {
        ResetFields::new().with("apps/v1", &[&["spec"], &["metadata", "labels"]])
    }
}

/// `NewREST` (storage/storage.go:91-112): the Deployment store.
pub fn new_store(storage: Arc<StorageBackend>) -> Store<Deployment, StorageBackend> {
    Store::new(
        storage,
        GroupResource::new("apps", "deployments"),
        Arc::new(Strategy),
    )
    .with_decode_defaulter(convert_to_internal)
    .with_decode_conversion(convert_rollback_annotation)
}

/// The `/status` store: the Deployment store updating with
/// [`StatusStrategy`] (storage/storage.go:109-111).
pub fn new_status_store(storage: Arc<StorageBackend>) -> Store<Deployment, StorageBackend> {
    new_store(storage).with_update_strategy(Arc::new(StatusStrategy))
}

/// `scaleFromDeployment` (storage/storage.go:381-406).
pub fn scale_from_deployment(deployment: &Deployment) -> Result<Scale, String> {
    // `metav1.LabelSelectorAsSelector(nil)` is `labels.Nothing()`, whose `String()`
    // is empty (labels/selector.go:104).
    let selector = match deployment.spec.selector.as_ref() {
        Some(selector) => selector.as_selector_string()?,
        None => String::new(),
    };
    let meta = &deployment.metadata;
    Ok(Scale {
        type_meta: TypeMeta {
            kind: "Scale".to_string(),
            api_version: "autoscaling/v1".to_string(),
        },
        metadata: ObjectMeta {
            name: meta.name.clone(),
            namespace: meta.namespace.clone(),
            uid: meta.uid.clone(),
            resource_version: meta.resource_version.clone(),
            creation_timestamp: meta.creation_timestamp,
            ..ObjectMeta::default()
        },
        spec: ScaleSpec {
            replicas: deployment.spec.replicas.unwrap_or(0),
        },
        status: ScaleStatus {
            replicas: deployment
                .status
                .as_ref()
                .and_then(|s| s.replicas)
                .unwrap_or(0),
            selector,
        },
    })
}

/// `ScaleREST{store: deploymentRest.Store}` (storage/storage.go:80-83).
pub fn new_scale_rest(storage: Arc<StorageBackend>) -> ScaleRest<Deployment> {
    ScaleRest::new(
        new_store(storage),
        Scalable {
            to_scale: scale_from_deployment,
            set_replicas: |deployment, replicas| deployment.spec.replicas = Some(replicas),
            api_versions: kubernetes_rs_apiserver_registry::scale::APPS_SCALE_VERSIONS,
        },
    )
}

/// `dropDisabledStatusFields` (pkg/registry/apps/deployment/strategy.go): with
/// `DeploymentReplicaSetTerminatingReplicas` off, `status.terminatingReplicas`
/// is dropped unless the old status already carries it.
fn drop_disabled_status_fields(
    status: &mut Option<DeploymentStatus>,
    old: &Option<DeploymentStatus>,
) {
    if !kubernetes_rs_common::feature_gates::enabled(
        kubernetes_rs_common::feature_gates::Feature::DeploymentReplicaSetTerminatingReplicas,
    ) && old
        .as_ref()
        .is_none_or(|o| o.terminating_replicas.is_none())
    {
        if let Some(s) = status.as_mut() {
            s.terminating_replicas = None;
        }
    }
}

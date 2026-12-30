//! ReplicationController strategies and storage — port of
//! `pkg/registry/core/replicationcontroller/strategy.go` and
//! `pkg/registry/core/replicationcontroller/storage/storage.go`.

use std::sync::Arc;

use kubernetes_rs_common::equality::semantic_equal;
use kubernetes_rs_common::pod_warnings::get_warnings_for_pod_template;
use kubernetes_rs_common::resources::{
    ReplicationController, ReplicationControllerStatus, Scale, ScaleSpec, ScaleStatus,
};
use kubernetes_rs_common::types::{ObjectMeta, TypeMeta};
use kubernetes_rs_storage::StorageBackend;
use kubernetes_rs_validation::replicationcontroller::{
    validate_replication_controller, validate_replication_controller_status_update,
    validate_replication_controller_update,
};
use kubernetes_rs_validation_base::field::{Error, ErrorList, Path};
use kubernetes_rs_validation_base::metav1::is_dns1123_label;

use kubernetes_rs_apiserver_registry::generic::Store;
use kubernetes_rs_apiserver_registry::rest::{
    GarbageCollectionPolicy, GroupResource, NamespaceScopedStrategy, RequestContext,
    RestCreateStrategy, RestDeleteStrategy, RestUpdateStrategy,
};
use kubernetes_rs_apiserver_registry::scale::{Scalable, ScaleRest};

/// `core.NonConvertibleAnnotationPrefix`
/// (pkg/apis/core/annotation_key_constants.go:78).
pub const NON_CONVERTIBLE_ANNOTATION_PREFIX: &str = "non-convertible.kubernetes.io";

/// The v1 defaulting a decoded ReplicationController goes through:
/// `SetDefaults_ReplicationController` (pkg/apis/core/v1/defaults.go:50-65)
/// and the pod template's defaults.
pub fn convert_to_internal(rc: &mut ReplicationController) {
    kubernetes_rs_apiserver_defaults::defaults::apply_replicationcontroller_defaults(rc);
}

/// `rcStrategy` (strategy.go:51-58).
pub struct Strategy;

impl NamespaceScopedStrategy for Strategy {
    fn namespace_scoped(&self) -> bool {
        true
    }
}

impl RestCreateStrategy<ReplicationController> for Strategy {
    /// `PrepareForCreate` (strategy.go:93-100): status is cleared and the
    /// generation starts at 1; `DropDisabledTemplateFields` is strategy.go:99.
    fn prepare_for_create(&self, _ctx: &RequestContext, obj: &mut ReplicationController) {
        obj.status = Some(ReplicationControllerStatus::default());
        obj.metadata.generation = Some(1);
        // `pod.DropDisabledTemplateFields` is nil-safe (util.go:684-692).
        if let Some(template) = obj.spec.template.as_mut() {
            kubernetes_rs_common::pod_drop_disabled::drop_disabled_template_fields(template, None);
        }
    }

    fn validate(&self, _ctx: &RequestContext, obj: &ReplicationController) -> ErrorList {
        validate_replication_controller(obj)
    }

    /// `WarningsOnCreate` (strategy.go:135-143): the name warning, then
    /// `GetWarningsForPodTemplate`.
    fn warnings_on_create(
        &self,
        _ctx: &RequestContext,
        obj: &ReplicationController,
    ) -> Vec<String> {
        let msgs = is_dns1123_label(&obj.metadata.name);
        let mut warnings = Vec::new();
        if !msgs.is_empty() {
            warnings.push(format!(
                "metadata.name: this is used in Pod names and hostnames, which can result in surprising behavior; a DNS label is recommended: [{}]",
                msgs.join(" ")
            ));
        }
        // `GetWarningsForPodTemplate` returns nil for a nil template
        // (warnings.go:55-57).
        if let Some(template) = obj.spec.template.as_ref() {
            warnings.extend(get_warnings_for_pod_template(
                &Path::new("spec").child("template"),
                template,
                None,
            ));
        }
        warnings
    }
}

impl RestUpdateStrategy<ReplicationController> for Strategy {
    /// `GetResetFields` (pkg/registry/core/replicationcontroller/strategy.go:82): status.
    fn get_reset_fields(&self) -> kubernetes_rs_common::fieldmanager::ResetFields {
        kubernetes_rs_common::fieldmanager::ResetFields::new().with("v1", &[&["status"]])
    }

    fn allow_create_on_update(&self) -> bool {
        false
    }

    /// `PrepareForUpdate` (strategy.go:103-114): status is kept and a spec
    /// change bumps the generation.
    fn prepare_for_update(
        &self,
        _ctx: &RequestContext,
        obj: &mut ReplicationController,
        old: &ReplicationController,
    ) {
        obj.status = old.status.clone();
        if let Some(template) = obj.spec.template.as_mut() {
            kubernetes_rs_common::pod_drop_disabled::drop_disabled_template_fields(
                template,
                old.spec.template.as_ref(),
            );
        }
        if !semantic_equal(&old.spec, &obj.spec) {
            obj.metadata.generation = Some(old.metadata.generation.unwrap_or(0) + 1);
        }
    }

    /// `ValidateUpdate` (strategy.go:156-182): `ValidateReplicationControllerUpdate`,
    /// and the fields the old object's `non-convertible.kubernetes.io/`
    /// annotations name. A non-convertible selector may not change; any other
    /// named field is NotFound.
    fn validate_update(
        &self,
        _ctx: &RequestContext,
        obj: &ReplicationController,
        old: &ReplicationController,
    ) -> ErrorList {
        let mut errs = validate_replication_controller_update(obj, old);
        let non_convertible = old
            .metadata
            .annotations
            .iter()
            .flatten()
            .filter(|(k, _)| k.starts_with(NON_CONVERTIBLE_ANNOTATION_PREFIX));
        for (key, value) in non_convertible {
            let parts: Vec<&str> = key.split('/').collect();
            let [_, broken_field] = parts[..] else {
                continue;
            };
            if broken_field.contains("selector") {
                if !semantic_equal(&old.spec.selector, &obj.spec.selector) {
                    errs.push(Error::invalid(
                        &Path::new("spec").child("selector"),
                        format!("{:?}", obj.spec.selector),
                        "cannot update non-convertible selector",
                    ));
                }
            } else {
                let mut err = Error::not_found(&Path::new(broken_field), value.clone());
                err.detail = "unknown non-convertible field".to_string();
                errs.push(err);
            }
        }
        errs
    }

    /// `WarningsOnUpdate` (strategy.go:184-192): the template warnings, only
    /// when `metadata.generation` changed. Upstream passes
    /// `(oldRc.Spec.Template, newRc.Spec.Template)` (:189), the reverse of
    /// every other strategy, so the warnings describe the OLD template. Ported
    /// as written.
    fn warnings_on_update(
        &self,
        _ctx: &RequestContext,
        obj: &ReplicationController,
        old: &ReplicationController,
    ) -> Vec<String> {
        if obj.metadata.generation == old.metadata.generation {
            return Vec::new();
        }
        // Upstream passes (oldRc.Spec.Template, newRc.Spec.Template)
        // (strategy.go:189); a nil first template yields no warnings.
        match old.spec.template.as_ref() {
            Some(old_template) => get_warnings_for_pod_template(
                &Path::new("spec").child("template"),
                old_template,
                obj.spec.template.as_ref(),
            ),
            None => Vec::new(),
        }
    }

    fn allow_unconditional_update(&self) -> bool {
        true
    }
}

/// `DefaultGarbageCollectionPolicy` (strategy.go:61-73): `OrphanDependents`
/// for core `v1`, the only version served.
impl RestDeleteStrategy<ReplicationController> for Strategy {
    fn default_garbage_collection_policy(
        &self,
        _ctx: &RequestContext,
    ) -> Option<GarbageCollectionPolicy> {
        Some(GarbageCollectionPolicy::OrphanDependents)
    }
}

/// `rcStatusStrategy` (strategy.go:227-259): the update strategy of
/// `/status`.
pub struct StatusStrategy;

impl NamespaceScopedStrategy for StatusStrategy {
    fn namespace_scoped(&self) -> bool {
        true
    }
}

impl RestUpdateStrategy<ReplicationController> for StatusStrategy {
    /// `GetResetFields` (pkg/registry/core/replicationcontroller/strategy.go:236): spec.
    fn get_reset_fields(&self) -> kubernetes_rs_common::fieldmanager::ResetFields {
        kubernetes_rs_common::fieldmanager::ResetFields::new().with("v1", &[&["spec"]])
    }

    fn allow_create_on_update(&self) -> bool {
        false
    }

    /// strategy.go:244-249: only status may change.
    fn prepare_for_update(
        &self,
        _ctx: &RequestContext,
        obj: &mut ReplicationController,
        old: &ReplicationController,
    ) {
        obj.spec = old.spec.clone();
    }

    fn validate_update(
        &self,
        _ctx: &RequestContext,
        obj: &ReplicationController,
        old: &ReplicationController,
    ) -> ErrorList {
        validate_replication_controller_status_update(obj, old)
    }

    fn allow_unconditional_update(&self) -> bool {
        true
    }
}

/// `NewREST` (storage/storage.go:85-113): the ReplicationController store.
pub fn new_store(storage: Arc<StorageBackend>) -> Store<ReplicationController, StorageBackend> {
    Store::new(
        storage,
        GroupResource::new("", "replicationcontrollers"),
        Arc::new(Strategy),
    )
    .with_decode_defaulter(convert_to_internal)
}

/// The `/status` store: the store updating with [`StatusStrategy`]
/// (storage.go:106-108).
pub fn new_status_store(
    storage: Arc<StorageBackend>,
) -> Store<ReplicationController, StorageBackend> {
    new_store(storage).with_update_strategy(Arc::new(StatusStrategy))
}

/// `scaleFromRC` (storage/storage.go:239-257). The selector is
/// `labels.SelectorFromSet`, whose string form sorts the keys.
pub fn scale_from_rc(rc: &ReplicationController) -> Result<Scale, String> {
    let mut pairs: Vec<(&String, &String)> = rc.spec.selector.iter().flatten().collect();
    pairs.sort();
    let selector = pairs
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join(",");
    let meta = &rc.metadata;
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
            replicas: rc.spec.replicas.unwrap_or(0),
        },
        status: ScaleStatus {
            replicas: rc.status.as_ref().map_or(0, |s| s.replicas),
            selector,
        },
    })
}

/// `ScaleREST{store: controllerREST.Store}` (storage/storage.go:76).
pub fn new_scale_rest(storage: Arc<StorageBackend>) -> ScaleRest<ReplicationController> {
    ScaleRest::new(
        new_store(storage),
        Scalable {
            to_scale: scale_from_rc,
            set_replicas: |rc, replicas| rc.spec.replicas = Some(replicas),
            api_versions: &["v1"],
        },
    )
}

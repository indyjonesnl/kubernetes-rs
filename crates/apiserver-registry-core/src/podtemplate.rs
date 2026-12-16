//! PodTemplate strategy and storage — port of
//! `pkg/registry/core/podtemplate/strategy.go` and
//! `pkg/registry/core/podtemplate/storage/storage.go`.

use std::sync::Arc;

use kubernetes_rs_common::equality::semantic_equal;
use kubernetes_rs_common::pod_warnings::get_warnings_for_pod_template;
use kubernetes_rs_common::resources::PodTemplate;
use kubernetes_rs_common::validation::field::{ErrorList, Path};
use kubernetes_rs_common::validation::podtemplate::{
    validate_pod_template, validate_pod_template_update,
};
use kubernetes_rs_storage::StorageBackend;

use kubernetes_rs_apiserver_registry::generic::Store;
use kubernetes_rs_apiserver_registry::rest::{
    GroupResource, NamespaceScopedStrategy, RequestContext, RestCreateStrategy, RestDeleteStrategy,
    RestUpdateStrategy,
};

/// The v1 defaulting a decoded PodTemplate goes through: the pod template's
/// `SetDefaults_PodSpec` / `SetDefaults_Container`.
pub fn convert_to_internal(pt: &mut PodTemplate) {
    kubernetes_rs_apiserver_defaults::defaults::apply_pod_template_defaults(&mut pt.template);
}

/// `podTemplateStrategy` (strategy.go:33-40).
pub struct Strategy;

impl NamespaceScopedStrategy for Strategy {
    fn namespace_scoped(&self) -> bool {
        true
    }
}

impl RestCreateStrategy<PodTemplate> for Strategy {
    /// `PrepareForCreate` (strategy.go:48-52): the generation starts at 1.
    /// `DropDisabledTemplateFields` is strategy.go:51.
    fn prepare_for_create(&self, _ctx: &RequestContext, obj: &mut PodTemplate) {
        obj.metadata.generation = Some(1);
        kubernetes_rs_common::pod_drop_disabled::drop_disabled_template_fields(
            &mut obj.template,
            None,
        );
    }

    fn validate(&self, _ctx: &RequestContext, obj: &PodTemplate) -> ErrorList {
        validate_pod_template(obj)
    }

    /// `WarningsOnCreate` (strategy.go:62-65): only
    /// `GetWarningsForPodTemplate`, rooted at `template`.
    fn warnings_on_create(&self, _ctx: &RequestContext, obj: &PodTemplate) -> Vec<String> {
        get_warnings_for_pod_template(&Path::new("template"), &obj.template, None)
    }
}

impl RestUpdateStrategy<PodTemplate> for Strategy {
    fn allow_create_on_update(&self) -> bool {
        false
    }

    /// `PrepareForUpdate` (strategy.go:77-89): a template change bumps the
    /// generation.
    fn prepare_for_update(&self, _ctx: &RequestContext, obj: &mut PodTemplate, old: &PodTemplate) {
        kubernetes_rs_common::pod_drop_disabled::drop_disabled_template_fields(
            &mut obj.template,
            Some(&old.template),
        );
        if !semantic_equal(&obj.template, &old.template) {
            obj.metadata.generation = Some(old.metadata.generation.unwrap_or(0) + 1);
        }
    }

    fn validate_update(
        &self,
        _ctx: &RequestContext,
        obj: &PodTemplate,
        old: &PodTemplate,
    ) -> ErrorList {
        validate_pod_template_update(obj, old)
    }

    /// `WarningsOnUpdate` (strategy.go:102-110): the template warnings, only
    /// when `metadata.generation` changed.
    fn warnings_on_update(
        &self,
        _ctx: &RequestContext,
        obj: &PodTemplate,
        old: &PodTemplate,
    ) -> Vec<String> {
        if obj.metadata.generation == old.metadata.generation {
            return Vec::new();
        }
        get_warnings_for_pod_template(&Path::new("template"), &obj.template, Some(&old.template))
    }

    fn allow_unconditional_update(&self) -> bool {
        true
    }
}

/// PodTemplate uses the default delete strategy.
impl RestDeleteStrategy<PodTemplate> for Strategy {}

/// `NewREST` (storage/storage.go:40-60), with `ReturnDeletedObject: true`: a
/// DELETE returns the deleted PodTemplate, not a Status.
pub fn new_store(storage: Arc<StorageBackend>) -> Store<PodTemplate, StorageBackend> {
    let mut store = Store::new(
        storage,
        GroupResource::new("", "podtemplates"),
        Arc::new(Strategy),
    )
    .with_decode_defaulter(convert_to_internal);
    store.return_deleted_object = true;
    store
}

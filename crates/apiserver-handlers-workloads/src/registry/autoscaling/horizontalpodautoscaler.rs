//! HorizontalPodAutoscaler strategy and storage — port of
//! `pkg/registry/autoscaling/horizontalpodautoscaler/strategy.go` and
//! `pkg/registry/autoscaling/horizontalpodautoscaler/storage/storage.go`.
//!
//! The feature gates the strategy consults are `HPAConfigurableTolerance`
//! (beta, on in 1.35) and `HPAScaleToZero` (alpha, off, no later entry in
//! `kube_features.go`). With the first on, `dropDisabledFields` returns before
//! it clears anything and is not modelled; with the second off,
//! `validationOptionsForHorizontalPodAutoscaler` only lowers the `minReplicas`
//! bound for an old object that already had 0, which
//! `kubernetes_rs_validation::hpa` implements.

use std::sync::Arc;

use kubernetes_rs_common::resources::{HorizontalPodAutoscaler, HorizontalPodAutoscalerStatus};
use kubernetes_rs_storage::StorageBackend;
use kubernetes_rs_validation::hpa::{
    validate_horizontal_pod_autoscaler, validate_horizontal_pod_autoscaler_status_update,
    validate_horizontal_pod_autoscaler_update,
};
use kubernetes_rs_validation::objectmeta::{
    name_is_dns_subdomain, validate_object_meta, validate_object_meta_update,
};
use kubernetes_rs_validation_base::field::{ErrorList, Path};

use kubernetes_rs_apiserver_registry::generic::Store;
use kubernetes_rs_apiserver_registry::rest::{
    reset_object_meta_for_status, GroupResource, NamespaceScopedStrategy, RequestContext,
    RestCreateStrategy, RestDeleteStrategy, RestUpdateStrategy,
};
use kubernetes_rs_common::fieldmanager::ResetFields;

pub use kubernetes_rs_apiserver_defaults::group_defaults::apply_horizontal_pod_autoscaler_defaults as convert_to_internal;

/// `ValidateHorizontalPodAutoscaler` (validation.go:119-123): ObjectMeta with
/// `NameIsDNSSubdomain`, then the spec.
fn validate(obj: &HorizontalPodAutoscaler) -> ErrorList {
    let mut errs = validate_object_meta(
        &obj.metadata,
        true,
        name_is_dns_subdomain,
        &Path::new("metadata"),
    );
    errs.extend(validate_horizontal_pod_autoscaler(obj));
    errs
}

/// `ValidateHorizontalPodAutoscalerUpdate` (validation.go:126-131).
fn validate_update(obj: &HorizontalPodAutoscaler, old: &HorizontalPodAutoscaler) -> ErrorList {
    let mut errs =
        validate_object_meta_update(&obj.metadata, &old.metadata, &Path::new("metadata"));
    errs.extend(validate_horizontal_pod_autoscaler_update(obj, old));
    errs
}

/// A Go `autoscaling.HorizontalPodAutoscalerStatus{}`: the status is not a
/// pointer, so an empty one still serializes `currentReplicas` and
/// `desiredReplicas`.
fn empty_status() -> HorizontalPodAutoscalerStatus {
    HorizontalPodAutoscalerStatus {
        observed_generation: None,
        last_scale_time: None,
        current_replicas: 0,
        desired_replicas: 0,
        current_metrics: None,
        conditions: None,
    }
}

/// `autoscalerStrategy` (strategy.go:37-125).
pub struct Strategy;

impl NamespaceScopedStrategy for Strategy {
    fn namespace_scoped(&self) -> bool {
        true
    }
}

impl RestCreateStrategy<HorizontalPodAutoscaler> for Strategy {
    /// Create cannot set status (strategy.go:70-76).
    fn prepare_for_create(&self, _ctx: &RequestContext, obj: &mut HorizontalPodAutoscaler) {
        obj.status = Some(empty_status());
    }

    fn validate(&self, _ctx: &RequestContext, obj: &HorizontalPodAutoscaler) -> ErrorList {
        validate(obj)
    }
}

impl RestUpdateStrategy<HorizontalPodAutoscaler> for Strategy {
    fn allow_create_on_update(&self) -> bool {
        false
    }

    /// Update is not allowed to set status (strategy.go:101-108).
    fn prepare_for_update(
        &self,
        _ctx: &RequestContext,
        obj: &mut HorizontalPodAutoscaler,
        old: &HorizontalPodAutoscaler,
    ) {
        obj.status = old.status.clone();
    }

    fn validate_update(
        &self,
        _ctx: &RequestContext,
        obj: &HorizontalPodAutoscaler,
        old: &HorizontalPodAutoscaler,
    ) -> ErrorList {
        validate_update(obj, old)
    }

    fn allow_unconditional_update(&self) -> bool {
        true
    }

    /// `GetResetFields` (autoscaling/horizontalpodautoscaler/strategy.go:50-67): `status`.
    fn get_reset_fields(&self) -> ResetFields {
        ResetFields::new()
            .with("autoscaling/v1", &[&["status"]])
            .with("autoscaling/v2", &[&["status"]])
            .with("autoscaling/v2beta1", &[&["status"]])
            .with("autoscaling/v2beta2", &[&["status"]])
    }
}

impl RestDeleteStrategy<HorizontalPodAutoscaler> for Strategy {}

/// `autoscalerStatusStrategy` (strategy.go:127-158).
pub struct StatusStrategy;

impl NamespaceScopedStrategy for StatusStrategy {
    fn namespace_scoped(&self) -> bool {
        true
    }
}

impl RestUpdateStrategy<HorizontalPodAutoscaler> for StatusStrategy {
    fn allow_create_on_update(&self) -> bool {
        false
    }

    /// Status changes are not allowed to update spec (strategy.go:150-155);
    /// the metadata a status write cannot touch is kept as well.
    fn prepare_for_update(
        &self,
        _ctx: &RequestContext,
        obj: &mut HorizontalPodAutoscaler,
        old: &HorizontalPodAutoscaler,
    ) {
        obj.spec = old.spec.clone();
        reset_object_meta_for_status(&mut obj.metadata, &old.metadata);
    }

    /// `ValidateHorizontalPodAutoscalerStatusUpdate` (validation.go:136-142).
    fn validate_update(
        &self,
        _ctx: &RequestContext,
        obj: &HorizontalPodAutoscaler,
        old: &HorizontalPodAutoscaler,
    ) -> ErrorList {
        let mut errs =
            validate_object_meta_update(&obj.metadata, &old.metadata, &Path::new("metadata"));
        errs.extend(validate_horizontal_pod_autoscaler_status_update(obj));
        errs
    }

    fn allow_unconditional_update(&self) -> bool {
        true
    }

    /// `GetResetFields` (autoscaling/horizontalpodautoscaler/strategy.go:136-153): `spec`.
    fn get_reset_fields(&self) -> ResetFields {
        ResetFields::new()
            .with("autoscaling/v1", &[&["spec"]])
            .with("autoscaling/v2", &[&["spec"]])
            .with("autoscaling/v2beta1", &[&["spec"]])
            .with("autoscaling/v2beta2", &[&["spec"]])
    }
}

/// `NewREST` (storage/storage.go): the main store and the status store.
pub fn new_stores(
    storage: Arc<StorageBackend>,
) -> (
    Store<HorizontalPodAutoscaler, StorageBackend>,
    Store<HorizontalPodAutoscaler, StorageBackend>,
) {
    let store = Store::new(
        storage,
        GroupResource::new("autoscaling", "horizontalpodautoscalers"),
        Arc::new(Strategy),
    )
    .with_decode_defaulter(convert_to_internal);
    let status = store.with_update_strategy(Arc::new(StatusStrategy));
    (store, status)
}

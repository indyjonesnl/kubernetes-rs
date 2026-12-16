//! ResourceQuota strategies and storage — port of
//! `pkg/registry/core/resourcequota/strategy.go` and
//! `pkg/registry/core/resourcequota/storage/storage.go`.

use std::sync::Arc;

use kubernetes_rs_common::quantity::Quantity;
use kubernetes_rs_common::resources::{ResourceQuota, ResourceQuotaStatus};
use kubernetes_rs_common::validation::field::ErrorList;
use kubernetes_rs_common::validation::resourcequota::{
    validate_resource_quota, validate_resource_quota_status_update, validate_resource_quota_update,
};
use kubernetes_rs_storage::StorageBackend;

use kubernetes_rs_apiserver_registry::generic::Store;
use kubernetes_rs_apiserver_registry::rest::{
    GroupResource, NamespaceScopedStrategy, RequestContext, RestCreateStrategy, RestDeleteStrategy,
    RestUpdateStrategy,
};

/// `knownResourceNames` (strategy.go:79-85): the resources whose request is
/// checked against their limit.
const KNOWN_RESOURCE_NAMES: &[&str] = &["cpu", "memory", "storage", "ephemeral-storage"];

/// `SetObjectDefaults_ResourceQuota` (zz_generated.defaults.go:1258-1262): the
/// ResourceList rounding of `spec.hard`, `status.hard` and `status.used`.
pub fn convert_to_internal(rq: &mut ResourceQuota) {
    let d = kubernetes_rs_apiserver_defaults::defaults::default_resource_list;
    d(&mut rq.spec.hard);
    if let Some(status) = rq.status.as_mut() {
        d(&mut status.hard);
        d(&mut status.used);
    }
}

/// `resourcequotaStrategy` (strategy.go:33-40).
pub struct Strategy;

impl NamespaceScopedStrategy for Strategy {
    fn namespace_scoped(&self) -> bool {
        true
    }
}

impl RestCreateStrategy<ResourceQuota> for Strategy {
    /// `PrepareForCreate` (strategy.go:60-63): status is cleared; the quota
    /// controller computes it.
    fn prepare_for_create(&self, _ctx: &RequestContext, obj: &mut ResourceQuota) {
        obj.status = Some(ResourceQuotaStatus::default());
    }

    fn validate(&self, _ctx: &RequestContext, obj: &ResourceQuota) -> ErrorList {
        validate_resource_quota(obj)
    }

    /// `WarningsOnCreate` (strategy.go:87-108): a request above its limit
    /// warns. For cpu and memory the bare name stands in for the request.
    fn warnings_on_create(&self, _ctx: &RequestContext, obj: &ResourceQuota) -> Vec<String> {
        let Some(hard) = obj.spec.hard.as_ref() else {
            return Vec::new();
        };
        let quantity = |name: &str| hard.get(name).and_then(|v| Quantity::parse(v).ok());
        let mut warnings = Vec::new();
        for &resource_name in KNOWN_RESOURCE_NAMES {
            let mut request_name = format!("requests.{resource_name}");
            let mut request = quantity(&request_name);
            if request.is_none() && (resource_name == "cpu" || resource_name == "memory") {
                request = quantity(resource_name);
                if request.is_some() {
                    request_name = resource_name.to_string();
                }
            }
            let limit_name = format!("limits.{resource_name}");
            let limit = quantity(&limit_name);
            if let (Some(request), Some(limit)) = (request, limit) {
                if request.cmp_value(&limit) == std::cmp::Ordering::Greater {
                    warnings.push(format!(
                        "ResourceQuota {request_name} ({request}) should be less than {limit_name} ({limit})"
                    ));
                }
            }
        }
        warnings
    }
}

impl RestUpdateStrategy<ResourceQuota> for Strategy {
    /// `GetResetFields` (pkg/registry/core/resourcequota/strategy.go:49): status.
    fn get_reset_fields(&self) -> kubernetes_rs_common::fieldmanager::ResetFields {
        kubernetes_rs_common::fieldmanager::ResetFields::new().with("v1", &[&["status"]])
    }

    /// strategy.go:115-117.
    fn allow_create_on_update(&self) -> bool {
        false
    }

    /// `PrepareForUpdate` (strategy.go:66-70): status only changes through
    /// `/status`.
    fn prepare_for_update(
        &self,
        _ctx: &RequestContext,
        obj: &mut ResourceQuota,
        old: &ResourceQuota,
    ) {
        obj.status = old.status.clone();
    }

    fn validate_update(
        &self,
        _ctx: &RequestContext,
        obj: &ResourceQuota,
        old: &ResourceQuota,
    ) -> ErrorList {
        validate_resource_quota_update(obj, old)
    }

    fn allow_unconditional_update(&self) -> bool {
        true
    }
}

/// ResourceQuotas use the default delete strategy.
impl RestDeleteStrategy<ResourceQuota> for Strategy {}

/// `resourcequotaStatusStrategy` (strategy.go:134-167): the update strategy
/// of `/status`.
pub struct StatusStrategy;

impl NamespaceScopedStrategy for StatusStrategy {
    fn namespace_scoped(&self) -> bool {
        true
    }
}

impl RestUpdateStrategy<ResourceQuota> for StatusStrategy {
    /// `GetResetFields` (pkg/registry/core/resourcequota/strategy.go:143): spec.
    fn get_reset_fields(&self) -> kubernetes_rs_common::fieldmanager::ResetFields {
        kubernetes_rs_common::fieldmanager::ResetFields::new().with("v1", &[&["spec"]])
    }

    fn allow_create_on_update(&self) -> bool {
        false
    }

    /// strategy.go:153-157: only status may change.
    fn prepare_for_update(
        &self,
        _ctx: &RequestContext,
        obj: &mut ResourceQuota,
        old: &ResourceQuota,
    ) {
        obj.spec = old.spec.clone();
    }

    /// strategy.go:159-161.
    fn validate_update(
        &self,
        _ctx: &RequestContext,
        obj: &ResourceQuota,
        old: &ResourceQuota,
    ) -> ErrorList {
        validate_resource_quota_status_update(obj, old)
    }

    fn allow_unconditional_update(&self) -> bool {
        true
    }
}

/// `NewREST` (storage/storage.go:41-66): the ResourceQuota store, which
/// returns the deleted object.
pub fn new_store(storage: Arc<StorageBackend>) -> Store<ResourceQuota, StorageBackend> {
    let mut store = Store::new(
        storage,
        GroupResource::new("", "resourcequotas"),
        Arc::new(Strategy),
    )
    .with_decode_defaulter(convert_to_internal);
    store.return_deleted_object = true;
    store
}

/// The `/status` store: the ResourceQuota store updating with
/// [`StatusStrategy`] (storage.go:61-63).
pub fn new_status_store(storage: Arc<StorageBackend>) -> Store<ResourceQuota, StorageBackend> {
    new_store(storage).with_update_strategy(Arc::new(StatusStrategy))
}

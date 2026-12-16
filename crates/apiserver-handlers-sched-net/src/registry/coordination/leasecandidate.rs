//! LeaseCandidate strategy and storage, a port of
//! `pkg/registry/coordination/leasecandidate/strategy.go` and
//! `pkg/registry/coordination/leasecandidate/storage/storage.go` (release-1.35).
//! Served as `coordination.k8s.io/v1beta1` and `v1alpha2`
//! (`pkg/registry/coordination/rest/storage_coordination.go`).

use std::sync::Arc;

use kubernetes_rs_common::resources::LeaseCandidate;
use kubernetes_rs_common::validation::field::ErrorList;
use kubernetes_rs_common::validation::leasecandidate::{
    validate_lease_candidate, validate_lease_candidate_update,
};
use kubernetes_rs_storage::StorageBackend;

use kubernetes_rs_apiserver_registry::generic::Store;
use kubernetes_rs_apiserver_registry::rest::{
    GroupResource, NamespaceScopedStrategy, RequestContext, RestCreateStrategy, RestDeleteStrategy,
    RestUpdateStrategy,
};

/// `LeaseCandidateStrategy` (strategy.go:33-36).
pub struct Strategy;

impl NamespaceScopedStrategy for Strategy {
    /// `NamespaceScoped`: all leasecandidates are namespaced.
    fn namespace_scoped(&self) -> bool {
        true
    }
}

impl RestCreateStrategy<LeaseCandidate> for Strategy {
    /// `PrepareForCreate` is a no-op (strategy.go:46).
    fn prepare_for_create(&self, _ctx: &RequestContext, _obj: &mut LeaseCandidate) {}

    /// `Validate`: `ValidateLeaseCandidate`.
    fn validate(&self, _ctx: &RequestContext, obj: &LeaseCandidate) -> ErrorList {
        validate_lease_candidate(obj)
    }
}

impl RestUpdateStrategy<LeaseCandidate> for Strategy {
    /// `AllowCreateOnUpdate` is true: a PUT may create one (strategy.go:72).
    fn allow_create_on_update(&self) -> bool {
        true
    }

    /// `PrepareForUpdate` is a no-op (strategy.go:50).
    fn prepare_for_update(
        &self,
        _ctx: &RequestContext,
        _obj: &mut LeaseCandidate,
        _old: &LeaseCandidate,
    ) {
    }

    /// `ValidateUpdate`: `ValidateLeaseCandidateUpdate`.
    fn validate_update(
        &self,
        _ctx: &RequestContext,
        obj: &LeaseCandidate,
        old: &LeaseCandidate,
    ) -> ErrorList {
        validate_lease_candidate_update(obj, old)
    }

    /// `AllowUnconditionalUpdate` is false (strategy.go:83).
    fn allow_unconditional_update(&self) -> bool {
        false
    }
}

impl RestDeleteStrategy<LeaseCandidate> for Strategy {}

/// `NewREST` (storage/storage.go): the LeaseCandidate store.
pub fn new_store(storage: Arc<StorageBackend>) -> Store<LeaseCandidate, StorageBackend> {
    Store::new(
        storage,
        GroupResource::new("coordination.k8s.io", "leasecandidates"),
        Arc::new(Strategy),
    )
}

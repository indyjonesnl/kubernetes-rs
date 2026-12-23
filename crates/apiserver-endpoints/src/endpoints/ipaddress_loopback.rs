//! The api-server's loopback client for IPAddresses: the implementation of
//! [`IpAddressClient`] the service IP allocators use.
//!
//! Upstream's loopback is a client of the server, not part of the registry
//! (`kubernetes.NewForConfig(c.LoopbackClientConfig)`), so it lives with the
//! request-handling layer. `registry` keeps the store, the strategy and the
//! [`IpAddressClient`] contract, and needs nothing from `state` or the
//! admission chain.

use kubernetes_rs_apiserver_registry::networking::ipaddress::new_store;
use kubernetes_rs_apiserver_registry::rest::RequestContext;
use kubernetes_rs_apiserver_service_alloc::ipallocator::IpAddressClient;
use kubernetes_rs_common::resources::IPAddress;
use std::sync::Arc;

/// Give the ClusterIP allocators their loopback IPAddress client
/// (storage_core.go:358, :430). Needs the finished `Arc` because the client
/// reads the state back; it holds only a `Weak`.
pub fn install(state: &Arc<crate::state::ApiServerState>) {
    state
        .cluster_ip_allocators
        .set_loopback(Arc::new(Loopback::new(state)));
}

/// The api-server's loopback client for IPAddresses
/// (`kubernetes.NewForConfig(c.LoopbackClientConfig)`,
/// pkg/registry/core/rest/storage_core.go:358, :430): a request as
/// `system:apiserver` that runs the Store (strategy, validation) and the
/// admission chain, as `create.go` / `delete.go` do, minus authorization,
/// which the privileged loopback user passes.
pub struct Loopback {
    state: std::sync::Weak<crate::state::ApiServerState>,
}

impl Loopback {
    pub fn new(state: &Arc<crate::state::ApiServerState>) -> Self {
        Self {
            state: Arc::downgrade(state),
        }
    }

    fn user() -> kubernetes_rs_common::auth::UserInfo {
        kubernetes_rs_common::auth::UserInfo {
            username: "system:apiserver".to_string(),
            uid: String::new(),
            groups: vec!["system:masters".to_string()],
            extra: Default::default(),
        }
    }
}

fn gvk() -> kubernetes_rs_common::admission::GroupVersionKind {
    kubernetes_rs_common::admission::GroupVersionKind {
        group: "networking.k8s.io".to_string(),
        version: "v1".to_string(),
        kind: "IPAddress".to_string(),
    }
}

fn gvr() -> kubernetes_rs_common::admission::GroupVersionResource {
    kubernetes_rs_common::admission::GroupVersionResource {
        group: "networking.k8s.io".to_string(),
        version: "v1".to_string(),
        resource: "ipaddresses".to_string(),
    }
}

#[async_trait::async_trait]
impl IpAddressClient for Loopback {
    async fn create(&self, ip: IPAddress) -> kubernetes_rs_common::Result<()> {
        use crate::endpoints::handlers::admission::{
            Admission, CreateValidation, OperationOptions,
        };
        use kubernetes_rs_common::admission::Operation;
        let state = self.state.upgrade().ok_or_else(|| {
            kubernetes_rs_common::Error::Internal("api-server state is gone".to_string())
        })?;
        let (kind, resource, user) = (gvk(), gvr(), Self::user());
        let admission = Admission {
            state: &state,
            kind: &kind,
            resource: &resource,
            subresource: None,
            namespace: None,
            name: "",
            user: &user,
            dry_run: false,
            forbid_create: false,
            options: OperationOptions::Write(Default::default()),
        };
        let ctx = RequestContext::new(None)
            .with_user(&user)
            .with_group_version(&kind.group, &kind.version);
        let ip = admission.admit(Operation::Create, ip, None).await?;
        let validation = CreateValidation {
            admission: &admission,
            authorize_create: false,
        };
        new_store(state.storage.clone())
            .create(
                &ctx,
                ip,
                Some(&validation),
                &kubernetes_rs_apiserver_registry::generic::CreateOptions::default(),
            )
            .await
            .map(|_| ())
    }

    async fn delete(&self, name: &str) -> kubernetes_rs_common::Result<()> {
        use crate::endpoints::handlers::admission::{
            Admission, DeleteValidation, OperationOptions,
        };
        let state = self.state.upgrade().ok_or_else(|| {
            kubernetes_rs_common::Error::Internal("api-server state is gone".to_string())
        })?;
        let (kind, resource, user) = (gvk(), gvr(), Self::user());
        let admission = Admission {
            state: &state,
            kind: &kind,
            resource: &resource,
            subresource: None,
            namespace: None,
            name,
            user: &user,
            dry_run: false,
            forbid_create: false,
            options: OperationOptions::Delete(serde_json::json!({})),
        };
        let ctx = RequestContext::new(None).with_group_version(&kind.group, &kind.version);
        let validation = DeleteValidation {
            admission: &admission,
        };
        new_store(state.storage.clone())
            .delete(
                &ctx,
                name,
                Some(&validation),
                kubernetes_rs_apiserver_registry::rest::zero_delete_options(),
            )
            .await
            .map(|_| ())
    }
}

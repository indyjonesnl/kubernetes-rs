use axum::{
    extract::{Path, State},
    Extension, Json,
};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_common::{
    authz::{Decision, RequestAttributes},
    resources::{ComponentCondition, ComponentStatus},
    List, Result,
};
use kubernetes_rs_middleware::AuthContext;
use kubernetes_rs_storage::Storage;
use std::sync::Arc;
use tracing::debug;

/// `probeTimeOut` (componentstatus/validator.go).
const PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(20);

/// `componentStatusStorage.serversToValidate` (pkg/registry/core/rest/
/// storage_core.go): `etcd-{ix}` for every `StorageFactory.Configs()` entry,
/// the default servers first and then the `--etcd-servers-overrides`, probed
/// as `EtcdServer.DoServerCheck` (componentstatus/validator.go). `None` past
/// the last one.
async fn etcd_status(state: &ApiServerState, ix: usize) -> Option<ComponentStatus> {
    let probe = match ix.checked_sub(1) {
        None => tokio::time::timeout(PROBE_TIMEOUT, state.storage.readiness_check()).await,
        Some(i) => {
            let target = *state.storage.etcd_override_config_targets().get(i)?;
            tokio::time::timeout(PROBE_TIMEOUT, target.readiness_check()).await
        }
    };
    let (status, message, error) = match probe {
        Ok(Ok(())) => ("True", Some("ok".to_string()), None),
        Ok(Err(e)) => ("False", None, Some(e.to_string())),
        Err(_) => (
            "False",
            None,
            Some("error getting data from etcd: context deadline exceeded".to_string()),
        ),
    };
    Some(
        ComponentStatus::new(format!("etcd-{ix}")).with_conditions(vec![ComponentCondition {
            condition_type: "Healthy".to_string(),
            status: status.to_string(),
            message,
            error,
        }]),
    )
}

/// Get a specific component status
pub async fn get(
    State(_state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
) -> Result<Json<ComponentStatus>> {
    debug!("Getting componentstatus: {}", name);

    // Check authorization
    let attrs = RequestAttributes::new(auth_ctx.user, "get", "componentstatuses")
        .with_api_group("")
        .with_name(&name);

    if let Decision::Deny(reason) = _state.authorizer.authorize(&attrs).await? {
        return Err(kubernetes_rs_common::Error::Forbidden(reason));
    }

    // The scheduler and controller-manager are not probed yet.
    let etcd = name
        .strip_prefix("etcd-")
        .and_then(|ix| ix.parse::<usize>().ok().filter(|i| i.to_string() == ix));
    let component_status = match (name.as_str(), etcd) {
        ("scheduler" | "controller-manager", _) => Some(ComponentStatus::healthy(&name)),
        (_, Some(ix)) => etcd_status(&_state, ix).await,
        _ => None,
    }
    .ok_or_else(|| {
        kubernetes_rs_common::Error::NotFound(format!("Component {} not found", name))
    })?;

    Ok(kubernetes_rs_apiserver_core::audit::json_response(
        component_status,
    ))
}

/// List all component statuses
pub async fn list(
    State(_state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<Json<List<ComponentStatus>>> {
    debug!("Listing componentstatuses");

    // Check authorization
    let attrs = RequestAttributes::new(
        auth_ctx.user,
        kubernetes_rs_apiserver_core::request_scope::list_or_watch_verb(),
        "componentstatuses",
    )
    .with_api_group("");

    if let Decision::Deny(reason) = _state.authorizer.authorize(&attrs).await? {
        return Err(kubernetes_rs_common::Error::Forbidden(reason));
    }

    kubernetes_rs_apiserver_core::list_revision::validate_synthesized_list_options(&params)?;

    // Return status for all known components
    let mut components = vec![
        ComponentStatus::healthy("scheduler"),
        ComponentStatus::healthy("controller-manager"),
    ];
    let mut ix = 0;
    while let Some(status) = etcd_status(&_state, ix).await {
        components.push(status);
        ix += 1;
    }

    let mut list = List::new("ComponentStatusList", "v1", components);
    list.metadata.resource_version = Some(
        kubernetes_rs_apiserver_core::list_revision::list_collection_resource_version(
            &_state.storage,
            &list.items,
        )
        .await,
    );
    Ok(kubernetes_rs_apiserver_core::audit::json_response(list))
}

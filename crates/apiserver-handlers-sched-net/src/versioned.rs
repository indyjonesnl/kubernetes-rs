//! The versions `networking.k8s.io` serves IPAddress and ServiceCIDR at.
//!
//! Upstream's `v1beta1Storage`
//! (`pkg/registry/networking/rest/storage_settings.go:110-134`) installs the
//! very same stores as `v1Storage`, so both versions read and write one
//! storage (v1). The two versions' types are identical
//! (`staging/src/k8s.io/api/networking/{v1,v1beta1}/types.go`) and the
//! conversion (`pkg/apis/networking/v1beta1/zz_generated.conversion.go`) is the
//! `apiVersion` alone: a request body is stored as v1
//! ([`ServedVersion::convert_to_internal`]) and every response, list item and
//! watch event is encoded back at the served version, as `EncoderForVersion`
//! does.
//!
//! v1beta1 is served only while `--runtime-config` enables it
//! (`betaAPIGroupVersionsDisabledByDefault`, pkg/controlplane/instance.go),
//! which the api-server's runtime-config gate enforces for every route.

use axum::{
    body::Body,
    http::header,
    response::{IntoResponse, Response},
};
use kubernetes_rs_apiserver_core::audit::json_response;
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_apiserver_handlers_core::watch::{self, WatchObjectConverter, WatchParams};
use kubernetes_rs_apiserver_registry::rest::HasMetadata;
use kubernetes_rs_common::{Error, Result};
use kubernetes_rs_middleware::AuthContext;
use serde::{de::DeserializeOwned, Serialize};
use std::sync::Arc;

pub const GROUP: &str = "networking.k8s.io";
const STORED_API_VERSION: &str = "networking.k8s.io/v1";

/// A version the handlers are instantiated at.
pub trait ServedVersion: Send + Sync + 'static {
    const VERSION: &'static str;
    const API_VERSION: &'static str;

    /// A body decoded at this version, as the internal (stored) one.
    fn convert_to_internal<T: HasTypeMeta>(obj: &mut T) {
        obj.set_api_version(STORED_API_VERSION);
    }

    /// Restamp a stored object, list or watch event at this version.
    fn encode(value: &mut serde_json::Value) {
        let restamp = |v: &mut serde_json::Value| {
            if v.get("apiVersion").and_then(|a| a.as_str()) == Some(STORED_API_VERSION) {
                v["apiVersion"] = serde_json::json!(Self::API_VERSION);
            }
        };
        restamp(value);
        if let Some(items) = value.get_mut("items").and_then(|i| i.as_array_mut()) {
            items.iter_mut().for_each(restamp);
        }
    }
}

pub struct V1;
impl ServedVersion for V1 {
    const VERSION: &'static str = "v1";
    const API_VERSION: &'static str = STORED_API_VERSION;
}

pub struct V1beta1;
impl ServedVersion for V1beta1 {
    const VERSION: &'static str = "v1beta1";
    const API_VERSION: &'static str = "networking.k8s.io/v1beta1";
}

pub trait HasTypeMeta {
    fn set_api_version(&mut self, api_version: &str);
}

macro_rules! has_type_meta {
    ($($t:ty),*) => {$(
        impl HasTypeMeta for $t {
            fn set_api_version(&mut self, api_version: &str) {
                self.type_meta.api_version = api_version.to_string();
            }
        }
    )*};
}
has_type_meta!(
    kubernetes_rs_common::resources::IPAddress,
    kubernetes_rs_common::resources::ServiceCIDR
);

/// Encode a handler's JSON response at `V`. The stored version needs no work.
pub async fn encode_response<V: ServedVersion>(response: Response) -> Result<Response> {
    if V::API_VERSION == STORED_API_VERSION || !response.status().is_success() {
        return Ok(response);
    }
    let (mut parts, body) = response.into_parts();
    let bytes = axum::body::to_bytes(body, usize::MAX)
        .await
        .map_err(|e| Error::Internal(e.to_string()))?;
    let mut value: serde_json::Value =
        serde_json::from_slice(&bytes).map_err(|e| Error::Internal(e.to_string()))?;
    V::encode(&mut value);
    let out = serde_json::to_vec(&value).map_err(|e| Error::Internal(e.to_string()))?;
    parts.headers.remove(header::CONTENT_LENGTH);
    Ok(Response::from_parts(parts, Body::from(out)))
}

/// A list of stored objects, encoded at `V`.
pub fn list_response<V: ServedVersion>(list: &impl Serialize) -> Result<Response> {
    let mut value = serde_json::to_value(list).map_err(|e| Error::Internal(e.to_string()))?;
    V::encode(&mut value);
    Ok(json_response(value).into_response())
}

/// Watch a cluster-scoped resource, every event encoded at `V`.
pub async fn watch_cluster_scoped<V, T>(
    state: Arc<ApiServerState>,
    auth_ctx: AuthContext,
    resource: &str,
    kind: &str,
    params: WatchParams,
) -> Result<Response>
where
    V: ServedVersion,
    T: Serialize + DeserializeOwned + Send + Sync + 'static + Clone + HasMetadata,
{
    if V::API_VERSION == STORED_API_VERSION {
        return watch::watch_cluster_scoped::<T>(state, auth_ctx, resource, GROUP, params).await;
    }
    let converter: WatchObjectConverter = Arc::new(|mut value: serde_json::Value| {
        Box::pin(async move {
            V::encode(&mut value);
            Ok(value)
        })
    });
    watch::watch_cluster_scoped_converted::<T>(
        state,
        auth_ctx,
        resource,
        GROUP,
        params,
        converter,
        Some((kind.to_string(), V::API_VERSION.to_string())),
    )
    .await
}

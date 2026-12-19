//! `GET /` and `GET /index.html`: the index of every path the server lists.
//!
//! Port of `routes.Index.Install` (`staging/src/k8s.io/apiserver/pkg/server/
//! routes/index.go:50-57`), installed by `installAPI` when `Config.EnableIndex`
//! (default true, `config.go:1100-1102`), and `IndexLister.ServeHTTP` (`:70-73`):
//! `responsewriters.WriteRawJSON(StatusOK, metav1.RootPaths{Paths: ...})`, i.e.
//! `application/json` from `json.MarshalIndent(_, "", "  ")`, never negotiated.
//!
//! `Paths` is `ListedPathProviders.ListedPaths()` (`index.go:33-44`), the sorted
//! union over every server in the delegation chain of
//! `APIServerHandler.ListedPaths` (`handler.go:103-113`): the root path of each
//! go-restful web service plus the paths the `PathRecorderMux` exposes
//! (`Handle`/`HandlePrefix`, not the `Unlisted*` variants; `pathrecorder.go:98-105`).
//! Our router has no registry of that kind, so each source is named here.

use axum::{
    extract::State,
    http::{header, StatusCode},
    response::{IntoResponse, Response},
};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_apiserver_handlers_ops::health::{health_checks, HealthEndpoint};
use kubernetes_rs_common::resources::APIService;
use kubernetes_rs_storage::{build_prefix, Storage};
use std::collections::BTreeSet;
use std::sync::Arc;

/// `legacyAPIServiceName` (`kube-aggregator/pkg/apiserver/apiserver.go`): the
/// `v1.` APIService fronts `/api`, and has no `/apis/<group>` discovery path.
const LEGACY_API_SERVICE_NAME: &str = "v1.";

/// Whether `/flagz` and `/statusz` are installed (`flagz.Install` /
/// `statusz.Install`, both `m.Handle`, so both are listed).
#[derive(Clone, Copy, Debug, Default)]
pub struct ZpagesInstalled {
    pub flagz: bool,
    pub statusz: bool,
}

/// The paths of one server in the chain that do not depend on stored state.
fn fixed_paths(zpages: ZpagesInstalled) -> Vec<String> {
    let mut paths: Vec<&str> = vec![
        // Go-restful web service roots: the legacy group (`apiPrefix`) and
        // `routes.Version.Install`.
        "/api",
        "/version",
        // `NonGoRestfulMux.Handle("/apis", ...)` in the aggregator
        // (apiserver.go:293) and the CRD handler (apiextensions apiserver.go:206),
        // and `HandlePrefix("/apis/", ...)` there (:207), which exposes the
        // trailing-slash path too.
        "/apis",
        "/apis/",
        // `routes.MetricsWithReset`/`DefaultMetrics.Install`.
        "/metrics",
        // `OpenAPI.InstallV2` and `InstallV3`: `RegisterOpenAPIVersionedService`
        // handles `/openapi/v2`; `RegisterOpenAPIV3VersionedService`
        // (kube-openapi handler3/handler.go:291-293) handles `/openapi/v3` and
        // `HandlePrefix("/openapi/v3/")`.
        "/openapi/v2",
        "/openapi/v3",
        "/openapi/v3/",
    ];
    if zpages.flagz {
        paths.push("/flagz");
    }
    if zpages.statusz {
        paths.push("/statusz");
    }
    paths.into_iter().map(String::from).collect()
}

/// `healthz.InstallPathHandlerWithHealthyFunc` (healthz.go:211-224): the root
/// path and one `path/<check>` per registered check, for each of the three
/// endpoints.
fn health_paths(state: &Arc<ApiServerState>) -> Vec<String> {
    let mut paths = Vec::new();
    for endpoint in [
        HealthEndpoint::Healthz,
        HealthEndpoint::Livez,
        HealthEndpoint::Readyz,
    ] {
        let root = format!("/{}", endpoint.name());
        for check in health_checks(state, endpoint) {
            paths.push(format!("{root}/{}", check.name));
        }
        paths.push(root);
    }
    paths
}

/// What `AddAPIService` registers for one APIService (apiserver.go:564-595): its
/// `proxyPath` (`/apis/<group>/<version>`, or `/api` for `v1.`) and, apart from
/// the legacy one, the group discovery path `/apis/<group>`.
fn api_service_paths(name: &str, group: &str, version: &str) -> Vec<String> {
    if name == LEGACY_API_SERVICE_NAME {
        return vec!["/api".to_string()];
    }
    vec![format!("/apis/{group}"), format!("/apis/{group}/{version}")]
}

/// `ListedPathProviders.ListedPaths`: the sorted, de-duplicated union.
pub async fn listed_paths(state: &Arc<ApiServerState>, zpages: ZpagesInstalled) -> Vec<String> {
    let mut paths: BTreeSet<String> = fixed_paths(zpages).into_iter().collect();

    // The built-in delegate's go-restful web services: `/api/v1`,
    // `/apis/<group>/<version>`, and the group discovery `/apis/<group>` that
    // `InstallAPIGroups` adds for each (discovery.NewAPIGroupHandler).
    for p in kubernetes_rs_discovery::delegate_listed_paths() {
        if let Some(rest) = p.strip_prefix("/apis/") {
            if let Some(group) = rest.split('/').next() {
                paths.insert(format!("/apis/{group}"));
            }
        }
        paths.insert(p);
    }

    paths.extend(health_paths(state));

    // `serviceaccount.OpenIDMetadataServer.Install` (pkg/routes/
    // openidmetadata.go:57-85): one web service per path, installed only when
    // an issuer and keys are configured (controlplane/apiserver/server.go:104-129).
    if matches!(state.token_manager.openid_config_json(), Ok(Some(_))) {
        paths.insert("/.well-known/openid-configuration".to_string());
        paths.insert("/openid/v1/jwks".to_string());
    }

    // Every APIService, built-in, CRD-autoregistered or aggregated, went through
    // `AddAPIService`.
    let items: Vec<APIService> = state
        .storage
        .list(&build_prefix("apiservices", None))
        .await
        .unwrap_or_default();
    for svc in &items {
        paths.extend(api_service_paths(
            &svc.metadata.name,
            &svc.spec.group,
            &svc.spec.version,
        ));
    }

    paths.into_iter().collect()
}

/// `IndexLister.ServeHTTP` with `StatusOK`.
pub async fn root_index(State(state): State<Arc<ApiServerState>>) -> Response {
    let paths = listed_paths(&state, crate::zpages::installed()).await;
    // `MarshalIndent(_, "", "  ")`: serde_json's pretty printer indents by two
    // spaces and ends without a newline, as Go's does.
    match serde_json::to_string_pretty(&serde_json::json!({ "paths": paths })) {
        Ok(body) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            body,
        )
            .into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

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

fn condition(status: &str, message: String, error: String) -> ComponentCondition {
    ComponentCondition {
        condition_type: "Healthy".to_string(),
        status: status.to_string(),
        message: Some(message).filter(|m| !m.is_empty()),
        error: Some(error).filter(|e| !e.is_empty()),
    }
}

/// `maxRespBodyLength` (pkg/probe/http/http.go).
const MAX_BODY: usize = 10 * 1024;

/// `HttpServer.DoServerCheck` (componentstatus/validator.go) with
/// `DoHTTPProbe` (pkg/probe/http/http.go) and `ToConditionStatus` (rest.go):
/// no certificate verification, no proxy, redirects followed as Go's default
/// client does.
pub async fn http_server_check(url: &str) -> ComponentCondition {
    http_server_check_within(url, PROBE_TIMEOUT).await
}

/// [`http_server_check`] with the client timeout as an argument.
pub async fn http_server_check_within(
    url: &str,
    client_timeout: std::time::Duration,
) -> ComponentCondition {
    // Redirects are followed by hand: a refused one is reported with the raw
    // `Location` header, which reqwest's policy does not see.
    let client = reqwest::Client::builder()
        .danger_accept_invalid_certs(true)
        .no_proxy()
        .pool_max_idle_per_host(0)
        .redirect(reqwest::redirect::Policy::none())
        .user_agent("kube-probe/1.35")
        .build();
    let client = match client {
        Ok(client) => client,
        Err(e) => return condition("Unknown", String::new(), e.to_string()),
    };
    // `http.Client.Timeout` covers the whole chain of redirects.
    let deadline = tokio::time::Instant::now() + client_timeout;
    let mut target = url.to_string();
    let mut requests = 0;
    let mut referer: Option<String> = None;
    let mut response = loop {
        let timeout = deadline.saturating_duration_since(tokio::time::Instant::now());
        let mut request = client.get(&target).timeout(timeout);
        if let Some(referer) = &referer {
            request = request.header(reqwest::header::REFERER, referer);
        }
        let response = match request.send().await {
            Ok(response) => response,
            // "Convert errors into failures to catch timeouts."
            Err(e) => return condition("False", url_error(&target, &e), String::new()),
        };
        requests += 1;
        let status = response.status().as_u16();
        let Some(location) = response
            .headers()
            .get(reqwest::header::LOCATION)
            .filter(|_| matches!(status, 301 | 302 | 303 | 307 | 308))
        else {
            break response;
        };
        let raw = String::from_utf8_lossy(location.as_bytes()).into_owned();
        if raw.is_empty() {
            break response;
        }
        let next = match response.url().join(&raw) {
            Ok(next) => next,
            Err(e) => {
                let message =
                    format!("Get \"{target}\": failed to parse Location header \"{raw}\": {e}");
                return condition("False", message, String::new());
            }
        };
        // `defaultCheckRedirect`.
        if requests >= 10 {
            let message = format!("Get \"{raw}\": stopped after 10 redirects");
            return condition("False", message, String::new());
        }
        referer = referer_for(response.url(), &next);
        target = next.to_string();
    };
    let status = response.status();
    let mut body = Vec::new();
    while body.len() < MAX_BODY {
        match response.chunk().await {
            Ok(Some(chunk)) => body.extend_from_slice(&chunk),
            Ok(None) => break,
            // The bare read error, not a `url.Error`; `DoServerCheck` turns a
            // probe error into `Unknown`.
            Err(e) if e.is_timeout() => {
                let error = "context deadline exceeded (Client.Timeout or context \
                             cancellation while reading body)";
                return condition("Unknown", String::new(), error.to_string());
            }
            Err(e) => return condition("Unknown", String::new(), root_cause(&e).to_string()),
        }
    }
    body.truncate(MAX_BODY);
    let body = String::from_utf8_lossy(&body);
    if status.is_success() {
        condition("True", body.into_owned(), String::new())
    } else if status.is_redirection() {
        let message = format!("Probe terminated redirects, Response body: {body}");
        condition("Unknown", message, String::new())
    } else {
        let message = format!("HTTP probe failed with statuscode: {}", status.as_u16());
        condition("False", message, String::new())
    }
}

/// `refererForURL` (net/http/client.go): the previous URL without its
/// credentials, and nothing from https to http.
fn referer_for(last: &reqwest::Url, next: &reqwest::Url) -> Option<String> {
    if last.scheme() == "https" && next.scheme() == "http" {
        return None;
    }
    let mut referer = last.clone();
    let _ = referer.set_username("");
    let _ = referer.set_password(None);
    Some(referer.to_string())
}

fn root_cause<'a>(
    error: &'a (dyn std::error::Error + 'static),
) -> &'a (dyn std::error::Error + 'static) {
    match error.source() {
        Some(source) => root_cause(source),
        None => error,
    }
}

/// Go's `url.Error`: `Get "<url>": <cause>`. A failed connect is the
/// `net.OpError` text, `dial tcp <address>: connect: <errno>`, and an expired
/// `Client.Timeout` says so.
fn url_error(url: &str, error: &reqwest::Error) -> String {
    let cause = root_cause(error);
    let mut cause_text = cause.to_string();
    if error.is_timeout() {
        cause_text = "context deadline exceeded (Client.Timeout exceeded while awaiting headers)"
            .to_string();
    } else if let Some(errno) = cause
        .downcast_ref::<std::io::Error>()
        .filter(|e| error.is_connect() && e.raw_os_error().is_some())
    {
        // Go's errno strings are the C library's, without a leading capital.
        let text = errno.to_string();
        let text = text.split(" (os error").next().unwrap_or_default();
        let mut chars = text.chars();
        let errno: String = chars
            .next()
            .map(|c| c.to_ascii_lowercase())
            .into_iter()
            .chain(chars)
            .collect();
        let address = reqwest::Url::parse(url)
            .ok()
            .and_then(|u| Some(format!("{}:{}", u.host_str()?, u.port_or_known_default()?)));
        cause_text = format!("dial tcp {}: connect: {errno}", address.unwrap_or_default());
    }
    format!("Get \"{url}\": {cause_text}")
}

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
    let condition = match probe {
        Ok(Ok(())) => condition("True", "ok".to_string(), String::new()),
        Ok(Err(e)) => condition("False", String::new(), e.to_string()),
        Err(_) => condition(
            "False",
            String::new(),
            "error getting data from etcd: context deadline exceeded".to_string(),
        ),
    };
    Some(ComponentStatus::new(format!("etcd-{ix}")).with_conditions(vec![condition]))
}

/// The `HttpServer` entries of `serversToValidate`
/// (pkg/registry/core/rest/storage_core.go), on the components' default
/// secure ports.
const HTTP_SERVERS: [(&str, &str); 2] = [
    ("scheduler", "https://127.0.0.1:10259/healthz"),
    ("controller-manager", "https://127.0.0.1:10257/healthz"),
];

async fn http_status(name: &str, url: &str) -> ComponentStatus {
    ComponentStatus::new(name).with_conditions(vec![http_server_check(url).await])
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

    let etcd = name
        .strip_prefix("etcd-")
        .and_then(|ix| ix.parse::<usize>().ok().filter(|i| i.to_string() == ix));
    let http = HTTP_SERVERS.iter().find(|(server, _)| *server == name);
    let component_status = match (http, etcd) {
        (Some((_, url)), _) => Some(http_status(&name, url).await),
        (_, Some(ix)) => etcd_status(&_state, ix).await,
        _ => None,
    }
    .ok_or_else(|| {
        // `apierrors.NewNotFound(api.Resource("componentstatus"), name)`.
        kubernetes_rs_common::Error::NotFound(format!("componentstatus \"{name}\" not found"))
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

    // `REST.List` checks every server concurrently.
    let [(a, a_url), (b, b_url)] = HTTP_SERVERS;
    let etcd_count = 1 + _state.storage.etcd_override_config_targets().len();
    let etcd = futures::future::join_all((0..etcd_count).map(|ix| etcd_status(&_state, ix)));
    let (first, second, etcd) = tokio::join!(http_status(a, a_url), http_status(b, b_url), etcd);
    let mut components = vec![first, second];
    components.extend(etcd.into_iter().flatten());
    // `matchesPredicate` (rest.go).
    kubernetes_rs_apiserver_defaults::filtering::apply_selectors(
        &mut components,
        &params,
        kubernetes_rs_common::field_label::ResourceType::new("", "v1", "ComponentStatus"),
    )?;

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

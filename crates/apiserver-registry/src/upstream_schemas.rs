//! Upstream's vendored OpenAPI v3 `components.schemas`, shared by the OpenAPI
//! handlers and the field manager / server-side apply type lookup.
//!
//! Lives under `registry` (not `handlers`) so `registry::{fieldmanager,ssa}`
//! need no dependency on the handler layer.

/// Upstream's generated `components.schemas` for a group-version, vendored
/// from release-1.35 `api/openapi-spec/v3` by
/// `scripts/sync-upstream-openapi.sh`. Every group-version the `/openapi/v3`
/// index publishes is served from upstream's definitions.
pub fn upstream_v3_schemas(
    group: &str,
    version: &str,
) -> Option<&'static serde_json::Map<String, serde_json::Value>> {
    use std::collections::HashMap;
    use std::sync::{Mutex, OnceLock};
    let src: &'static str = match (group, version) {
        ("", "v1") => include_str!("../../api-server/openapi/upstream/v1.35/api__v1.schemas.json"),
        ("admissionregistration.k8s.io", "v1") => include_str!(
            "../../api-server/openapi/upstream/v1.35/admissionregistration.k8s.io__v1.schemas.json"
        ),
        ("admissionregistration.k8s.io", "v1beta1") => include_str!(
            "../../api-server/openapi/upstream/v1.35/admissionregistration.k8s.io__v1beta1.schemas.json"
        ),
        ("apiextensions.k8s.io", "v1") => {
            include_str!("../../api-server/openapi/upstream/v1.35/apiextensions.k8s.io__v1.schemas.json")
        }
        ("apiregistration.k8s.io", "v1") => {
            include_str!("../../api-server/openapi/upstream/v1.35/apiregistration.k8s.io__v1.schemas.json")
        }
        ("apps", "v1") => include_str!("../../api-server/openapi/upstream/v1.35/apps__v1.schemas.json"),
        ("authentication.k8s.io", "v1") => {
            include_str!("../../api-server/openapi/upstream/v1.35/authentication.k8s.io__v1.schemas.json")
        }
        ("authorization.k8s.io", "v1") => {
            include_str!("../../api-server/openapi/upstream/v1.35/authorization.k8s.io__v1.schemas.json")
        }
        ("autoscaling", "v1") => {
            include_str!("../../api-server/openapi/upstream/v1.35/autoscaling__v1.schemas.json")
        }
        ("autoscaling", "v2") => {
            include_str!("../../api-server/openapi/upstream/v1.35/autoscaling__v2.schemas.json")
        }
        ("batch", "v1") => include_str!("../../api-server/openapi/upstream/v1.35/batch__v1.schemas.json"),
        ("certificates.k8s.io", "v1") => {
            include_str!("../../api-server/openapi/upstream/v1.35/certificates.k8s.io__v1.schemas.json")
        }
        ("certificates.k8s.io", "v1alpha1") => {
            include_str!("../../api-server/openapi/upstream/v1.35/certificates.k8s.io__v1alpha1.schemas.json")
        }
        ("certificates.k8s.io", "v1beta1") => {
            include_str!("../../api-server/openapi/upstream/v1.35/certificates.k8s.io__v1beta1.schemas.json")
        }
        ("coordination.k8s.io", "v1") => {
            include_str!("../../api-server/openapi/upstream/v1.35/coordination.k8s.io__v1.schemas.json")
        }
        ("discovery.k8s.io", "v1") => {
            include_str!("../../api-server/openapi/upstream/v1.35/discovery.k8s.io__v1.schemas.json")
        }
        ("events.k8s.io", "v1") => {
            include_str!("../../api-server/openapi/upstream/v1.35/events.k8s.io__v1.schemas.json")
        }
        ("flowcontrol.apiserver.k8s.io", "v1") => include_str!(
            "../../api-server/openapi/upstream/v1.35/flowcontrol.apiserver.k8s.io__v1.schemas.json"
        ),
        ("internal.apiserver.k8s.io", "v1alpha1") => include_str!(
            "../../api-server/openapi/upstream/v1.35/internal.apiserver.k8s.io__v1alpha1.schemas.json"
        ),
        ("networking.k8s.io", "v1") => {
            include_str!("../../api-server/openapi/upstream/v1.35/networking.k8s.io__v1.schemas.json")
        }
        ("networking.k8s.io", "v1beta1") => {
            include_str!("../../api-server/openapi/upstream/v1.35/networking.k8s.io__v1beta1.schemas.json")
        }
        ("node.k8s.io", "v1") => {
            include_str!("../../api-server/openapi/upstream/v1.35/node.k8s.io__v1.schemas.json")
        }
        ("policy", "v1") => include_str!("../../api-server/openapi/upstream/v1.35/policy__v1.schemas.json"),
        ("rbac.authorization.k8s.io", "v1") => {
            include_str!("../../api-server/openapi/upstream/v1.35/rbac.authorization.k8s.io__v1.schemas.json")
        }
        ("resource.k8s.io", "v1") => {
            include_str!("../../api-server/openapi/upstream/v1.35/resource.k8s.io__v1.schemas.json")
        }
        ("resource.k8s.io", "v1alpha3") => {
            include_str!("../../api-server/openapi/upstream/v1.35/resource.k8s.io__v1alpha3.schemas.json")
        }
        ("scheduling.k8s.io", "v1") => {
            include_str!("../../api-server/openapi/upstream/v1.35/scheduling.k8s.io__v1.schemas.json")
        }
        ("storagemigration.k8s.io", "v1beta1") => include_str!(
            "../../api-server/openapi/upstream/v1.35/storagemigration.k8s.io__v1beta1.schemas.json"
        ),
        ("storage.k8s.io", "v1") => {
            include_str!("../../api-server/openapi/upstream/v1.35/storage.k8s.io__v1.schemas.json")
        }
        _ => return None,
    };
    // One parsed copy per group-version, leaked so callers get `'static`.
    type Schemas = serde_json::Map<String, serde_json::Value>;
    static CACHE: OnceLock<Mutex<HashMap<(String, String), &'static Schemas>>> = OnceLock::new();
    let mut cache = CACHE.get_or_init(Default::default).lock().ok()?;
    let key = (group.to_string(), version.to_string());
    if let Some(hit) = cache.get(&key) {
        return Some(hit);
    }
    let parsed: serde_json::Map<String, serde_json::Value> =
        serde_json::from_str(src).unwrap_or_default();
    let leaked: &'static _ = Box::leak(Box::new(parsed));
    cache.insert(key, leaked);
    Some(leaked)
}

//! The `typeConverter` of the built-in kinds (#2734).
//!
//! Upstream builds one `TypeConverter` from the OpenAPI models of every served
//! type (`managedfields.NewTypeConverter`, typeconverter.go:62-81, fed by
//! `kube-apiserver`'s `openapi.GetOpenAPIDefinitions`). This tree vendors the
//! release-1.35 OpenAPI v3 `components.schemas` for `apps/v1` and `batch/v1`
//! (`registry::upstream_schemas::upstream_v3_schemas`), which also carry the `core/v1`
//! types their pod templates reference and `ObjectMeta`. A kind with no
//! vendored definition gets `None`, and the field manager falls back to its
//! name-driven table.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use kubernetes_rs_common::fieldmanager::schema::Type;

/// The schema of `kind` in `api_version` (`group/version`, or `version` for
/// the core group), built once.
pub fn builtin(api_version: &str, kind: &str) -> Option<Arc<Type>> {
    type Cache = Mutex<HashMap<(String, String), Option<Arc<Type>>>>;
    static CACHE: OnceLock<Cache> = OnceLock::new();
    let cache = CACHE.get_or_init(Default::default);
    let key = (api_version.to_string(), kind.to_string());
    if let Some(hit) = cache.lock().ok()?.get(&key) {
        return hit.clone();
    }
    let built = build(api_version, kind).map(Arc::new);
    cache.lock().ok()?.insert(key, built.clone());
    built
}

/// The definition whose `x-kubernetes-group-version-kind` names this kind:
/// how `NewTypeConverter` keys the models by GVK (typeconverter.go:62-81,
/// `openapi.GetModelName` of each served type).
fn build(api_version: &str, kind: &str) -> Option<Type> {
    let (schemas, definition) = find_definition(api_version, kind)?;
    Type::from_openapi(schemas, definition)
}

type Schemas = serde_json::Map<String, serde_json::Value>;

fn find_definition(api_version: &str, kind: &str) -> Option<(&'static Schemas, &'static String)> {
    use crate::upstream_schemas::upstream_v3_schemas;
    let (group, version) = api_version.split_once('/').unwrap_or(("", api_version));
    let schemas = upstream_v3_schemas(group, version)?;
    let definition = schemas.iter().find_map(|(name, def)| {
        def.get("x-kubernetes-group-version-kind")?
            .as_array()?
            .iter()
            .any(|g| {
                g.get("group").and_then(|v| v.as_str()).unwrap_or_default() == group
                    && g.get("version").and_then(|v| v.as_str()) == Some(version)
                    && g.get("kind").and_then(|v| v.as_str()) == Some(kind)
            })
            .then_some(name)
    })?;
    Some((schemas, definition))
}

/// Whether a served group version has this kind. Not cached: a request body
/// names both.
pub fn is_served(api_version: &str, kind: &str) -> bool {
    find_definition(api_version, kind).is_some()
}

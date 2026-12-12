//! Port of `k8s.io/component-base/configz/configz.go`: a process-wide registry
//! of component configurations served as JSON on `/configz`.
//!
//! The registry is an instance rather than a package global so tests do not
//! share state; the scheduler holds one and registers `"componentconfig"`
//! (cmd/kube-scheduler/app/server.go:179-185).

use axum::{
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::any,
    Router,
};
use std::{collections::BTreeMap, sync::Arc, sync::RwLock};

/// `DefaultConfigzPath` (configz.go).
pub const DEFAULT_CONFIGZ_PATH: &str = "/configz";

/// `configs` + `configsGuard` (configz.go).
#[derive(Default)]
pub struct ConfigRegistry {
    configs: RwLock<BTreeMap<String, serde_json::Value>>,
}

impl ConfigRegistry {
    /// `New`: register `name` with an unset (`null`) value; a duplicate name
    /// is an error (`register config %q twice`).
    pub fn new_config(&self, name: &str) -> Result<(), String> {
        let mut configs = self.configs.write().unwrap_or_else(|e| e.into_inner());
        if configs.contains_key(name) {
            return Err(format!("register config {name:?} twice"));
        }
        configs.insert(name.to_owned(), serde_json::Value::Null);
        Ok(())
    }

    /// `Config.Set`: replace the value. Errors if `name` is not registered
    /// (upstream's handle only exists after `New`).
    pub fn set(&self, name: &str, value: serde_json::Value) -> Result<(), String> {
        let mut configs = self.configs.write().unwrap_or_else(|e| e.into_inner());
        match configs.get_mut(name) {
            Some(v) => {
                *v = value;
                Ok(())
            }
            None => Err(format!("config {name:?} is not registered")),
        }
    }

    /// `Config.Delete`: unregister; absent names are ignored.
    pub fn delete(&self, name: &str) {
        self.configs
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .remove(name);
    }

    /// `write`: marshal every registered config as one JSON object.
    fn marshal(&self) -> Result<Vec<u8>, serde_json::Error> {
        serde_json::to_vec(&*self.configs.read().unwrap_or_else(|e| e.into_inner()))
    }
}

/// `handle`/`write` (configz.go): `200` with the JSON object and
/// `Content-Type: application/json`, `X-Content-Type-Options: nosniff`; a
/// marshal failure is a `500` with `error marshaling json: ...`.
pub async fn handle(registry: Arc<ConfigRegistry>) -> Response {
    match registry.marshal() {
        Ok(b) => (
            [
                (header::CONTENT_TYPE, "application/json"),
                (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            ],
            b,
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("error marshaling json: {e}\n"),
        )
            .into_response(),
    }
}

/// `InstallHandler`: a router serving [`DEFAULT_CONFIGZ_PATH`], to be merged
/// into the secure-port mux. Like `m.Handle(path, http.HandlerFunc(handle))` on
/// Go's mux, every HTTP method reaches the handler (`any`, not `get`).
pub fn install_handler(registry: Arc<ConfigRegistry>) -> Router {
    Router::new().route(
        DEFAULT_CONFIGZ_PATH,
        any(move || handle(Arc::clone(&registry))),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn body(r: Response) -> (StatusCode, String, Option<String>) {
        let status = r.status();
        let nosniff = r
            .headers()
            .get(header::X_CONTENT_TYPE_OPTIONS)
            .map(|v| v.to_str().unwrap().to_owned());
        let b = axum::body::to_bytes(r.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, String::from_utf8(b.to_vec()).unwrap(), nosniff)
    }

    #[tokio::test]
    async fn serves_registered_configs_as_json() {
        let reg = Arc::new(ConfigRegistry::default());
        reg.new_config("componentconfig").unwrap();
        // Unset until Set, like a `Config` with a nil `val`.
        let (s, b, _) = body(handle(Arc::clone(&reg)).await).await;
        assert_eq!(
            (s, b.as_str()),
            (StatusCode::OK, r#"{"componentconfig":null}"#)
        );
        reg.set(
            "componentconfig",
            serde_json::json!({"kind": "KubeSchedulerConfiguration"}),
        )
        .unwrap();
        let (s, b, nosniff) = body(handle(Arc::clone(&reg)).await).await;
        assert_eq!(s, StatusCode::OK);
        assert_eq!(
            b,
            r#"{"componentconfig":{"kind":"KubeSchedulerConfiguration"}}"#
        );
        assert_eq!(nosniff.as_deref(), Some("nosniff"));
    }

    #[test]
    fn duplicate_registration_and_delete() {
        let reg = ConfigRegistry::default();
        reg.new_config("a").unwrap();
        assert_eq!(
            reg.new_config("a").unwrap_err(),
            "register config \"a\" twice"
        );
        assert!(reg.set("missing", serde_json::Value::Null).is_err());
        reg.delete("a");
        reg.delete("a"); // absent: no-op
        reg.new_config("a").unwrap();
    }

    #[tokio::test]
    async fn router_serves_configz_path() {
        use axum::body::Body;
        use axum::http::Request;
        let reg = Arc::new(ConfigRegistry::default());
        reg.new_config("c").unwrap();
        let app = install_handler(reg);
        let r = tower_oneshot(app, "/configz").await;
        assert_eq!(r.0, StatusCode::OK);
        assert_eq!(r.1, r#"{"c":null}"#);
        let r = tower_oneshot(install_handler(Arc::default()), "/other").await;
        assert_eq!(r.0, StatusCode::NOT_FOUND);
        // Go's `Handle(path, HandlerFunc)` is not method-restricted: POST (and
        // every other method) reaches the handler.
        let reg = Arc::new(ConfigRegistry::default());
        reg.new_config("c").unwrap();
        for method in ["POST", "PUT", "DELETE", "HEAD"] {
            let resp = tower::ServiceExt::oneshot(
                install_handler(Arc::clone(&reg)),
                Request::builder()
                    .method(method)
                    .uri("/configz")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
            assert_eq!(resp.status(), StatusCode::OK, "{method}");
        }

        async fn tower_oneshot(app: Router, path: &str) -> (StatusCode, String) {
            use tower::ServiceExt;
            let resp = app
                .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
                .await
                .unwrap();
            let s = resp.status();
            let b = axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap();
            (s, String::from_utf8(b.to_vec()).unwrap())
        }
    }
}

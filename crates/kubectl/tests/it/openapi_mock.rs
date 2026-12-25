//! The `/openapi/v3` answers of a server that validates fields itself, for the
//! mock servers of commands that build a validator.

use serde_json::json;

pub fn openapi(path: &str) -> Option<String> {
    let patch = |kind: &str| {
        json!({"patch": {
            "x-kubernetes-group-version-kind": {"group": "", "version": "v1", "kind": kind},
            "parameters": [{"name": "fieldValidation", "in": "query"}],
        }})
    };
    match path {
        "/openapi/v3" => Some(
            json!({"paths": {"api/v1": {"serverRelativeURL": "/openapi/v3/api/v1"}}}).to_string(),
        ),
        "/openapi/v3/api/v1" => Some(
            json!({"paths": {
                "/api/v1/namespaces/{namespace}/configmaps/{name}": patch("ConfigMap"),
                "/api/v1/namespaces/{name}": patch("Namespace"),
                "/api/v1/namespaces/{namespace}/pods/{name}": patch("Pod"),
            }})
            .to_string(),
        ),
        _ => None,
    }
}

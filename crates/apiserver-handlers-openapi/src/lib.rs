//! OpenAPI handlers: the /openapi/v2 swagger document and the /openapi/v3 per-group-version documents.
//! Split out of `kubernetes-rs-api-server` (#5497); the api-server re-exports each module as `handlers::<name>`,
//! so existing paths keep working.

pub mod openapi;
pub mod routes;
pub mod serve_content;

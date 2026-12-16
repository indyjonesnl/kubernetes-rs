//! REST-verb layer of the kubernetes-rs api-server: `ApiServerState` and the generic create/get/update/patch/delete
//! handlers (`endpoints`). Split out of `kubernetes-rs-api-server` (#5497) so an edit to a resource handler no longer
//! recompiles them. The api-server re-exports both modules, so existing `kubernetes_rs_api_server::{state, endpoints}`
//! paths keep working.

pub mod endpoints;
pub mod extensions;
pub mod state;

//! Core-group handlers: the route table plus re-exports of the three leaf crates the handlers live in
//! (`-core-network`, `-core-config`, `-core-capacity`). Split out of `kubernetes-rs-api-server` (#5497);
//! the api-server re-exports each module as `handlers::<name>`, so existing paths keep working.

pub use kubernetes_rs_apiserver_handlers_core_capacity::{
    limitrange, persistentvolume, persistentvolumeclaim, podtemplate, replicationcontroller,
    resourcequota,
};
pub use kubernetes_rs_apiserver_handlers_core_config::{
    componentstatus, configmap, event, namespace, secret, service_account,
};
pub use kubernetes_rs_apiserver_handlers_core_network::{
    endpoints, endpointslice, registry, service,
};

pub mod routes;

/// Every core-group watch handler, merged from the three leaf crates.
pub mod watches {
    pub use kubernetes_rs_apiserver_handlers_core_capacity::watches::*;
    pub use kubernetes_rs_apiserver_handlers_core_config::watches::*;
    pub use kubernetes_rs_apiserver_handlers_core_network::watches::*;
}

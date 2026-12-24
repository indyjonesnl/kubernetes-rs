//! Pod and node resource handlers of the kubernetes-rs api-server: Pod (with its subresources and the kubelet/node proxy), node connection resolution and Node.
//! Split out of `kubernetes-rs-api-server` (#5497); the api-server re-exports each module as `handlers::<name>`,
//! so existing paths keep working.

pub mod node;
pub mod node_conn;
pub mod pod;
pub mod pod_location;
pub mod pod_subresources;
pub mod proxy;
pub mod routes;
pub mod service_location;
pub mod watches;

//! Core-group handlers: namespace, service, endpoints, endpointslice, configmap, secret, serviceaccount, event, limitrange, resourcequota, persistentvolume(+claim), podtemplate, replicationcontroller, componentstatus.
//! Split out of `kubernetes-rs-api-server` (#5497); the api-server re-exports each module as `handlers::<name>`,
//! so existing paths keep working.

pub mod componentstatus;
pub mod configmap;
pub mod endpoints;
pub mod endpointslice;
pub mod event;
pub mod limitrange;
pub mod namespace;
pub mod persistentvolume;
pub mod persistentvolumeclaim;
pub mod podtemplate;
pub mod registry;
pub mod replicationcontroller;
pub mod resourcequota;
pub mod routes;
pub mod secret;
pub mod service;
pub mod service_account;
pub mod watches;

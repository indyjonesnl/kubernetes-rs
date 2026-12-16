//! Strategies and stores for the core (`""`) API group, split out of `kubernetes-rs-apiserver-registry` (#5497)
//! so a core-group edit does not rebuild the registry base or the layers below the handlers — — upstream's
//! `pkg/registry/core/<resource>/`.

pub mod configmap;
pub mod endpoint;
pub mod event;
pub mod limitrange;
pub mod node;
pub mod persistentvolume;
pub mod persistentvolumeclaim;
pub mod pod;
pub mod podtemplate;
pub mod replicationcontroller;
pub mod resourcequota;
pub mod secret;
pub mod service;
pub mod serviceaccount;

/// `core::namespace` lives in the registry base (`apiserver-admission` uses it); re-exported so
/// `registry::core::namespace` keeps resolving.
pub use kubernetes_rs_apiserver_registry::namespace;

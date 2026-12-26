//! `apiextensions.k8s.io`: CustomResourceDefinition and its conversion webhook, split out of
//! `kubernetes-rs-apiserver-registry` (#5497) so a CRD edit rebuilds only this crate, the apiextensions handler and
//! `api-server`, not the base registry or the other handler crates.

pub mod condition_controllers;
pub mod controller_queue;
pub mod controllers;
pub mod conversion;
mod conversion_metrics;
pub mod crd_schema;
pub mod customresource;
pub mod customresourcedefinition;
pub mod finalizer_queue;
pub mod tableconvertor;
pub mod validation_metrics;

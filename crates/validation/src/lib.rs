//! Validation primitives ported from upstream Kubernetes
//! `k8s.io/apimachinery/pkg/util/validation` and
//! `k8s.io/apimachinery/pkg/apis/meta/v1/validation`.
//!
//! See [`field`] for the [`field::Error`] / [`field::Path`] types and
//! [`metav1`] for the metav1 validators.

pub use kubernetes_rs_validation_base::{field, go_regexp, gomail, isprint};
// Moved to `kubernetes-rs-validation-meta` so the structural-schema code does not need the per-resource validators.
pub use kubernetes_rs_validation_meta::{metav1, objectmeta, structural};
pub mod apiservice;
pub mod apps;
pub mod authorization;
pub mod certificatesigningrequest;
pub mod clustertrustbundle;
pub mod configmap;
pub mod controllerrevision;
pub mod crd;
pub mod crd_openapi_schema;
pub mod cronjob;
pub mod csidriver;
pub mod csinode;
pub mod csistoragecapacity;
pub mod deviceclass;
pub mod devicetaintrule;
pub mod endpoints;
pub mod endpointslice;
pub mod events;
pub mod flowcontrol_bootstrap;
pub mod flowschema;
pub mod go_pod_template;
mod gojson;
pub mod helpers_extra;
pub mod hpa;
pub mod ingress;
pub mod ingressclass;
pub mod ipaddress;
pub mod job;
pub mod lease;
pub mod leasecandidate;
pub mod limitrange;
pub mod mutating_admission_policy;
pub mod namespace;
pub mod networkpolicy;
pub mod node;
pub mod pdb;
pub mod persistentvolume;
pub mod pod;
pub mod pod_options;
pub mod pod_resources;
pub mod pod_security_context_values;
pub mod pod_spec_extra;
pub mod pod_spec_linux;
pub mod pod_status;
pub mod pod_subresource;
pub mod podcertificaterequest;
pub mod podtemplate;
pub mod priorityclass;
pub mod prioritylevelconfiguration;
pub mod pvc;
pub mod rbac;
pub mod replicationcontroller;
pub mod resource_divisor;
pub mod resourceclaim;
pub mod resourcequota;
pub mod resourceslice;
pub use kubernetes_rs_common::robfig_cron;
pub mod runtimeclass;
pub mod secret;
pub mod service;
pub mod servicecidr;
pub mod storageclass;
pub mod storageversion;
pub mod storageversionmigration;
pub mod token_request;
pub mod validating_admission_policy;
pub mod volumeattachment;
pub mod volumeattributesclass;
pub mod webhookconfiguration;
pub mod windows_options;

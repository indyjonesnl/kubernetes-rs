pub mod attach_detach;
pub use kubernetes_rs_controller_certs::bootstrap_signer;
pub use kubernetes_rs_controller_certs::bootstrap_token_cleaner;
pub use kubernetes_rs_controller_certs::ca_file_loader;
pub use kubernetes_rs_controller_support::bootstrap_secret_util;
pub mod cascade_tests;
pub use kubernetes_rs_controller_certs::cert_authority;
pub use kubernetes_rs_controller_certs::certificate_signing_request;
pub use kubernetes_rs_controller_node::cidrset_metrics;
pub mod cloud_node_lifecycle;
pub mod clustertrustbundle_publisher;
pub use kubernetes_rs_controller_apps::controller_history;
pub use kubernetes_rs_controller_apps::controller_ref_manager;
pub use kubernetes_rs_controller_apps::daemonset;
pub use kubernetes_rs_controller_apps::daemonset_util;
pub use kubernetes_rs_controller_apps::deployment;
pub use kubernetes_rs_controller_apps::deployment_util;
pub use kubernetes_rs_controller_batch::cronjob;
pub use kubernetes_rs_controller_certs::csr_approver_recognizers;
pub use kubernetes_rs_controller_certs::csr_cleaner;
pub use kubernetes_rs_controller_certs::csr_sar_approver;
pub use kubernetes_rs_controller_certs::csr_signer_verify;
pub use kubernetes_rs_controller_csi::csi_attacher;
pub use kubernetes_rs_controller_csi::csi_capacity;
pub use kubernetes_rs_controller_csi::csi_capacity_metrics;
pub use kubernetes_rs_controller_csi::csi_capacity_refresh;
pub use kubernetes_rs_controller_csi::csi_provisioner;
pub use kubernetes_rs_controller_csi::csi_resizer;
pub use kubernetes_rs_controller_csi::csi_topology;
pub use kubernetes_rs_controller_node::device_taint_eviction;
pub use kubernetes_rs_controller_node::device_taint_eviction_metrics;
pub use kubernetes_rs_controller_support::controller_utils;
pub mod dynamic_provisioner;
pub use kubernetes_rs_controller_batch::job;
pub use kubernetes_rs_controller_certs::legacy_serviceaccount_token_cleaner;
pub use kubernetes_rs_controller_endpoints::endpoints;
pub use kubernetes_rs_controller_endpoints::endpoints_tracker;
pub use kubernetes_rs_controller_endpoints::endpointslice;
pub use kubernetes_rs_controller_endpoints::endpointslice_tracker;
pub use kubernetes_rs_controller_endpoints::endpointslicemirroring;
pub use kubernetes_rs_controller_ephemeral::ephemeral_volume;
pub use kubernetes_rs_controller_ephemeral::ephemeral_volume_metrics;
pub use kubernetes_rs_controller_hpa::hpa;
pub use kubernetes_rs_controller_hpa::hpa_behavior;
pub use kubernetes_rs_controller_hpa::hpa_metrics_client;
pub use kubernetes_rs_controller_hpa::hpa_pod_grouping;
pub use kubernetes_rs_controller_hpa::hpa_replica_calculator;
pub use kubernetes_rs_controller_lifecycle::garbage_collector;
pub use kubernetes_rs_controller_lifecycle::gc_graph;
pub use kubernetes_rs_controller_lifecycle::gc_monitors;
pub use kubernetes_rs_controller_lifecycle::gc_workers;
pub use kubernetes_rs_controller_lifecycle::namespace;
pub use kubernetes_rs_controller_node::node;
pub use kubernetes_rs_controller_node::node_ipam;
pub use kubernetes_rs_controller_node::node_lifecycle_metrics;
pub use kubernetes_rs_controller_node::node_lifecycle_queue;
pub use kubernetes_rs_controller_node::node_lifecycle_zone;
pub use kubernetes_rs_controller_support::expectations;
pub use kubernetes_rs_controller_support::job_tracking;
pub mod pcr_cleaner;
pub use kubernetes_rs_controller_apps::pod_control;
pub use kubernetes_rs_controller_node::podgc;
pub use kubernetes_rs_controller_node::podgc_metrics;
pub use kubernetes_rs_controller_pdb::pod_disruption_budget;
pub use kubernetes_rs_controller_support::pod_informer;
pub mod priorityclass;
pub use kubernetes_rs_controller_apps::replicaset;
pub use kubernetes_rs_controller_apps::replicationcontroller;
pub use kubernetes_rs_controller_certs::root_ca_cert_publisher;
pub use kubernetes_rs_controller_certs::sa_token_api;
pub use kubernetes_rs_controller_certs::sa_token_source;
pub use kubernetes_rs_controller_csi::pv_protection;
pub use kubernetes_rs_controller_csi::pvc_protection;
pub use kubernetes_rs_controller_ephemeral::selinux_warning;
pub use kubernetes_rs_controller_lifecycle::resource_quota;
pub use kubernetes_rs_controller_node::resourceclaim;
pub use kubernetes_rs_controller_pv::pv_binder;
pub use kubernetes_rs_controller_pv::pv_recycler;
pub use kubernetes_rs_controller_support::quota_admission_double;
pub mod service;
pub use kubernetes_rs_controller_certs::serviceaccount;
pub mod servicecidr;
pub use kubernetes_rs_controller_apps::stateful_set_utils;
pub use kubernetes_rs_controller_apps::statefulset;
pub use kubernetes_rs_controller_support::status_subresource_double;
pub mod storage_class;
pub use kubernetes_rs_controller_lifecycle::storage_version_migrator;
pub use kubernetes_rs_controller_lifecycle::storage_version_migrator_rv;
pub use kubernetes_rs_controller_lifecycle::storage_version_migrator_svm;
pub use kubernetes_rs_controller_support::storage_list_watch;
pub mod storageversiongc;
pub use kubernetes_rs_controller_endpoints::trigger_time_tracker;
pub use kubernetes_rs_controller_node::taint_eviction;
pub use kubernetes_rs_controller_node::taint_eviction_timed_workers;
pub mod ttl;
pub mod ttl_after_finished;
pub use kubernetes_rs_controller_csi::vac_protection;
pub use kubernetes_rs_controller_node::typed_workqueue;
pub use kubernetes_rs_controller_support::controller_helpers::{
    is_already_exists, is_already_exists_anyhow, propagate_sa_image_pull_secrets,
};
pub use kubernetes_rs_controller_support::uid_precondition_double;
pub mod vap_status;
pub mod volume_data_source_validator;
pub use kubernetes_rs_controller_pv::volume_expansion;
// Shared with the api-server, which runs them in-process (as upstream does).
pub use kubernetes_rs_controller_core::{apiservice, clusterrole_aggregation};
pub mod worker_pool;

/// Every controller's Prometheus series: the `legacyregistry` equivalent
/// served on the controller-manager `/metrics`.
pub fn metric_families() -> Vec<prometheus::proto::MetricFamily> {
    let mut families = cidrset_metrics::families();
    families.extend(ephemeral_volume_metrics::families());
    families.extend(node_lifecycle_metrics::families());
    families.extend(kubernetes_rs_controller_apps::replicaset_metrics::families());
    families.extend(csi_capacity_metrics::families());
    families.extend(selinux_warning::metrics::families());
    families.extend(podgc_metrics::families());
    families.extend(device_taint_eviction_metrics::families());
    // Process-global `legacyregistry` (prometheus default registry): holds
    // `version_info` from `ComponentGlobalsRegistry.AddMetrics()`
    // (cmd/kube-controller-manager/app/controllermanager.go:146).
    families.extend(prometheus::default_registry().gather());
    families.sort_by(|a, b| a.name().cmp(b.name()));
    families
}

/// `Registry.Reset` over those series.
pub fn reset_metrics() {
    cidrset_metrics::reset();
    node_lifecycle_metrics::reset();
    csi_capacity_metrics::reset();
    podgc_metrics::reset();
    kubernetes_rs_common::observability::reset_registered();
}

/// `legacyregistry.HandlerWithReset()` over [`metric_families`].
pub fn metrics_handler() -> axum::routing::MethodRouter {
    kubernetes_rs_common::promhttp::handler_with_reset(metric_families, reset_metrics)
}

/// [`metric_families`] in text exposition format.
pub fn gather_metrics() -> String {
    use prometheus::Encoder;
    let mut buf = Vec::new();
    prometheus::TextEncoder::new()
        .encode(&metric_families(), &mut buf)
        .expect("text encode");
    String::from_utf8(buf).expect("utf8")
}

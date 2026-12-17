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
pub mod controller_history;
pub mod controller_ref_manager;
pub use kubernetes_rs_controller_support::controller_utils;
pub mod cronjob;
pub mod csi_attacher;
pub mod csi_capacity;
pub mod csi_capacity_metrics;
pub mod csi_capacity_refresh;
pub mod csi_provisioner;
pub mod csi_resizer;
pub mod csi_topology;
pub use kubernetes_rs_controller_certs::csr_approver_recognizers;
pub use kubernetes_rs_controller_certs::csr_cleaner;
pub use kubernetes_rs_controller_certs::csr_sar_approver;
pub use kubernetes_rs_controller_certs::csr_signer_verify;
pub mod daemonset;
pub mod daemonset_util;
pub mod deployment;
pub mod deployment_util;
pub use kubernetes_rs_controller_node::device_taint_eviction;
pub use kubernetes_rs_controller_node::device_taint_eviction_metrics;
pub mod dynamic_provisioner;
pub use kubernetes_rs_controller_endpoints::endpoints;
pub use kubernetes_rs_controller_endpoints::endpoints_tracker;
pub use kubernetes_rs_controller_endpoints::endpointslice;
pub use kubernetes_rs_controller_endpoints::endpointslice_tracker;
pub mod ephemeral_volume;
pub mod ephemeral_volume_metrics;
pub mod events;
pub use kubernetes_rs_controller_lifecycle::garbage_collector;
pub use kubernetes_rs_controller_lifecycle::gc_graph;
pub use kubernetes_rs_controller_lifecycle::gc_monitors;
pub use kubernetes_rs_controller_lifecycle::gc_workers;
pub use kubernetes_rs_controller_support::expectations;
pub mod hpa;
pub mod hpa_behavior;
pub mod hpa_metrics_client;
pub mod hpa_pod_grouping;
pub mod hpa_replica_calculator;
pub mod ingress;
pub mod job;
pub use kubernetes_rs_controller_certs::legacy_serviceaccount_token_cleaner;
pub use kubernetes_rs_controller_support::job_tracking;
pub mod limitrange;
pub use kubernetes_rs_controller_lifecycle::namespace;
pub mod network_policy;
pub use kubernetes_rs_controller_node::node;
pub use kubernetes_rs_controller_node::node_ipam;
pub use kubernetes_rs_controller_node::node_lifecycle_metrics;
pub use kubernetes_rs_controller_node::node_lifecycle_queue;
pub use kubernetes_rs_controller_node::node_lifecycle_zone;
pub mod pcr_cleaner;
pub mod pod_control;
pub mod pod_disruption_budget;
pub use kubernetes_rs_controller_node::podgc;
pub use kubernetes_rs_controller_node::podgc_metrics;
pub use kubernetes_rs_controller_support::pod_informer;
pub mod priorityclass;
pub mod pv_binder;
pub mod pv_protection;
pub mod pv_recycler;
pub mod pvc_protection;
pub use kubernetes_rs_controller_support::quota_admission_double;
pub mod replicaset;
pub mod replicationcontroller;
pub use kubernetes_rs_controller_certs::root_ca_cert_publisher;
pub use kubernetes_rs_controller_certs::sa_token_api;
pub use kubernetes_rs_controller_certs::sa_token_refresher;
pub use kubernetes_rs_controller_certs::sa_token_source;
pub use kubernetes_rs_controller_lifecycle::resource_quota;
pub use kubernetes_rs_controller_node::resourceclaim;
pub mod selinux_warning;
pub mod service;
pub use kubernetes_rs_controller_certs::serviceaccount;
pub mod servicecidr;
pub mod stateful_set_utils;
pub mod statefulset;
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
pub use kubernetes_rs_controller_node::typed_workqueue;
pub use kubernetes_rs_controller_support::uid_precondition_double;
pub mod vac_protection;
pub mod vap_status;
pub mod volume_data_source_validator;
pub mod volume_expansion;
pub mod volume_snapshot;
pub mod vpa;
// Shared with the api-server, which runs them in-process (as upstream does).
pub use kubernetes_rs_controller_core::{apiservice, clusterrole_aggregation};
pub mod worker_pool;

/// Propagate the pod's ServiceAccount `imagePullSecrets` onto a
/// controller-created pod spec (#1084). Controllers write pods straight to
/// storage and bypass the api-server admission path, so without this the SA's
/// pull secrets never reach DaemonSet/ReplicaSet/StatefulSet/Job pods.
///
/// Resolves the SA named by the spec (default `"default"`) and applies the
/// same semantics as admission (PR #1083): copy only when the pod declares no
/// secrets of its own, regardless of automount. A missing SA is a no-op.
pub async fn propagate_sa_image_pull_secrets<S: kubernetes_rs_storage::Storage>(
    storage: &S,
    namespace: &str,
    spec: &mut kubernetes_rs_common::resources::PodSpec,
) {
    let sa_name = spec.service_account_name.as_deref().unwrap_or("default");
    let sa_key = format!("/registry/serviceaccounts/{}/{}", namespace, sa_name);
    if let Ok(sa) = storage
        .get::<kubernetes_rs_common::resources::ServiceAccount>(&sa_key)
        .await
    {
        kubernetes_rs_common::serviceaccount::propagate_image_pull_secrets(
            spec,
            sa.image_pull_secrets.as_deref(),
        );
    }
}

/// Every controller's Prometheus series in text exposition format: the
/// `legacyregistry` equivalent served on the controller-manager `/metrics`.
pub fn gather_metrics() -> String {
    use prometheus::Encoder;
    let mut out = cidrset_metrics::gather();
    out.push_str(&ephemeral_volume_metrics::gather());
    out.push_str(&node_lifecycle_metrics::gather());
    out.push_str(&csi_capacity_metrics::gather());
    out.push_str(&selinux_warning::metrics::gather());
    out.push_str(&podgc_metrics::gather());
    out.push_str(&device_taint_eviction_metrics::gather());
    // Process-global `legacyregistry` (prometheus default registry): holds
    // `version_info` from `ComponentGlobalsRegistry.AddMetrics()`
    // (cmd/kube-controller-manager/app/controllermanager.go:146).
    let mut buf = Vec::new();
    prometheus::TextEncoder::new()
        .encode(&prometheus::default_registry().gather(), &mut buf)
        .expect("text encode");
    out.push_str(&String::from_utf8(buf).expect("utf8"));
    out
}

/// `apierrors.IsAlreadyExists(err)` for a storage create error
/// (staging/src/k8s.io/apimachinery/pkg/api/errors/errors.go:542-544,
/// `ReasonForError(err) == metav1.StatusReasonAlreadyExists`): the decision
/// is the typed reason, never the message text. Storage backends map their
/// create-conflict to `Error::AlreadyExists` (memory.rs, etcd.rs, rhino.rs
/// `KeyExists`, api_storage.rs `map_write_err`).
pub fn is_already_exists(e: &kubernetes_rs_common::Error) -> bool {
    matches!(e, kubernetes_rs_common::Error::AlreadyExists(_))
}

/// [`is_already_exists`] for an `anyhow::Error` carrying a storage error
/// (`create_pod` helpers return `anyhow::Result`).
/// Like `errors.As`, `downcast_ref` sees through `.context(..)` wrappers.
pub fn is_already_exists_anyhow(e: &anyhow::Error) -> bool {
    e.downcast_ref::<kubernetes_rs_common::Error>()
        .is_some_and(is_already_exists)
}

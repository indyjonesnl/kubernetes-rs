//! The api clients the controllers talk through: port of
//! `createClientBuilders` (cmd/kube-controller-manager/app/
//! controllermanager.go) and the two `ControllerClientBuilder`s
//! (staging/src/k8s.io/controller-manager/pkg/clientbuilder/).
//!
//! Every controller gets a client of its own, with its own rate limiter. With
//! `--use-service-account-credentials` that client also has its own identity,
//! a `kube-system` ServiceAccount whose token is obtained with the root
//! client, and reads go through the root identity as upstream's shared
//! informers do.

use std::sync::Arc;

use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_client::token_source::AsyncTokenSource;
use kubernetes_rs_storage::api_storage::ApiStorage;

use crate::controllers::sa_token_api::ApiServiceAccountTokenApi;
use crate::controllers::sa_token_source::{make_username, CachedSaTokenSource, SaTokenSource};

/// The `storage_for` name the namespace controller is built under.
pub const NAMESPACE_CONTROLLER_CLIENT: &str = "Namespace";
/// `nsKubeconfig.QPS *= 20` (`cmd/kube-controller-manager/app/core.go:646`).
pub const NAMESPACE_QPS_FACTOR: f64 = 20.0;
/// `nsKubeconfig.Burst *= 100` (`cmd/kube-controller-manager/app/core.go:647`).
pub const NAMESPACE_BURST_FACTOR: f64 = 100.0;

/// The `storage_for` name of the TokensController, which always uses the root
/// client (`rootClientBuilder.Client("tokens-controller")`,
/// cmd/kube-controller-manager/app/service_accounts.go).
pub const TOKENS_CONTROLLER_CLIENT: &str = "TokensController";

/// The ServiceAccount each controller authenticates as: the name upstream
/// passes to `NewClient` (cmd/kube-controller-manager/app/*.go), which the
/// `system:controller:<name>` roles are bound to
/// (plugin/pkg/auth/authorizer/rbac/bootstrappolicy/controller_policy.go).
/// The names from `storage-class-controller` down belong to controllers
/// upstream's kube-controller-manager does not run; their roles are
/// `bootstrap_policy/kubernetes-rs-controller-roles.yaml`.
/// `None`: the root identity.
pub fn service_account_name(controller: &str) -> Option<&'static str> {
    Some(match controller {
        TOKENS_CONTROLLER_CLIENT => return None,
        "CertificateSigningRequest"
        | "CertificateSigningRequestCleaner"
        | crate::CERTIFICATE_CONTROLLER_CLIENT => "certificate-controller",
        "Deployment" => "deployment-controller",
        "ReplicationController" => "replication-controller",
        "ReplicaSet" => "replicaset-controller",
        "StatefulSet" => "statefulset-controller",
        "DaemonSet" => "daemon-set-controller",
        "Job" => "job-controller",
        "CronJob" => "cronjob-controller",
        // In-tree provisioning is part of the PV controller upstream.
        "PVBinder" | "DynamicProvisioner" => "persistent-volume-binder",
        "PvcProtection" => "pvc-protection-controller",
        "PvProtection" => "pv-protection-controller",
        "VacProtection" => "volumeattributesclass-protection-controller",
        "EphemeralVolume" => "ephemeral-volume-controller",
        "AttachDetach" => "attachdetach-controller",
        "BootstrapSigner" => "bootstrap-signer",
        "TokenCleaner" => "token-cleaner",
        "SELinuxWarning" => "selinux-warning-controller",
        "VolumeExpansion" => "expand-controller",
        "Endpoints" => "endpoint-controller",
        "EndpointSlice" => "endpointslice-controller",
        "EndpointSliceMirroring" => "endpointslicemirroring-controller",
        "ResourceQuota" => "resourcequota-controller",
        "GarbageCollector" => "generic-garbage-collector",
        "HorizontalPodAutoscaler" => "horizontal-pod-autoscaler",
        "TTLController" => "ttl-controller",
        "TTL" => "ttl-after-finished-controller",
        "PodDisruptionBudget" | "StalePodDisruption" => "disruption-controller",
        "PodGarbageCollector" => "pod-garbage-collector",
        "DeviceTaintEviction" => "device-taint-eviction-controller",
        "StorageVersionMigrator" => "storage-version-migrator-controller",
        "ResourceClaim" => "resource-claim-controller",
        "ClusterTrustBundlePublisher" => "kube-apiserver-serving-clustertrustbundle-publisher",
        "PodCertificateRequestCleaner" => "podcertificaterequestcleaner",
        "ValidatingAdmissionPolicyStatus" => "validatingadmissionpolicy-status-controller",
        NAMESPACE_CONTROLLER_CLIENT => "namespace-controller",
        "RootCACertPublisher" => "root-ca-cert-publisher",
        // nodeipam, the node lifecycle and the taint eviction controllers all
        // `NewClient("node-controller")` (core.go:156,190,232).
        "Node" | "NodeIPAM" | "TaintEviction" => "node-controller",
        "ClusterRoleAggregation" => "clusterrole-aggregation-controller",
        "ServiceAccount" => "service-account-controller",
        "LegacyServiceAccountTokenCleaner" => "legacy-service-account-token-cleaner",
        "ServiceCIDR" => "service-cidrs-controller",
        "StorageVersionGC" => "storage-version-garbage-collector",
        "StorageClass" => "storage-class-controller",
        "Events" => "event-ttl-controller",
        "NetworkPolicy" => "network-policy-controller",
        "Ingress" => "ingress-controller",
        "PriorityClass" => "priority-class-controller",
        "Service" => "cluster-ip-controller",
        "APIServiceAvailability" => "apiservice-availability-controller",
        "VerticalPodAutoscaler" => "vertical-pod-autoscaler",
        "CSIAttacher" => "csi-attacher",
        // A controller missing here runs as itself, with no role bound: its
        // writes are refused rather than made with the root identity.
        _ => "unassigned-controller",
    })
}

/// `ControllerClientBuilder`: the simple one hands out the root identity, the
/// dynamic one (`use_service_account_credentials`) a ServiceAccount per
/// controller.
#[derive(Clone)]
pub struct ControllerClients {
    root: Arc<ApiClient>,
    use_service_account_credentials: bool,
}

impl ControllerClients {
    pub fn new(root: Arc<ApiClient>, use_service_account_credentials: bool) -> Self {
        Self {
            root,
            use_service_account_credentials,
        }
    }

    /// The storage seam every controller's view is derived from. Upstream's
    /// shared informers and discovery use the root client builder
    /// (`CreateControllerContext`), under their own user agent.
    pub fn base_storage(&self) -> ApiStorage {
        let base = ApiStorage::new(Arc::clone(&self.root));
        if self.use_service_account_credentials {
            base.with_informer_client(Arc::new(self.root.for_controller("shared-informers")))
        } else {
            base
        }
    }

    /// `tokenSourceImpl` for `controller`, when it has an identity of its own.
    pub fn token_source(&self, controller: &str) -> Option<Arc<dyn AsyncTokenSource>> {
        if !self.use_service_account_credentials {
            return None;
        }
        let name = service_account_name(controller)?;
        let api = ApiServiceAccountTokenApi::new(Arc::new(self.root.for_controller(name)));
        Some(Arc::new(CachedSaTokenSource::new(SaTokenSource::new(
            api,
            "kube-system",
            name,
        ))))
    }

    /// `ClientBuilder.ClientOrDie(name)`. QPS/burst (`--kube-api-qps` /
    /// `--kube-api-burst`, default 20/30) apply per client; the namespace
    /// controller's are scaled up (`newNamespaceController`, core.go:637-657).
    pub fn client(&self, controller: &str) -> Arc<ApiClient> {
        let client = match (
            service_account_name(controller),
            self.token_source(controller),
        ) {
            (Some(name), Some(source)) => self
                .root
                // The agent is the ServiceAccount's username
                // (client_builder_dynamic.go `constructClient`).
                .anonymous_for(&make_username("kube-system", name))
                .expect("the root client's TLS settings already built a client")
                .with_async_token_source(source),
            _ => self.root.for_controller(controller),
        };
        Arc::new(scale_for(controller, client))
    }
}

/// The namespace controller's client is scaled up (`newNamespaceController`,
/// core.go:637-657).
pub(crate) fn scale_for(controller: &str, client: ApiClient) -> ApiClient {
    if controller == NAMESPACE_CONTROLLER_CLIENT {
        client.with_scaled_rate_limit(NAMESPACE_QPS_FACTOR, NAMESPACE_BURST_FACTOR)
    } else {
        client
    }
}

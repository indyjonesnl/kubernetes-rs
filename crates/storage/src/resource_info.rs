//! Which API group and scope serve a `/registry/{plural}` key segment.

/// Resolve a built-in resource-type plural to its REST API root and namespacing.
///
/// Covers the group/versions the api-server router serves natively. Returns
/// `(api_root, namespaced)` where `api_root` is e.g. `/api/v1` (core) or
/// `/apis/apps/v1`; `None` for non-built-in types (resolved via discovery).
pub fn static_resource_info(rt: &str) -> Option<(&'static str, bool)> {
    let info = match rt {
        // admissionregistration.k8s.io — cluster-scoped
        "validatingwebhookconfigurations"
        | "mutatingwebhookconfigurations"
        | "validatingadmissionpolicies"
        | "validatingadmissionpolicybindings" => ("/apis/admissionregistration.k8s.io/v1", false),
        "mutatingadmissionpolicies" | "mutatingadmissionpolicybindings" => {
            ("/apis/admissionregistration.k8s.io/v1beta1", false)
        }
        // flowcontrol.apiserver.k8s.io/v1 — cluster-scoped
        "flowschemas" | "prioritylevelconfigurations" => {
            ("/apis/flowcontrol.apiserver.k8s.io/v1", false)
        }
        // node.k8s.io/v1 — cluster-scoped
        "runtimeclasses" => ("/apis/node.k8s.io/v1", false),
        // core /api/v1 — namespaced
        "pods"
        | "services"
        | "endpoints"
        | "configmaps"
        | "secrets"
        | "serviceaccounts"
        | "persistentvolumeclaims"
        | "events"
        | "replicationcontrollers"
        | "limitranges"
        | "resourcequotas"
        | "podtemplates" => ("/api/v1", true),
        // core /api/v1 — cluster-scoped
        "nodes" | "namespaces" | "persistentvolumes" | "componentstatuses" => ("/api/v1", false),
        // apps/v1 — namespaced
        "deployments" | "replicasets" | "statefulsets" | "daemonsets" | "controllerrevisions" => {
            ("/apis/apps/v1", true)
        }
        // batch/v1 — namespaced
        "jobs" | "cronjobs" => ("/apis/batch/v1", true),
        // autoscaling/v2 — namespaced
        "horizontalpodautoscalers" => ("/apis/autoscaling/v2", true),
        // networking.k8s.io/v1
        "ingresses" | "networkpolicies" => ("/apis/networking.k8s.io/v1", true),
        "ingressclasses" | "ipaddresses" | "servicecidrs" => ("/apis/networking.k8s.io/v1", false),
        // discovery.k8s.io/v1 — namespaced
        "endpointslices" => ("/apis/discovery.k8s.io/v1", true),
        // policy/v1 — namespaced
        "poddisruptionbudgets" => ("/apis/policy/v1", true),
        // coordination.k8s.io/v1 — namespaced
        "leases" => ("/apis/coordination.k8s.io/v1", true),
        "leasecandidates" => ("/apis/coordination.k8s.io/v1beta1", true),
        // storage.k8s.io/v1 — cluster-scoped
        "storageclasses"
        | "volumeattachments"
        | "csinodes"
        | "csidrivers"
        | "volumeattributesclasses" => ("/apis/storage.k8s.io/v1", false),
        "csistoragecapacities" => ("/apis/storage.k8s.io/v1", true),
        // scheduling.k8s.io/v1alpha1
        "workloads" => ("/apis/scheduling.k8s.io/v1alpha1", true),
        // scheduling.k8s.io/v1 — cluster-scoped
        "priorityclasses" => ("/apis/scheduling.k8s.io/v1", false),
        // rbac.authorization.k8s.io/v1
        "roles" | "rolebindings" => ("/apis/rbac.authorization.k8s.io/v1", true),
        "clusterroles" | "clusterrolebindings" => ("/apis/rbac.authorization.k8s.io/v1", false),
        // certificates.k8s.io/v1 — cluster-scoped
        "certificatesigningrequests" => ("/apis/certificates.k8s.io/v1", false),
        // certificates.k8s.io/v1beta1 — cluster-scoped
        "clustertrustbundles" => ("/apis/certificates.k8s.io/v1beta1", false),
        "podcertificaterequests" => ("/apis/certificates.k8s.io/v1beta1", true),
        // storagemigration.k8s.io/v1beta1 — cluster-scoped
        "storageversionmigrations" => ("/apis/storagemigration.k8s.io/v1beta1", false),
        // apiextensions.k8s.io/v1 — cluster-scoped
        "customresourcedefinitions" => ("/apis/apiextensions.k8s.io/v1", false),
        // apiregistration.k8s.io/v1 — cluster-scoped
        "apiservices" => ("/apis/apiregistration.k8s.io/v1", false),
        // resource.k8s.io/v1 (DRA)
        "resourceclaims" | "resourceclaimtemplates" => ("/apis/resource.k8s.io/v1", true),
        "deviceclasses" | "resourceslices" => ("/apis/resource.k8s.io/v1", false),
        // resource.k8s.io/v1alpha3 — cluster-scoped
        "devicetaintrules" => ("/apis/resource.k8s.io/v1alpha3", false),
        // internal.apiserver.k8s.io/v1alpha1 — cluster-scoped
        "storageversions" => ("/apis/internal.apiserver.k8s.io/v1alpha1", false),
        _ => return None,
    };
    Some(info)
}

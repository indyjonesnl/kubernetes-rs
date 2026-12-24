//! `Scheme.Default` re-run on a patched object (mutating webhook and
//! MutatingAdmissionPolicy): built-in kinds with a registered
//! `SetObjectDefaults_*` (pkg/apis/*/v1/zz_generated.defaults.go).

use kubernetes_rs_apiserver_admission::policy_install::SchemeObjectDefaulter;
use kubernetes_rs_apiserver_admission::policy_mutating::ObjectDefaulter;
use kubernetes_rs_common::admission::GroupVersionResource;
use kubernetes_rs_common::feature_gates::{with_feature, Feature};
use serde_json::{json, Value};

async fn defaulted(mut object: Value) -> Value {
    let unused = GroupVersionResource {
        group: String::new(),
        version: "v1".to_string(),
        resource: String::new(),
    };
    SchemeObjectDefaulter
        .default_object(&unused, &mut object)
        .await;
    object
}

#[tokio::test]
async fn defaults_built_in_kinds_with_a_registered_defaulter() {
    // (apiVersion, kind, rest of the object, JSON pointer, default)
    let cases = [
        (
            "v1",
            "PodTemplate",
            json!({"template": {"spec": {"containers": [{"name": "c", "image": "i"}]}}}),
            "/template/spec/restartPolicy",
            json!("Always"),
        ),
        ("v1", "Secret", json!({}), "/type", json!("Opaque")),
        (
            "v1",
            "Namespace",
            json!({}),
            "/metadata/labels/kubernetes.io~1metadata.name",
            json!("n"),
        ),
        (
            "v1",
            "Node",
            json!({"status": {"capacity": {"cpu": "1"}}}),
            "/status/allocatable/cpu",
            json!("1"),
        ),
        (
            "v1",
            "PersistentVolume",
            json!({"spec": {}}),
            "/spec/persistentVolumeReclaimPolicy",
            json!("Retain"),
        ),
        (
            "v1",
            "Endpoints",
            json!({"subsets": [{"ports": [{"port": 80}]}]}),
            "/subsets/0/ports/0/protocol",
            json!("TCP"),
        ),
        (
            "networking.k8s.io/v1",
            "NetworkPolicy",
            json!({"spec": {"podSelector": {}}}),
            "/spec/policyTypes",
            json!(["Ingress"]),
        ),
        (
            "networking.k8s.io/v1",
            "IngressClass",
            json!({"spec": {"parameters": {"kind": "K", "name": "p"}}}),
            "/spec/parameters/scope",
            json!("Cluster"),
        ),
        (
            "rbac.authorization.k8s.io/v1",
            "RoleBinding",
            json!({"roleRef": {"kind": "Role", "name": "r"}}),
            "/roleRef/apiGroup",
            json!("rbac.authorization.k8s.io"),
        ),
        (
            "rbac.authorization.k8s.io/v1",
            "ClusterRoleBinding",
            json!({"roleRef": {"kind": "ClusterRole", "name": "r"}}),
            "/roleRef/apiGroup",
            json!("rbac.authorization.k8s.io"),
        ),
        (
            "apiextensions.k8s.io/v1",
            "CustomResourceDefinition",
            json!({"spec": {"group": "example.com", "scope": "Namespaced",
                    "names": {"plural": "widgets", "kind": "Widget"},
                    "versions": [{"name": "v1", "served": true, "storage": true}]}}),
            "/spec/names/listKind",
            json!("WidgetList"),
        ),
        (
            "flowcontrol.apiserver.k8s.io/v1",
            "FlowSchema",
            json!({"spec": {"priorityLevelConfiguration": {"name": "p"}}}),
            "/spec/matchingPrecedence",
            json!(1000),
        ),
        (
            "flowcontrol.apiserver.k8s.io/v1",
            "PriorityLevelConfiguration",
            json!({"spec": {"type": "Limited",
                    "limited": {"limitResponse": {"type": "Queue", "queuing": {}}}}}),
            "/spec/limited/limitResponse/queuing/queues",
            json!(64),
        ),
        // `SetDefaults_Subject`, on every subject of a binding.
        (
            "rbac.authorization.k8s.io/v1",
            "RoleBinding",
            json!({"roleRef": {"kind": "Role", "name": "r"},
                   "subjects": [{"kind": "User", "name": "u"}]}),
            "/subjects/0/apiGroup",
            json!("rbac.authorization.k8s.io"),
        ),
        (
            "rbac.authorization.k8s.io/v1",
            "ClusterRoleBinding",
            json!({"roleRef": {"kind": "ClusterRole", "name": "r"},
                   "subjects": [{"kind": "Group", "name": "g"}]}),
            "/subjects/0/apiGroup",
            json!("rbac.authorization.k8s.io"),
        ),
    ];
    for (api_version, kind, mut object, pointer, want) in cases {
        object["apiVersion"] = json!(api_version);
        object["kind"] = json!(kind);
        if object["metadata"].is_null() {
            object["metadata"] = json!({"name": "n"});
        }
        let got = defaulted(object).await;
        assert_eq!(got.pointer(pointer), Some(&want), "{kind}: {got}");
    }
}

/// Upstream defaulting tests Go zero values, not absence, and rewrites
/// ResourceList quantities (`SetDefaults_ResourceList`).
#[tokio::test]
async fn defaults_replace_explicit_zero_values() {
    let cases = [
        (
            "networking.k8s.io/v1",
            "NetworkPolicy",
            json!({"spec": {"podSelector": {}, "policyTypes": []}}),
            "/spec/policyTypes",
            json!(["Ingress"]),
        ),
        (
            "flowcontrol.apiserver.k8s.io/v1",
            "FlowSchema",
            json!({"spec": {"priorityLevelConfiguration": {"name": "p"},
                    "matchingPrecedence": 0}}),
            "/spec/matchingPrecedence",
            json!(1000),
        ),
        (
            "v1",
            "Secret",
            json!({"type": ""}),
            "/type",
            json!("Opaque"),
        ),
        (
            "v1",
            "ResourceQuota",
            json!({"spec": {"hard": {"cpu": "0.1m"}}}),
            "/spec/hard/cpu",
            json!("1m"),
        ),
    ];
    for (api_version, kind, mut object, pointer, want) in cases {
        object["apiVersion"] = json!(api_version);
        object["kind"] = json!(kind);
        object["metadata"] = json!({"name": "n"});
        let got = defaulted(object).await;
        assert_eq!(got.pointer(pointer), Some(&want), "{kind}: {got}");
    }
}

/// `SetDefaults_Service` clears `sessionAffinityConfig` with affinity `None`;
/// fields the typed form does not know stay.
#[tokio::test]
async fn defaults_remove_the_fields_they_clear() {
    let got = defaulted(json!({
        "apiVersion": "v1", "kind": "Service", "metadata": {"name": "n"},
        "spec": {"sessionAffinity": "None", "customField": true,
                 "sessionAffinityConfig": {"clientIP": {"timeoutSeconds": 100}}}
    }))
    .await;
    assert_eq!(got.pointer("/spec/sessionAffinityConfig"), None, "{got}");
    assert_eq!(got.pointer("/spec/customField"), Some(&json!(true)));
}

/// Kinds whose strategy shares these funcs with the registry (#6291).
#[tokio::test]
async fn defaults_the_kinds_of_the_registry_strategies() {
    // (apiVersion, kind, rest of the object, JSON pointer, default)
    let cases = [
        (
            "autoscaling/v2",
            "HorizontalPodAutoscaler",
            json!({"spec": {"scaleTargetRef": {"kind": "Deployment", "name": "d"},
                            "maxReplicas": 3}}),
            "/spec/minReplicas",
            json!(1),
        ),
        (
            "discovery.k8s.io/v1",
            "EndpointSlice",
            json!({"addressType": "IPv4", "endpoints": [], "ports": [{"port": 80}]}),
            "/ports/0/protocol",
            json!("TCP"),
        ),
        // kube-proxy ignores a port with no name at all.
        (
            "discovery.k8s.io/v1",
            "EndpointSlice",
            json!({"addressType": "IPv4", "endpoints": [], "ports": [{"port": 80}]}),
            "/ports/0/name",
            json!(""),
        ),
        (
            "scheduling.k8s.io/v1",
            "PriorityClass",
            json!({"value": 1}),
            "/preemptionPolicy",
            json!("PreemptLowerPriority"),
        ),
        (
            "storage.k8s.io/v1",
            "StorageClass",
            json!({"provisioner": "p"}),
            "/volumeBindingMode",
            json!("Immediate"),
        ),
        (
            "storage.k8s.io/v1",
            "CSIDriver",
            json!({"spec": {}}),
            "/spec/attachRequired",
            json!(true),
        ),
        (
            "apiregistration.k8s.io/v1",
            "APIService",
            json!({"spec": {"group": "g", "version": "v1",
                            "service": {"namespace": "ns", "name": "s"},
                            "groupPriorityMinimum": 1, "versionPriority": 1}}),
            "/spec/service/port",
            json!(443),
        ),
    ];
    for (api_version, kind, mut object, pointer, want) in cases {
        object["apiVersion"] = json!(api_version);
        object["kind"] = json!(kind);
        object["metadata"] = json!({"name": "n"});
        let got = defaulted(object).await;
        assert_eq!(got.pointer(pointer), Some(&want), "{kind} {pointer}: {got}");
    }
}

/// `SetDefaults_DeviceTaint` (pkg/apis/resource/v1alpha3/defaults.go:31-35).
#[tokio::test]
async fn defaults_the_time_a_device_taint_was_added() {
    let got = defaulted(json!({
        "apiVersion": "resource.k8s.io/v1alpha3", "kind": "DeviceTaintRule",
        "metadata": {"name": "n"},
        "spec": {"taint": {"key": "k", "effect": "NoSchedule"}}
    }))
    .await;
    assert!(got["spec"]["taint"]["timeAdded"].is_string(), "{got}");
}

/// `SetDefaults_HorizontalPodAutoscaler` of v1
/// (pkg/apis/autoscaling/v1/defaults.go) defaults `minReplicas` alone.
#[tokio::test]
async fn an_autoscaling_v1_object_is_defaulted_as_v1() {
    let object = json!({
        "apiVersion": "autoscaling/v1", "kind": "HorizontalPodAutoscaler",
        "metadata": {"name": "n"},
        "spec": {"scaleTargetRef": {"kind": "Deployment", "name": "d"}, "maxReplicas": 3}
    });
    let mut want = object.clone();
    want["spec"]["minReplicas"] = json!(1);
    assert_eq!(defaulted(object).await, want);
    let mut set = want.clone();
    set["spec"]["minReplicas"] = json!(2);
    assert_eq!(defaulted(set.clone()).await, set);
}

/// `SetDefaults_CSIDriver` (pkg/apis/storage/v1/defaults.go:67-70): no
/// `seLinuxMount` with `SELinuxMountReadWriteOncePod` off.
#[tokio::test]
#[serial_test::serial]
async fn a_csi_driver_has_no_se_linux_mount_default_with_its_gate_off() {
    let _off = with_feature(Feature::SELinuxMountReadWriteOncePod, false);
    let got = defaulted(json!({
        "apiVersion": "storage.k8s.io/v1", "kind": "CSIDriver",
        "metadata": {"name": "n"}, "spec": {}
    }))
    .await;
    assert_eq!(got["spec"]["attachRequired"], json!(true), "{got}");
    assert_eq!(got["spec"].get("seLinuxMount"), None, "{got}");
}

//! Row/column checks for the ported `pkg/printers/internalversion/printers.go`
//! printers (issue #5408). Expected cells are what upstream's `printXxx`
//! produces for the same input.
use kubernetes_rs_middleware::table::{kinded_table, printer_columns, printer_row_cells};
use serde_json::{json, Value};

fn cells(kind: &str, obj: Value) -> Vec<String> {
    printer_row_cells(kind, &obj)
        .unwrap_or_else(|| panic!("{kind} has no printer"))
        .into_iter()
        .map(|v| match v {
            Value::String(s) => s,
            other => other.to_string(),
        })
        .collect()
}

fn names(kind: &str) -> Vec<String> {
    printer_columns(kind)
        .unwrap_or_else(|| panic!("{kind} has no columns"))
        .into_iter()
        .map(|c| c.name)
        .collect()
}

/// Every kind in the issue's table has a printer whose cell count matches its
/// column count, and the columns are upstream's.
#[test]
fn issue_5408_kinds_have_upstream_columns() {
    let cases: &[(&str, &[&str])] = &[
        (
            "Service",
            &[
                "Name",
                "Type",
                "Cluster-IP",
                "External-IP",
                "Port(s)",
                "Age",
                "Selector",
            ],
        ),
        ("Deployment", &[]),
        (
            "PersistentVolumeClaim",
            &[
                "Name",
                "Status",
                "Volume",
                "Capacity",
                "Access Modes",
                "StorageClass",
                "VolumeAttributesClass",
                "Age",
                "VolumeMode",
            ],
        ),
        (
            "StorageClass",
            &[
                "Name",
                "Provisioner",
                "ReclaimPolicy",
                "VolumeBindingMode",
                "AllowVolumeExpansion",
                "Age",
            ],
        ),
        ("ConfigMap", &["Name", "Data", "Age"]),
        ("Secret", &["Name", "Type", "Data", "Age"]),
        ("ServiceAccount", &["Name", "Age"]),
        ("Endpoints", &["Name", "Endpoints", "Age"]),
        (
            "EndpointSlice",
            &["Name", "AddressType", "Ports", "Endpoints", "Age"],
        ),
        ("Lease", &["Name", "Holder", "Age"]),
        (
            "PodDisruptionBudget",
            &[
                "Name",
                "Min Available",
                "Max Unavailable",
                "Allowed Disruptions",
                "Age",
            ],
        ),
        ("IngressClass", &["Name", "Controller", "Parameters", "Age"]),
        (
            "CSIDriver",
            &[
                "Name",
                "AttachRequired",
                "PodInfoOnMount",
                "StorageCapacity",
                "TokenRequests",
                "RequiresRepublish",
                "Modes",
                "Age",
            ],
        ),
        (
            "StatefulSet",
            &["Name", "Ready", "Age", "Containers", "Images"],
        ),
        (
            "Job",
            &[
                "Name",
                "Status",
                "Completions",
                "Duration",
                "Age",
                "Containers",
                "Images",
                "Selector",
            ],
        ),
        (
            "HorizontalPodAutoscaler",
            &[
                "Name",
                "Reference",
                "Targets",
                "MinPods",
                "MaxPods",
                "Replicas",
                "Age",
            ],
        ),
    ];
    for (kind, want) in cases {
        if want.is_empty() {
            continue;
        }
        assert_eq!(&names(kind), want, "{kind}");
    }
}

#[test]
fn deployment_replicaset_daemonset_columns() {
    // Deployment is printed by the pre-existing handler path too; its columns
    // are Name/Ready/Up-to-date/Available/Age + wide Containers/Images/Selector.
    assert_eq!(
        names("Deployment"),
        [
            "Name",
            "Ready",
            "Up-to-date",
            "Available",
            "Age",
            "Containers",
            "Images",
            "Selector"
        ]
    );
    assert_eq!(
        names("ReplicaSet"),
        [
            "Name",
            "Desired",
            "Current",
            "Ready",
            "Age",
            "Containers",
            "Images",
            "Selector"
        ]
    );
    assert_eq!(names("DaemonSet").len(), 11);
}

#[test]
fn every_printer_emits_one_cell_per_column() {
    let kinds = [
        "PodTemplate",
        "PodDisruptionBudget",
        "ReplicationController",
        "ReplicaSet",
        "Deployment",
        "DaemonSet",
        "Job",
        "CronJob",
        "Service",
        "Ingress",
        "IngressClass",
        "StatefulSet",
        "Endpoints",
        "EndpointSlice",
        "Secret",
        "ServiceAccount",
        "ConfigMap",
        "PersistentVolume",
        "PersistentVolumeClaim",
        "StorageClass",
        "VolumeAttributesClass",
        "VolumeAttachment",
        "CSINode",
        "CSIDriver",
        "CSIStorageCapacity",
        "Lease",
        "HorizontalPodAutoscaler",
        "NetworkPolicy",
        "RoleBinding",
        "ClusterRoleBinding",
        "PriorityClass",
        "RuntimeClass",
        "ResourceQuota",
        "ControllerRevision",
        "MutatingWebhookConfiguration",
        "ValidatingWebhookConfiguration",
        "Event",
    ];
    for kind in kinds {
        // An empty object must still render (defensive printers).
        let obj = json!({"kind": kind, "metadata": {"name": "x"}});
        let c = printer_row_cells(kind, &obj).unwrap_or_else(|| panic!("{kind} cells"));
        assert_eq!(c.len(), printer_columns(kind).unwrap().len(), "{kind}");
    }
}

#[test]
fn pvc_bound_and_pending() {
    let bound = json!({
        "metadata": {"name": "data"},
        "spec": {"volumeName": "pv-1", "storageClassName": "fast", "volumeMode": "Filesystem"},
        "status": {"phase": "Bound", "capacity": {"storage": "1Gi"}, "accessModes": ["ReadWriteMany", "ReadWriteOnce"]},
    });
    let c = cells("PersistentVolumeClaim", bound);
    // Name Status Volume Capacity AccessModes StorageClass VAC Age VolumeMode
    assert_eq!(
        &c[..7],
        ["data", "Bound", "pv-1", "1Gi", "RWO,RWX", "fast", "<unset>"]
    );
    assert_eq!(c[8], "Filesystem");

    // No volumeName: capacity and access modes stay empty (printers.go:2121).
    let pending = json!({"metadata": {"name": "p"}, "spec": {}, "status": {"phase": "Pending",
        "capacity": {"storage": "9Gi"}, "accessModes": ["ReadWriteOnce"]}});
    let c = cells("PersistentVolumeClaim", pending);
    assert_eq!((c[3].as_str(), c[4].as_str()), ("", ""));
    assert_eq!(c[8], "<unset>");
}

#[test]
fn pv_claim_and_terminating() {
    let pv = json!({
        "metadata": {"name": "pv", "deletionTimestamp": "2026-01-01T00:00:00Z"},
        "spec": {"capacity": {"storage": "5Gi"}, "accessModes": ["ReadWriteOncePod"],
                 "persistentVolumeReclaimPolicy": "Retain", "claimRef": {"namespace": "d", "name": "c"},
                 "storageClassName": "slow"},
        "status": {"phase": "Bound"},
    });
    let c = cells("PersistentVolume", pv);
    assert_eq!(
        &c[..8],
        [
            "pv",
            "5Gi",
            "RWOP",
            "Retain",
            "Terminating",
            "d/c",
            "slow",
            "<unset>"
        ]
    );
}

#[test]
fn storage_class_default_marker_and_defaults() {
    let sc = json!({"metadata": {"name": "local", "annotations": {"storageclass.kubernetes.io/is-default-class": "true"}},
        "provisioner": "rancher.io/local-path"});
    let c = cells("StorageClass", sc);
    assert_eq!(c[0], "local (default)");
    assert_eq!(&c[1..4], ["rancher.io/local-path", "Delete", "Immediate"]);
    assert_eq!(c[4], "false");
}

#[test]
fn service_columns() {
    let svc = json!({"metadata": {"name": "web"}, "spec": {
        "type": "NodePort", "clusterIPs": ["10.0.0.5"], "selector": {"b": "2", "a": "1"},
        "ports": [{"port": 80, "nodePort": 30080, "protocol": "TCP"}, {"port": 53, "protocol": "UDP"}]}});
    let c = cells("Service", svc);
    assert_eq!(c[1], "NodePort");
    assert_eq!(c[2], "10.0.0.5");
    assert_eq!(c[3], "<none>");
    assert_eq!(c[4], "80:30080/TCP,53/UDP");
    assert_eq!(c[6], "a=1,b=2");

    let lb = json!({"metadata": {"name": "lb"}, "spec": {"type": "LoadBalancer", "clusterIP": "10.0.0.6", "clusterIPs": ["10.0.0.6"]}});
    let c = cells("Service", lb);
    assert_eq!(
        (c[2].as_str(), c[3].as_str(), c[4].as_str()),
        ("10.0.0.6", "<pending>", "<none>")
    );
}

#[test]
fn deployment_and_workloads() {
    let d = json!({"metadata": {"name": "d"}, "spec": {"replicas": 3, "selector": {"matchLabels": {"app": "x"}},
        "template": {"spec": {"containers": [{"name": "a", "image": "i1"}, {"name": "b", "image": "i2"}]}}},
        "status": {"readyReplicas": 2, "updatedReplicas": 3, "availableReplicas": 2}});
    let c = cells("Deployment", d);
    assert_eq!(&c[1..4], ["2/3", "3", "2"]);
    assert_eq!(&c[5..], ["a,b", "i1,i2", "app=x"]);

    let sts =
        json!({"metadata": {"name": "s"}, "spec": {"replicas": 2}, "status": {"readyReplicas": 1}});
    assert_eq!(cells("StatefulSet", sts)[1], "1/2");

    let job = json!({"metadata": {"name": "j"}, "spec": {"completions": 5},
        "status": {"succeeded": 2, "conditions": [{"type": "Complete", "status": "True"}]}});
    let c = cells("Job", job);
    assert_eq!((c[1].as_str(), c[2].as_str()), ("Complete", "2/5"));
    let job =
        json!({"metadata": {"name": "j"}, "spec": {"parallelism": 4}, "status": {"succeeded": 1}});
    let c = cells("Job", job);
    assert_eq!((c[1].as_str(), c[2].as_str()), ("Running", "1/1 of 4"));

    let cj = json!({"metadata": {"name": "c"}, "spec": {"schedule": "* * * * *", "suspend": false,
        "jobTemplate": {"spec": {"template": {"spec": {"containers": [{"name": "n", "image": "i"}]}}}}},
        "status": {"active": [{"name": "a"}]}});
    let c = cells("CronJob", cj);
    assert_eq!(&c[1..6], ["* * * * *", "<none>", "False", "1", "<none>"]);
}

#[test]
fn config_secret_counts() {
    let cm = json!({"metadata": {"name": "c"}, "data": {"a": "1", "b": "2"}, "binaryData": {"c": "AA=="}});
    assert_eq!(cells("ConfigMap", cm)[1], "3");
    let sec = json!({"metadata": {"name": "s"}, "type": "Opaque", "data": {"k": "v"}});
    let c = cells("Secret", sec);
    assert_eq!((c[1].as_str(), c[2].as_str()), ("Opaque", "1"));
}

#[test]
fn endpoints_and_slices() {
    let ep = json!({"metadata": {"name": "e"}, "subsets": [{
        "addresses": [{"ip": "10.0.0.1"}, {"ip": "10.0.0.2"}, {"ip": "10.0.0.3"}, {"ip": "10.0.0.4"}],
        "ports": [{"port": 80}]}]});
    assert_eq!(
        cells("Endpoints", ep)[1],
        "10.0.0.1:80,10.0.0.2:80,10.0.0.3:80 + 1 more..."
    );
    assert_eq!(
        cells("Endpoints", json!({"metadata": {"name": "e"}}))[1],
        "<none>"
    );

    let es = json!({"metadata": {"name": "s"}, "addressType": "IPv4",
        "ports": [{"port": 80}, {"name": "dns"}, {}],
        "endpoints": [{"addresses": ["1.1.1.1"]}]});
    let c = cells("EndpointSlice", es);
    assert_eq!(
        (c[1].as_str(), c[2].as_str(), c[3].as_str()),
        ("IPv4", "80,dns,*", "1.1.1.1")
    );
    let empty = json!({"metadata": {"name": "s"}, "addressType": "IPv4"});
    assert_eq!(cells("EndpointSlice", empty)[2], "<unset>");
}

#[test]
fn rbac_bindings_pdb_lease_csidriver() {
    let rb = json!({"metadata": {"name": "r"}, "roleRef": {"kind": "ClusterRole", "name": "admin"},
        "subjects": [{"kind": "User", "name": "u"}, {"kind": "Group", "name": "g"},
                     {"kind": "ServiceAccount", "namespace": "ns", "name": "sa"}]});
    let c = cells("RoleBinding", rb);
    assert_eq!(
        (c[1].as_str(), c[3].as_str(), c[4].as_str(), c[5].as_str()),
        ("ClusterRole/admin", "u", "g", "ns/sa")
    );

    let pdb = json!({"metadata": {"name": "p"}, "spec": {"minAvailable": "50%"}, "status": {"disruptionsAllowed": 2}});
    let c = cells("PodDisruptionBudget", pdb);
    assert_eq!(
        (c[1].as_str(), c[2].as_str(), c[3].as_str()),
        ("50%", "N/A", "2")
    );

    let lease = json!({"metadata": {"name": "l"}, "spec": {"holderIdentity": "node-1"}});
    assert_eq!(cells("Lease", lease)[1], "node-1");

    let drv = json!({"metadata": {"name": "d"}, "spec": {"podInfoOnMount": true,
        "tokenRequests": [{"audience": "a"}, {"audience": "b"}], "volumeLifecycleModes": ["Persistent", "Ephemeral"]}});
    let c = cells("CSIDriver", drv);
    assert_eq!(
        &c[1..7],
        [
            "true",
            "true",
            "false",
            "a,b",
            "false",
            "Persistent,Ephemeral"
        ]
    );
    assert_eq!(
        cells("CSIDriver", json!({"metadata": {"name": "d"}, "spec": {}}))[4],
        "<unset>"
    );
}

#[test]
fn hpa_targets() {
    let hpa = json!({"metadata": {"name": "h"}, "spec": {
        "scaleTargetRef": {"kind": "Deployment", "name": "web"}, "minReplicas": 1, "maxReplicas": 5,
        "metrics": [{"type": "Resource", "resource": {"name": "cpu", "target": {"type": "Utilization", "averageUtilization": 80}}}]},
        "status": {"currentReplicas": 2, "currentMetrics": [{"type": "Resource", "resource": {"name": "cpu", "current": {"averageUtilization": 45}}}]}});
    let c = cells("HorizontalPodAutoscaler", hpa);
    assert_eq!(&c[1..6], ["Deployment/web", "cpu: 45%/80%", "1", "5", "2"]);
    let none = json!({"metadata": {"name": "h"}, "spec": {"scaleTargetRef": {"kind": "D", "name": "n"}, "maxReplicas": 3}});
    let c = cells("HorizontalPodAutoscaler", none);
    assert_eq!((c[2].as_str(), c[3].as_str()), ("<none>", "<unset>"));
}

#[test]
fn event_wide_row() {
    let ev = json!({"metadata": {"name": "e.1"}, "type": "Warning", "reason": "BackOff",
        "involvedObject": {"kind": "Pod", "name": "p", "fieldPath": "spec.containers{c}"},
        "source": {"component": "kubelet", "host": "n1"}, "message": " msg \n", "count": 4});
    let c = cells("Event", ev);
    assert_eq!(
        &c[1..7],
        [
            "Warning",
            "BackOff",
            "pod/p",
            "spec.containers{c}",
            "kubelet, n1",
            "msg"
        ]
    );
    assert_eq!((c[8].as_str(), c[9].as_str()), ("4", "e.1"));
    assert_eq!(names("Event")[0], "Last Seen");
}

/// Kinds upstream registers no printer for use the apiserver's
/// `defaultTableConvertor`: `Name` / `Created At`.
#[test]
fn default_convertor_for_unprinted_kinds() {
    let t = kinded_table(
        "ClusterRole",
        vec![json!({"metadata": {"name": "cr", "creationTimestamp": "2026-01-01T00:00:00Z"}})],
        None,
    );
    let cols: Vec<&str> = t
        .column_definitions
        .iter()
        .map(|c| c.name.as_str())
        .collect();
    assert_eq!(cols, ["Name", "Created At"]);
    assert_eq!(t.column_definitions[1].column_type, "date");
    assert_eq!(t.rows[0].cells[1], json!("2026-01-01T00:00:00Z"));
}

#[test]
fn csr_flowschema_claim_and_friends() {
    let csr = json!({"metadata": {"name": "c"}, "spec": {"signerName": "kubernetes.io/kubelet-serving",
        "username": "system:node:n", "expirationSeconds": 3600},
        "status": {"conditions": [{"type": "Approved"}], "certificate": "AAAA"}});
    let c = cells("CertificateSigningRequest", csr);
    assert_eq!(
        &c[2..],
        [
            "kubernetes.io/kubelet-serving",
            "system:node:n",
            "60m",
            "Approved,Issued"
        ]
    );
    let denied = json!({"metadata": {"name": "c"}, "spec": {}, "status": {"conditions": [{"type": "Denied"}, {"type": "Failed"}]}});
    let c = cells("CertificateSigningRequest", denied);
    assert_eq!(
        (c[2].as_str(), c[4].as_str(), c[5].as_str()),
        ("<none>", "<none>", "Denied,Failed")
    );

    let fs = json!({"metadata": {"name": "f"}, "spec": {"priorityLevelConfiguration": {"name": "global-default"},
        "matchingPrecedence": 9900, "distinguisherMethod": {"type": "ByUser"}},
        "status": {"conditions": [{"type": "Dangling", "status": "False"}]}});
    let c = cells("FlowSchema", fs);
    assert_eq!(
        (c[1].as_str(), c[2].as_str(), c[3].as_str(), c[5].as_str()),
        ("global-default", "9900", "ByUser", "False")
    );

    let claim = json!({"metadata": {"name": "r"}, "status": {"allocation": {}, "reservedFor": [{"name": "p"}]}});
    assert_eq!(cells("ResourceClaim", claim)[1], "allocated,reserved");
    assert_eq!(
        cells("ResourceClaim", json!({"metadata": {"name": "r"}}))[1],
        "pending"
    );

    let bind =
        json!({"metadata": {"name": "b"}, "spec": {"policyName": "p", "paramRef": {"name": "x"}}});
    assert_eq!(cells("ValidatingAdmissionPolicyBinding", bind)[2], "*/x");

    let ip = json!({"metadata": {"name": "10.0.0.1"}, "spec": {"parentRef": {"group": "", "resource": "services", "namespace": "d", "name": "s"}}});
    let ip_cells = cells("IPAddress", ip);
    assert_eq!(ip_cells[1], "services/d/s");
    // printIPAddress emits a third (Age) cell.
    assert_eq!(ip_cells.len(), 3);

    let pl = json!({"metadata": {"name": "p"}, "spec": {"type": "Exempt"}});
    let c = cells("PriorityLevelConfiguration", pl);
    assert_eq!(&c[2..6], ["<none>", "<none>", "<none>", "<none>"]);
}

/// Quantities print as `Quantity.String()` (canonical form), not as stored.
#[test]
fn quantities_are_canonicalised() {
    let pv = json!({"metadata": {"name": "pv"}, "spec": {"capacity": {"storage": "1024Mi"}}});
    assert_eq!(cells("PersistentVolume", pv)[1], "1Gi");
    let pvc = json!({"metadata": {"name": "c"}, "spec": {"volumeName": "v"}, "status": {"capacity": {"storage": "1000m"}}});
    assert_eq!(cells("PersistentVolumeClaim", pvc)[3], "1");
    let rq = json!({"metadata": {"name": "q"}, "status": {
        "hard": {"limits.memory": "2048Mi", "pods": "10"}, "used": {"limits.memory": "512Mi", "pods": "3"}}});
    let c = cells("ResourceQuota", rq);
    assert_eq!(
        (c[1].as_str(), c[2].as_str()),
        ("pods: 3/10", "limits.memory: 512Mi/2Gi")
    );
    // A PDB's IntOrString is not a Quantity and is left alone.
    let pdb = json!({"metadata": {"name": "p"}, "spec": {"minAvailable": "1000m"}});
    assert_eq!(cells("PodDisruptionBudget", pdb)[1], "1000m");
}

/// Descriptions that upstream takes from generated swagger docs are the real
/// text, not a paraphrase (printers_docs.rs is generated from release-1.35).
#[test]
fn descriptions_come_from_upstream_swagger_docs() {
    let d = |kind: &str, col: &str| {
        printer_columns(kind)
            .unwrap()
            .into_iter()
            .find(|c| c.name == col)
            .unwrap()
            .description
    };
    assert_eq!(
        d("StorageClass", "Provisioner"),
        "provisioner indicates the type of the provisioner."
    );
    assert!(
        d("Service", "Port(s)").starts_with("The list of ports that are exposed by this service.")
    );
    // A literal description in printers.go is kept verbatim.
    assert!(d("Secret", "Data").len() > 20);
    assert_eq!(
        d("StatefulSet", "Ready"),
        "Number of the pod with ready state"
    );
    // Upstream references a swagger key that does not exist: empty description.
    assert_eq!(d("LeaseCandidate", "BinaryVersion"), "");
}

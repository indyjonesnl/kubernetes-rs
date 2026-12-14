#!/usr/bin/env python3
"""Deterministically write cases.json for the selectable-fields oracle."""
import json, sys

GVKS = [
    ("", "v1", "Pod"), ("", "v1", "Node"), ("", "v1", "ReplicationController"),
    ("", "v1", "Event"), ("", "v1", "Namespace"), ("", "v1", "Secret"),
    ("", "v1", "Service"), ("", "v1", "PersistentVolume"),
    ("", "v1", "PersistentVolumeClaim"), ("", "v1", "ConfigMap"),
    ("", "v1", "ServiceAccount"), ("", "v1", "Endpoints"),
    ("apps", "v1", "ReplicaSet"), ("apps", "v1", "Deployment"),
    ("apps", "v1", "StatefulSet"), ("apps", "v1", "DaemonSet"),
    ("batch", "v1", "Job"), ("batch", "v1", "CronJob"),
    ("events.k8s.io", "v1", "Event"),
    ("certificates.k8s.io", "v1", "CertificateSigningRequest"),
    ("certificates.k8s.io", "v1beta1", "ClusterTrustBundle"),
    ("certificates.k8s.io", "v1beta1", "PodCertificateRequest"),
    ("certificates.k8s.io", "v1alpha1", "ClusterTrustBundle"),
    ("coordination.k8s.io", "v1beta1", "LeaseCandidate"),
    ("coordination.k8s.io", "v1", "Lease"),
    ("resource.k8s.io", "v1", "ResourceSlice"),
    ("resource.k8s.io", "v1beta1", "ResourceSlice"),
    ("resource.k8s.io", "v1beta2", "ResourceSlice"),
    ("resource.k8s.io", "v1alpha3", "ResourceSlice"),
    ("resource.k8s.io", "v1", "ResourceClaim"),
    ("batch", "v1beta1", "CronJob"),
    ("apps", "v1beta1", "StatefulSet"),
    ("apps", "v1beta2", "StatefulSet"),
    ("events.k8s.io", "v1beta1", "Event"),
]
LABELS = [
    "metadata.name", "metadata.namespace", "metadata.uid", "metadata.labels",
    "metadata.generation", "metadata.resourceVersion", "name", "namespace",
    "spec.nodeName", "spec.host", "spec.restartPolicy", "spec.schedulerName",
    "spec.serviceAccountName", "spec.hostNetwork", "spec.unschedulable",
    "spec.clusterIP", "spec.type", "status.phase", "status.podIP",
    "status.podIPs", "status.nominatedNodeName", "status.replicas",
    "status.successful", "status.succeeded", "status.readyReplicas", "type",
    "reason", "source", "reportingComponent", "reportingController",
    "involvedObject.kind", "involvedObject.namespace", "involvedObject.name",
    "involvedObject.uid", "involvedObject.apiVersion",
    "involvedObject.resourceVersion", "involvedObject.fieldPath",
    "involvedObject.foo", "regarding.name", "regarding.kind", "note", "action",
    "spec.signerName", "spec.username", "spec.suspend", "spec.selector",
    "status.conditions", "spec.leaseName", "spec.driver", "spec.podName", "spec.signerName", "", "Metadata.Name", "metadata.name ", "spec.",
    ".name", "spec.nodeName.x",
]

def meta(name="x", ns="ns", **kw):
    m = {"name": name}
    if ns is not None:
        m["namespace"] = ns
    m.update(kw)
    return m

def obj(group, version, kind, name, o):
    av = f"{group}/{version}" if group else version
    o = dict(o); o["apiVersion"] = av; o["kind"] = kind
    return {"group": group, "version": version, "kind": kind, "name": name, "object": o}

CONT = [{"name": "c", "image": "i"}]
objs = []

# ---- Pod
pod = lambda n, spec=None, status=None, m=None: obj("", "v1", "Pod", n, {
    "metadata": m or meta("p"), "spec": {"containers": CONT, **(spec or {})},
    **({"status": status} if status is not None else {})})
objs += [
    pod("minimal"),
    pod("no-status", status=None),
    pod("full", {"nodeName": "n1", "restartPolicy": "Never", "schedulerName": "s",
                 "serviceAccountName": "sa", "hostNetwork": True},
        {"phase": "Running", "podIP": "1.1.1.1",
         "podIPs": [{"ip": "10.0.0.1"}, {"ip": "10.0.0.2"}],
         "nominatedNodeName": "n2"}),
    pod("host-network-false", {"hostNetwork": False}),
    pod("podip-only-no-podips", status={"podIP": "9.9.9.9"}),
    pod("podips-only", status={"podIPs": [{"ip": "2001:db8::1"}]}),
    pod("podips-empty", status={"podIPs": []}),
    pod("podip-mismatch", status={"podIP": "1.1.1.1", "podIPs": [{"ip": "3.3.3.3"}]}),
    pod("cluster-scoped-meta", m={"name": "p"}),
    pod("unicode-name", m=meta("pød-é")),
    pod("empty-ns", m={"name": "p", "namespace": ""}),
    pod("pending", status={"phase": "Pending"}),
    pod("failed", status={"phase": "Failed"}),
    pod("host-network-with-secctx-nil", {"securityContext": {}}),
]
# ---- Node
node = lambda n, spec=None, m=None: obj("", "v1", "Node", n, {"metadata": m or {"name": "n"}, "spec": spec or {}})
objs += [
    node("minimal"),
    node("unschedulable", {"unschedulable": True}),
    node("unschedulable-false", {"unschedulable": False}),
    node("with-namespace-set", m=meta("n", "ignored")),
]
# ---- ReplicationController / ReplicaSet
for k, g in (("ReplicationController", ""), ("ReplicaSet", "apps")):
    base = {"selector": {"a": "b"}, "template": {"metadata": {"labels": {"a": "b"}}, "spec": {"containers": CONT}}}
    if g == "apps":
        base = {"selector": {"matchLabels": {"a": "b"}}, "template": {"metadata": {"labels": {"a": "b"}}, "spec": {"containers": CONT}}}
    objs += [
        obj(g, "v1", k, "no-status", {"metadata": meta("r"), "spec": base}),
        obj(g, "v1", k, "replicas-3", {"metadata": meta("r"), "spec": base, "status": {"replicas": 3}}),
        obj(g, "v1", k, "replicas-zero", {"metadata": meta("r"), "spec": base, "status": {"replicas": 0}}),
        obj(g, "v1", k, "replicas-big", {"metadata": meta("r"), "spec": base, "status": {"replicas": 2147483647}}),
        obj(g, "v1", k, "replicas-negative", {"metadata": meta("r"), "spec": base, "status": {"replicas": -1}}),
        obj(g, "v1", k, "ready-only", {"metadata": meta("r"), "spec": base, "status": {"readyReplicas": 2}}),
    ]
# ---- Job
jspec = {"template": {"spec": {"containers": CONT, "restartPolicy": "Never"}}}
objs += [
    obj("batch", "v1", "Job", "no-status", {"metadata": meta("j"), "spec": jspec}),
    obj("batch", "v1", "Job", "succeeded-3", {"metadata": meta("j"), "spec": jspec, "status": {"succeeded": 3}}),
    obj("batch", "v1", "Job", "succeeded-zero", {"metadata": meta("j"), "spec": jspec, "status": {"succeeded": 0}}),
    obj("batch", "v1", "Job", "failed-only", {"metadata": meta("j"), "spec": jspec, "status": {"failed": 2}}),
]
# ---- Event
iobj = {"kind": "Pod", "namespace": "ns", "name": "p", "uid": "u-1", "apiVersion": "v1",
        "resourceVersion": "42", "fieldPath": "spec.containers{c}"}
ev = lambda n, e: obj("", "v1", "Event", n, {"metadata": meta("e"), "involvedObject": iobj, **e})
objs += [
    ev("full", {"reason": "Started", "type": "Normal", "source": {"component": "kubelet"}, "reportingComponent": "ctl"}),
    ev("source-empty-falls-back", {"reason": "R", "type": "Warning", "reportingComponent": "ctl"}),
    ev("source-empty-no-reporting", {"reason": "R"}),
    ev("reporting-only", {"reportingComponent": "ctl"}),
    ev("no-involved-fields", {}),
    obj("", "v1", "Event", "bare", {"metadata": meta("e")}),
]
# ---- Namespace / Secret / Service / PV / PVC / ConfigMap
objs += [
    obj("", "v1", "Namespace", "minimal", {"metadata": {"name": "n"}}),
    obj("", "v1", "Namespace", "active", {"metadata": {"name": "n"}, "status": {"phase": "Active"}}),
    obj("", "v1", "Namespace", "terminating", {"metadata": {"name": "n"}, "status": {"phase": "Terminating"}}),
    obj("", "v1", "Secret", "no-type", {"metadata": meta("s")}),
    obj("", "v1", "Secret", "opaque", {"metadata": meta("s"), "type": "Opaque"}),
    obj("", "v1", "Secret", "tls", {"metadata": meta("s"), "type": "kubernetes.io/tls"}),
    obj("", "v1", "Service", "minimal", {"metadata": meta("s"), "spec": {"ports": [{"port": 80}]}}),
    obj("", "v1", "Service", "clusterip", {"metadata": meta("s"), "spec": {"clusterIP": "10.0.0.5", "type": "ClusterIP", "ports": [{"port": 80}]}}),
    obj("", "v1", "Service", "headless", {"metadata": meta("s"), "spec": {"clusterIP": "None", "ports": [{"port": 80}]}}),
    obj("", "v1", "Service", "nodeport", {"metadata": meta("s"), "spec": {"type": "NodePort", "ports": [{"port": 80}]}}),
    obj("", "v1", "PersistentVolume", "pv", {"metadata": {"name": "pv"}}),
    obj("", "v1", "PersistentVolumeClaim", "pvc", {"metadata": meta("pvc")}),
    obj("", "v1", "ConfigMap", "cm", {"metadata": meta("cm")}),
    obj("", "v1", "ConfigMap", "cm-no-ns", {"metadata": {"name": "cm"}}),
]

objs += [
    obj("certificates.k8s.io", "v1", "CertificateSigningRequest", "csr", {"metadata": {"name": "c"}, "spec": {"request": "AAAA", "signerName": "kubernetes.io/kubelet-serving", "usages": ["digital signature"]}}),
    obj("certificates.k8s.io", "v1", "CertificateSigningRequest", "csr-ns-ignored", {"metadata": meta("c", "ignored"), "spec": {"request": "AAAA", "signerName": "x/y"}}),
    obj("coordination.k8s.io", "v1beta1", "LeaseCandidate", "lc", {"metadata": meta("l"), "spec": {"leaseName": "kube-scheduler", "binaryVersion": "1.35.0", "emulationVersion": "1.35.0", "preferredStrategies": ["OldestEmulationVersion"]}}),
    obj("resource.k8s.io", "v1", "ResourceSlice", "node-slice", {"metadata": {"name": "rs"}, "spec": {"driver": "d.example.com", "nodeName": "n1", "pool": {"name": "p", "generation": 1, "resourceSliceCount": 1}}}),
    obj("resource.k8s.io", "v1", "ResourceSlice", "all-nodes", {"metadata": {"name": "rs"}, "spec": {"driver": "d.example.com", "allNodes": True, "pool": {"name": "p", "generation": 1, "resourceSliceCount": 1}}}),
    obj("resource.k8s.io", "v1", "ResourceSlice", "no-node", {"metadata": {"name": "rs"}, "spec": {"driver": "d.example.com", "pool": {"name": "p", "generation": 1, "resourceSliceCount": 1}}}),
    obj("resource.k8s.io", "v1", "ResourceClaim", "claim", {"metadata": meta("rc"), "spec": {}}),
    obj("resource.k8s.io", "v1", "ResourceClaimTemplate", "tmpl", {"metadata": meta("rt"), "spec": {"spec": {}}}),
]

cases = {
    "labels": [{"group": g, "version": v, "kind": k, "label": l} for (g, v, k) in GVKS for l in LABELS],
    "objects": objs,
}
with open(sys.argv[1], "w") as f:
    json.dump(cases, f, indent=1, sort_keys=True)
    f.write("\n")

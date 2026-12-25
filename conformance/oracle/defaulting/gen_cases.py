#!/usr/bin/env python3
"""Deterministic corpus for the defaulting oracle (seeded).

Each case is a minimal versioned object. Hand-written families probe one
defaulter each; seeded families combine optional fields so omitted, null and
explicitly-empty values all appear.
"""
import copy, json, random, sys

R = random.Random(1135)
cases = []


def add(cid, api, kind, obj):
    obj = dict(obj)
    obj.setdefault("apiVersion", api)
    obj.setdefault("kind", kind)
    obj.setdefault("metadata", {"name": "x", "namespace": "default"})
    cases.append({"id": cid, "apiVersion": api, "kind": kind, "object": obj})


def container(**kw):
    c = {"name": "c", "image": "busybox"}
    c.update(kw)
    return c


def podspec(**kw):
    s = {"containers": [container()]}
    s.update(kw)
    return s


def tmpl(spec):
    return {"metadata": {"labels": {"a": "b"}}, "spec": spec}


SEL = {"matchLabels": {"a": "b"}}

# --- hand-written: one defaulter each -------------------------------------
add("pod/minimal", "v1", "Pod", {"spec": podspec()})
add("pod/empty-strings", "v1", "Pod", {"spec": podspec(
    restartPolicy="", dnsPolicy="", schedulerName="", containers=[container(
        terminationMessagePath="", terminationMessagePolicy="", imagePullPolicy="")])})
add("pod/pull-policy-latest", "v1", "Pod", {"spec": podspec(containers=[container(image="nginx:latest")])})
add("pod/pull-policy-tag", "v1", "Pod", {"spec": podspec(containers=[container(image="nginx:1.2")])})
for _i, _img in enumerate(["nginx@sha256:" + "a" * 32, "nginx@sha256:" + "A" * 64, "nginx@sha384:" + "a" * 96, "nginx@md5:" + "a" * 32, "[::zz]/repo", "[::1]:5000/repo", "[::1]:5000/repo:tag"]):
    add("pod/pull-policy-ref-%d" % _i, "v1", "Pod", {"spec": podspec(containers=[container(image=_img)])})
add("pod/pull-policy-digest", "v1", "Pod", {"spec": podspec(containers=[container(image="nginx@sha256:" + "a" * 64)])})
add("pod/pull-policy-notag", "v1", "Pod", {"spec": podspec(containers=[container(image="nginx")])})
add("pod/ports-protocol", "v1", "Pod", {"spec": podspec(containers=[container(
    ports=[{"containerPort": 80}, {"containerPort": 53, "protocol": "UDP"}])])})
add("pod/probe-defaults", "v1", "Pod", {"spec": podspec(containers=[container(
    livenessProbe={"httpGet": {"port": 80}},
    readinessProbe={"tcpSocket": {"port": 80}},
    startupProbe={"exec": {"command": ["true"]}})])})
add("pod/probe-grpc", "v1", "Pod", {"spec": podspec(containers=[container(
    livenessProbe={"grpc": {"port": 9}})])})
add("pod/httpget-scheme", "v1", "Pod", {"spec": podspec(containers=[container(
    livenessProbe={"httpGet": {"port": 80, "scheme": ""}})])})
add("pod/lifecycle-http", "v1", "Pod", {"spec": podspec(containers=[container(
    lifecycle={"postStart": {"httpGet": {"port": 80}}, "preStop": {"httpGet": {"port": 80, "scheme": "HTTPS"}}})])})
add("pod/env-fieldref", "v1", "Pod", {"spec": podspec(containers=[container(
    env=[{"name": "A", "valueFrom": {"fieldRef": {"fieldPath": "spec.nodeName"}}}])])})
add("pod/limits-to-requests", "v1", "Pod", {"spec": podspec(containers=[container(
    resources={"limits": {"cpu": "1", "memory": "1Gi"}})])})
add("pod/requests-and-limits", "v1", "Pod", {"spec": podspec(containers=[container(
    resources={"requests": {"cpu": "1"}, "limits": {"cpu": "2", "memory": "1Gi"}})])})
add("pod/init-limits", "v1", "Pod", {"spec": podspec(initContainers=[container(
    name="i", resources={"limits": {"cpu": "1"}})])})
add("pod/pod-level-resources", "v1", "Pod", {"spec": podspec(
    resources={"limits": {"cpu": "2"}})})
add("pod/hugepages", "v1", "Pod", {"spec": podspec(containers=[container(
    resources={"limits": {"hugepages-2Mi": "2Mi", "memory": "1Gi"}})])})
add("pod/hostnetwork-ports", "v1", "Pod", {"spec": podspec(hostNetwork=True, containers=[container(
    ports=[{"containerPort": 8080}])])})
add("pod/hostnetwork-ports-hostport", "v1", "Pod", {"spec": podspec(hostNetwork=True, containers=[container(
    ports=[{"containerPort": 8080, "hostPort": 9}])])})
add("pod/security-context-null", "v1", "Pod", {"spec": podspec(securityContext=None)})
add("pod/enable-service-links-false", "v1", "Pod", {"spec": podspec(enableServiceLinks=False)})
add("pod/tgps-zero", "v1", "Pod", {"spec": podspec(terminationGracePeriodSeconds=0)})
add("pod/ephemeral", "v1", "Pod", {"spec": podspec(ephemeralContainers=[{"name": "e", "image": "busybox"}])})
add("pod/ephemeral-target", "v1", "Pod", {"spec": podspec(ephemeralContainers=[{
    "name": "e", "image": "busybox:latest", "targetContainerName": "c"}])})
vols = [
    {"name": "v", "secret": {"secretName": "s"}},
    {"name": "v", "configMap": {"name": "c"}},
    {"name": "v", "downwardAPI": {"items": [{"path": "p", "fieldRef": {"fieldPath": "metadata.name"}}]}},
    {"name": "v", "projected": {"sources": [{"secret": {"name": "s"}}, {"configMap": {"name": "c"}},
        {"serviceAccountToken": {"path": "t"}}]}},
    {"name": "v", "emptyDir": {}},
    {"name": "v", "hostPath": {"path": "/x"}},
    {"name": "v"},
    {"name": "v", "iscsi": {"targetPortal": "1.2.3.4", "iqn": "i", "lun": 0}},
    {"name": "v", "rbd": {"monitors": ["m"], "image": "i"}},
    {"name": "v", "azureDisk": {"diskName": "d", "diskURI": "u"}},
    {"name": "v", "scaleIO": {"gateway": "g", "system": "s", "secretRef": {"name": "n"}}},
    {"name": "v", "ephemeral": {"volumeClaimTemplate": {"spec": {"resources": {"requests": {"storage": "1Gi"}}}}}},
    {"name": "v", "image": {"reference": "r"}},
    {"name": "v", "nfs": {"server": "s", "path": "/p"}},
]
for i, v in enumerate(vols):
    add(f"pod/volume-{i}", "v1", "Pod", {"spec": podspec(volumes=[v])})

add("service/minimal", "v1", "Service", {"spec": {"ports": [{"port": 80}]}})
add("service/udp", "v1", "Service", {"spec": {"ports": [{"port": 80, "protocol": "UDP", "targetPort": 8080}]}})
add("service/headless-none", "v1", "Service", {"spec": {"clusterIP": "None", "ports": [{"port": 80}]}})
add("service/lb", "v1", "Service", {"spec": {"type": "LoadBalancer", "ports": [{"port": 80}]}})
add("service/nodeport", "v1", "Service", {"spec": {"type": "NodePort", "ports": [{"port": 80}]}})
add("service/externalname", "v1", "Service", {"spec": {"type": "ExternalName", "externalName": "e.com"}})
add("service/affinity-clientip", "v1", "Service", {"spec": {"sessionAffinity": "ClientIP", "ports": [{"port": 80}]}})
add("service/affinity-cfg", "v1", "Service", {"spec": {"sessionAffinity": "ClientIP",
    "sessionAffinityConfig": {"clientIP": {}}, "ports": [{"port": 80}]}})
add("service/etp-local", "v1", "Service", {"spec": {"type": "LoadBalancer", "externalTrafficPolicy": "Local",
    "ports": [{"port": 80}]}})
add("service/appprotocol", "v1", "Service", {"spec": {"ports": [{"port": 80, "appProtocol": "h2c"}]}})
add("service/empty-type", "v1", "Service", {"spec": {"type": "", "ports": [{"port": 80}]}})

add("pvc/minimal", "v1", "PersistentVolumeClaim", {"spec": {"resources": {"requests": {"storage": "1Gi"}}}})
add("pvc/block", "v1", "PersistentVolumeClaim", {"spec": {"volumeMode": "Block"}})
add("pv/minimal", "v1", "PersistentVolume", {"spec": {"capacity": {"storage": "1Gi"}, "hostPath": {"path": "/x"}}})
add("pv/block", "v1", "PersistentVolume", {"spec": {"volumeMode": "Block"}})
add("rc/minimal", "v1", "ReplicationController", {"spec": {"template": tmpl(podspec())}})
add("rc/replicas-zero", "v1", "ReplicationController", {"spec": {"replicas": 0, "template": tmpl(podspec())}})
add("rc/no-selector", "v1", "ReplicationController", {"spec": {"template": tmpl(podspec())}})
add("limitrange/minimal", "v1", "LimitRange", {"spec": {"limits": [
    {"type": "Container", "max": {"cpu": "2"}, "min": {"cpu": "1"}}]}})
add("limitrange/default", "v1", "LimitRange", {"spec": {"limits": [
    {"type": "Container", "default": {"cpu": "2"}}]}})
add("limitrange/default-request", "v1", "LimitRange", {"spec": {"limits": [
    {"type": "Container", "defaultRequest": {"cpu": "1"}}]}})
add("limitrange/pod", "v1", "LimitRange", {"spec": {"limits": [{"type": "Pod", "max": {"cpu": "2"}}]}})
add("namespace/minimal", "v1", "Namespace", {})
add("node/minimal", "v1", "Node", {"spec": {}})
add("endpoints/minimal", "v1", "Endpoints", {"subsets": [{"addresses": [{"ip": "1.2.3.4"}], "ports": [{"port": 80}]}]})
add("secret/minimal", "v1", "Secret", {})
add("configmap/minimal", "v1", "ConfigMap", {})
add("sa/minimal", "v1", "ServiceAccount", {})
add("resourcequota/minimal", "v1", "ResourceQuota", {"spec": {"hard": {"pods": "1"}}})
# SetDefaults_ResourceList rounds every quantity up to milli scale (RoundUp(-3)).
add("resourcequota/round", "v1", "ResourceQuota", {"spec": {"hard": {"cpu": "0.0001", "memory": "1.5Gi"}}, "status": {"hard": {"cpu": "1.0005"}, "used": {"cpu": "0.0004"}}})
add("limitrange/round", "v1", "LimitRange", {"spec": {"limits": [{"type": "Container", "max": {"cpu": "1.0005"}, "min": {"cpu": "0.0001"}, "default": {"cpu": "0.0003"}, "defaultRequest": {"cpu": "0.0002"}, "maxLimitRequestRatio": {"cpu": "1.0001"}}, {"type": "Pod", "max": {"memory": "0.5"}}]}})
add("node/round", "v1", "Node", {"spec": {}, "status": {"capacity": {"cpu": "0.0001"}, "allocatable": {"cpu": "1.0005"}}})
add("pv/round", "v1", "PersistentVolume", {"spec": {"capacity": {"storage": "0.0001"}, "hostPath": {"path": "/x"}}})
add("pvc/round", "v1", "PersistentVolumeClaim", {"spec": {"resources": {"requests": {"storage": "0.0001"}, "limits": {"storage": "1.0005"}}}, "status": {"capacity": {"storage": "0.0002"}, "allocatedResources": {"storage": "0.0003"}}})
def round_resources():
    return {"limits": {"cpu": "1.0005"}, "requests": {"cpu": "0.0001"}}


def round_status(name):
    return {"name": name, "allocatedResources": {"cpu": "0.0002"}, "resources": round_resources()}


add("pod/round-status", "v1", "Pod", {"spec": podspec(), "status": {
    "initContainerStatuses": [round_status("i")],
    "containerStatuses": [round_status("c")],
    "ephemeralContainerStatuses": [round_status("e")],
    "allocatedResources": {"cpu": "0.0003"},
    "resources": round_resources()}})
ROUND_CLAIM = {"spec": {"resources": {"requests": {"storage": "0.0001"}, "limits": {"storage": "1.0005"}}}}
add("pod/round-ephemeral-claim", "v1", "Pod", {"spec": podspec(volumes=[
    {"name": "v", "ephemeral": {"volumeClaimTemplate": ROUND_CLAIM}}])})
add("statefulset/round-claim-template", "apps/v1", "StatefulSet", {"spec": {
    "selector": SEL, "serviceName": "s", "template": tmpl(podspec()),
    "volumeClaimTemplates": [dict(ROUND_CLAIM, metadata={"name": "d"}, status={
        "capacity": {"storage": "0.0002"}, "allocatedResources": {"storage": "0.0003"}})]}})


# RoundUp(-3) boundaries: negative sub-milli (away from zero), zero, exact and
# just-over milli values, very large and binary-SI (Quantity.RoundUp,
# apimachinery api/resource/quantity.go).
EDGE_QUANTITIES = {
    "neg-sub-milli": "-0.0001", "neg-milli": "-0.001", "neg-over-milli": "-1.0005",
    "zero": "0", "zero-decimal": "0.0", "zero-milli": "0m", "zero-binary": "0Ki",
    "milli": "0.001", "milli-trailing-zero": "0.0010", "over-milli": "0.0011",
    "nano": "1n", "micro": "999u",
    "huge-exp": "1e30", "huge-digits": "9999999999999999999",
    "huge-fraction": "9999999999999999999.0001",
    "binary": "1.5Gi", "binary-small": "0.0001Ki", "binary-large": "8Ei",
}
for label, q in EDGE_QUANTITIES.items():
    add(f"resourcequota/round-{label}", "v1", "ResourceQuota", {"spec": {"hard": {"cpu": q}}})

for api in ("apps/v1",):
    add("deployment/minimal", api, "Deployment", {"spec": {"selector": SEL, "template": tmpl(podspec())}})
    add("deployment/strategy-rolling", api, "Deployment", {"spec": {"selector": SEL, "template": tmpl(podspec()),
        "strategy": {"type": "RollingUpdate"}}})
    add("deployment/strategy-rolling-cfg", api, "Deployment", {"spec": {"selector": SEL, "template": tmpl(podspec()),
        "strategy": {"rollingUpdate": {"maxSurge": 0}}}})
    add("deployment/strategy-recreate", api, "Deployment", {"spec": {"selector": SEL, "template": tmpl(podspec()),
        "strategy": {"type": "Recreate"}}})
    add("deployment/replicas-zero", api, "Deployment", {"spec": {"replicas": 0, "selector": SEL, "template": tmpl(podspec())}})
    add("replicaset/minimal", api, "ReplicaSet", {"spec": {"selector": SEL, "template": tmpl(podspec())}})
    add("statefulset/minimal", api, "StatefulSet", {"spec": {"selector": SEL, "serviceName": "s", "template": tmpl(podspec())}})
    add("statefulset/ondelete", api, "StatefulSet", {"spec": {"selector": SEL, "serviceName": "s", "template": tmpl(podspec()),
        "updateStrategy": {"type": "OnDelete"}}})
    add("statefulset/rolling-partition", api, "StatefulSet", {"spec": {"selector": SEL, "serviceName": "s",
        "template": tmpl(podspec()), "updateStrategy": {"rollingUpdate": {"partition": 1}}}})
    add("statefulset/vct", api, "StatefulSet", {"spec": {"selector": SEL, "serviceName": "s", "template": tmpl(podspec()),
        "volumeClaimTemplates": [{"metadata": {"name": "d"}, "spec": {"resources": {"requests": {"storage": "1Gi"}}}}]}})
    add("statefulset/retention", api, "StatefulSet", {"spec": {"selector": SEL, "serviceName": "s", "template": tmpl(podspec()),
        "persistentVolumeClaimRetentionPolicy": {}}})
    add("daemonset/minimal", api, "DaemonSet", {"spec": {"selector": SEL, "template": tmpl(podspec())}})
    add("daemonset/ondelete", api, "DaemonSet", {"spec": {"selector": SEL, "template": tmpl(podspec()),
        "updateStrategy": {"type": "OnDelete"}}})
    add("daemonset/rolling-cfg", api, "DaemonSet", {"spec": {"selector": SEL, "template": tmpl(podspec()),
        "updateStrategy": {"rollingUpdate": {"maxSurge": 1}}}})

add("job/minimal", "batch/v1", "Job", {"spec": {"template": tmpl(podspec(restartPolicy="Never"))}})
add("job/parallelism", "batch/v1", "Job", {"spec": {"parallelism": 3, "template": tmpl(podspec(restartPolicy="Never"))}})
add("job/completions", "batch/v1", "Job", {"spec": {"completions": 3, "template": tmpl(podspec(restartPolicy="Never"))}})
add("job/indexed", "batch/v1", "Job", {"spec": {"completionMode": "Indexed", "completions": 3,
    "template": tmpl(podspec(restartPolicy="Never"))}})
add("job/backoff-per-index", "batch/v1", "Job", {"spec": {"completionMode": "Indexed", "completions": 3,
    "backoffLimitPerIndex": 1, "template": tmpl(podspec(restartPolicy="Never"))}})
add("job/pod-failure-policy", "batch/v1", "Job", {"spec": {"podFailurePolicy": {"rules": [
    {"action": "Ignore", "onPodConditions": [{"type": "DisruptionTarget"}]}]},
    "template": tmpl(podspec(restartPolicy="Never"))}})
add("job/success-policy", "batch/v1", "Job", {"spec": {"completionMode": "Indexed", "completions": 3,
    "successPolicy": {"rules": [{"succeededCount": 1}]}, "template": tmpl(podspec(restartPolicy="Never"))}})
add("job/suspend-null", "batch/v1", "Job", {"spec": {"suspend": None, "template": tmpl(podspec(restartPolicy="Never"))}})
add("cronjob/minimal", "batch/v1", "CronJob", {"spec": {"schedule": "* * * * *", "jobTemplate": {"spec": {
    "template": tmpl(podspec(restartPolicy="Never"))}}}})
add("cronjob/policies", "batch/v1", "CronJob", {"spec": {"schedule": "* * * * *", "concurrencyPolicy": "",
    "jobTemplate": {"spec": {"template": tmpl(podspec(restartPolicy="Never"))}}}})
add("cronjob/history-zero", "batch/v1", "CronJob", {"spec": {"schedule": "* * * * *", "successfulJobsHistoryLimit": 0,
    "failedJobsHistoryLimit": 0, "jobTemplate": {"spec": {"template": tmpl(podspec(restartPolicy="Never"))}}}})

add("hpa/minimal", "autoscaling/v2", "HorizontalPodAutoscaler", {"spec": {"maxReplicas": 3,
    "scaleTargetRef": {"kind": "Deployment", "name": "d"}}})
add("hpa/behavior", "autoscaling/v2", "HorizontalPodAutoscaler", {"spec": {"maxReplicas": 3,
    "scaleTargetRef": {"kind": "Deployment", "name": "d"}, "behavior": {"scaleUp": {}, "scaleDown": {}}}})
add("ingress/minimal", "networking.k8s.io/v1", "Ingress", {"spec": {"rules": [{"http": {"paths": [
    {"path": "/", "backend": {"service": {"name": "s", "port": {"number": 80}}}}]}}]}})
add("netpol/minimal", "networking.k8s.io/v1", "NetworkPolicy", {"spec": {"podSelector": {},
    "ingress": [{"ports": [{"port": 80}]}]}})
add("netpol/policytypes-egress", "networking.k8s.io/v1", "NetworkPolicy", {"spec": {"podSelector": {},
    "egress": [{}]}})
add("pdb/minimal", "policy/v1", "PodDisruptionBudget", {"spec": {"minAvailable": 1, "selector": SEL}})
add("sc/minimal", "storage.k8s.io/v1", "StorageClass", {"provisioner": "p"})
add("csidriver/minimal", "storage.k8s.io/v1", "CSIDriver", {"spec": {}})
add("eps/minimal", "discovery.k8s.io/v1", "EndpointSlice", {"addressType": "IPv4",
    "endpoints": [{"addresses": ["1.2.3.4"]}], "ports": [{"port": 80}]})

# --- seeded combinations ---------------------------------------------------
OPT = {
    "restartPolicy": ["", "Always", "OnFailure", "Never"],
    "dnsPolicy": ["", "ClusterFirst", "Default"],
    "terminationGracePeriodSeconds": [0, 1, 30],
    "enableServiceLinks": [True, False],
    "hostNetwork": [True, False],
    "automountServiceAccountToken": [True, False],
}
CIMG = ["a", "a:latest", "a:1", "a@sha256:" + "b" * 64, "r:5000/a", "r:5000/a:2", ""]
CRES = [None, {}, {"limits": {"cpu": "1"}}, {"requests": {"cpu": "1"}},
        {"limits": {"cpu": "2", "memory": "1Gi"}, "requests": {"cpu": "1"}},
        {"limits": {"cpu": "1"}, "requests": {}}, {"limits": {}, "requests": {}}]
CPORT = [None, [], [{"containerPort": 80}], [{"containerPort": 80, "protocol": ""}],
         [{"containerPort": 80, "hostPort": 80}]]
PROBE = [None, {"httpGet": {"port": 80}}, {"httpGet": {"port": 80, "scheme": ""}},
         {"tcpSocket": {"port": 1}}, {"exec": {"command": []}}, {"grpc": {"port": 1}},
         {"httpGet": {"port": 80}, "periodSeconds": 0, "timeoutSeconds": 0,
          "successThreshold": 0, "failureThreshold": 0}]
for n in range(150):
    r = random.Random(1000 + n)
    spec = {}
    for k, vs in OPT.items():
        if r.random() < 0.4:
            spec[k] = r.choice(vs)
    cs = []
    for ci in range(r.randint(1, 3)):
        c = {"name": f"c{ci}", "image": r.choice(CIMG)}
        res = r.choice(CRES)
        if res is not None:
            c["resources"] = copy.deepcopy(res)
        p = r.choice(CPORT)
        if p is not None:
            c["ports"] = copy.deepcopy(p)
        for pk in ("livenessProbe", "readinessProbe", "startupProbe"):
            pv = r.choice(PROBE)
            if pv is not None and r.random() < 0.4:
                c[pk] = copy.deepcopy(pv)
        if r.random() < 0.2:
            c["terminationMessagePolicy"] = r.choice(["", "File", "FallbackToLogsOnError"])
        cs.append(c)
    spec["containers"] = cs
    if r.random() < 0.3:
        spec["initContainers"] = [{"name": "i", "image": r.choice(CIMG),
                                   **({"resources": copy.deepcopy(r.choice(CRES))} if r.random() < 0.5 else {})}]
        if spec["initContainers"][0].get("resources") is None:
            spec["initContainers"][0].pop("resources", None)
    add(f"pod/seeded-{n}", "v1", "Pod", {"spec": spec})
    # the same spec as a workload template: Pod-only defaults must NOT apply
    add(f"deployment/seeded-{n}", "apps/v1", "Deployment",
        {"spec": {"selector": SEL, "template": tmpl(copy.deepcopy(spec))}})

# --- further kinds ----------------------------------------------------------
# Appended at the end so the seeded cases above do not change.
CLUSTER = {"name": "x"}
NET = "networking.k8s.io/v1"

# The volume-source and pod-template defaulters outside a Pod
# (SetObjectDefaults_{PodTemplate,StatefulSet,ReplicationController,CronJob}).
add("podtemplate/minimal", "v1", "PodTemplate", {"template": tmpl(podspec())})
add("podtemplate/hostnetwork-ports", "v1", "PodTemplate", {"template": tmpl(podspec(
    hostNetwork=True, containers=[container(ports=[{"containerPort": 8080}])]))})
add("podtemplate/limits", "v1", "PodTemplate", {"template": tmpl(podspec(containers=[container(
    resources={"limits": {"cpu": "1.0005"}})]))})
for i, v in enumerate(vols):
    add(f"podtemplate/volume-{i}", "v1", "PodTemplate", {"template": tmpl(podspec(volumes=[v]))})
    add(f"statefulset/volume-{i}", "apps/v1", "StatefulSet", {"spec": {
        "selector": SEL, "serviceName": "s", "template": tmpl(podspec(volumes=[v]))}})
    add(f"rc/volume-{i}", "v1", "ReplicationController", {"spec": {"template": tmpl(podspec(volumes=[v]))}})
    add(f"cronjob/volume-{i}", "batch/v1", "CronJob", {"spec": {"schedule": "* * * * *", "jobTemplate": {"spec": {
        "template": tmpl(podspec(restartPolicy="Never", volumes=[v]))}}}})

# SetDefaults_IngressClass.
for label, params in {
    "no-params": None,
    "params-no-scope": {"kind": "K", "name": "n"},
    "params-empty-scope": {"kind": "K", "name": "n", "scope": ""},
    "params-namespace": {"kind": "K", "name": "n", "scope": "Namespace", "namespace": "ns"},
    "params-empty": {},
}.items():
    spec = {"controller": "example.com/c"}
    if params is not None:
        spec["parameters"] = params
    add(f"ingressclass/{label}", NET, "IngressClass", {"metadata": CLUSTER, "spec": spec})
add("ingressclass/no-spec", NET, "IngressClass", {"metadata": CLUSTER})

# Kinds without a defaulter: decoding must add nothing.
add("servicecidr/minimal", NET, "ServiceCIDR", {"metadata": CLUSTER, "spec": {"cidrs": ["10.96.0.0/24"]}})
add("servicecidr/empty", NET, "ServiceCIDR", {"metadata": CLUSTER})
add("ipaddress/minimal", NET, "IPAddress", {"metadata": {"name": "10.96.0.1"}, "spec": {
    "parentRef": {"resource": "services", "namespace": "default", "name": "s"}}})
add("controllerrevision/minimal", "apps/v1", "ControllerRevision", {"revision": 1})
add("controllerrevision/data", "apps/v1", "ControllerRevision",
    {"revision": 2, "data": {"spec": {"template": {"$patch": "replace"}}}})
add("event/minimal", "v1", "Event", {"involvedObject": {"kind": "Pod", "name": "p"}})
add("event/full", "v1", "Event", {"involvedObject": {"kind": "Pod", "name": "p", "namespace": "default"},
    "reason": "R", "message": "m", "type": "Normal", "count": 1, "source": {"component": "c"},
    "series": {"count": 2}, "action": "a", "reportingComponent": "example.com/c", "reportingInstance": "i"})

# More shapes for the kinds with a single case above.
add("ingress/default-backend", NET, "Ingress", {"spec": {"defaultBackend": {
    "service": {"name": "s", "port": {"name": "http"}}}}})
add("ingress/tls-pathtype", NET, "Ingress", {"spec": {"ingressClassName": "c", "tls": [{"hosts": ["a.example.com"]}],
    "rules": [{"host": "a.example.com", "http": {"paths": [{"path": "/", "pathType": "Prefix",
        "backend": {"resource": {"kind": "K", "name": "n"}}}]}}]}})
add("pdb/max-unavailable", "policy/v1", "PodDisruptionBudget", {"spec": {
    "maxUnavailable": "50%", "unhealthyPodEvictionPolicy": "AlwaysAllow"}})
add("pdb/empty-spec", "policy/v1", "PodDisruptionBudget", {"spec": {}})
add("eps/empty-port", "discovery.k8s.io/v1", "EndpointSlice", {"addressType": "IPv6", "ports": [{}],
    "endpoints": [{"addresses": ["fd00::1"], "conditions": {}}]})
add("eps/port-fields", "discovery.k8s.io/v1", "EndpointSlice", {"addressType": "IPv4",
    "ports": [{"name": "", "protocol": "UDP", "port": 53}], "endpoints": []})

# Non-default feature gates: SetDefaults_Volume (ImageVolume) and SetDefaults_Pod
# (PodLevelResources), pkg/apis/core/v1/defaults.go.
add("gates/image-volume-off", "v1", "Pod", {"spec": podspec(volumes=[{"name": "v", "image": {"reference": "r"}}])})
cases[-1]["featureGates"] = {"ImageVolume": False}
add("gates/pod-level-resources-off", "v1", "Pod", {"spec": podspec(
    resources={"limits": {"cpu": "2", "hugepages-2Mi": "2Mi"}})})
cases[-1]["featureGates"] = {"PodLevelResources": False}

json.dump(cases, open(sys.argv[1], "w"), indent=1, sort_keys=True)
open(sys.argv[1], "a").write("\n")

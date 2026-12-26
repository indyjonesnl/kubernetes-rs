#!/usr/bin/env python3
"""Deterministic corpus for the validation oracle (seeded).

Per kind: a valid base object, a pool of single-field mutations (each is a
list of set/del operations), every mutation alone, seeded random 2-3
combinations, and update cases (old = base, new = mutated) covering immutable
fields. Namespace-mismatch and cluster/namespace-scope probes are generic.
"""
import copy, json, random, sys

R = random.Random(1135)
cases = []


def setp(obj, path, val):
    cur = obj
    parts = path.split(".")
    for i, p in enumerate(parts[:-1]):
        nxt = parts[i + 1]
        key = int(p) if p.isdigit() else p
        if isinstance(cur, list):
            while len(cur) <= key:
                cur.append({})
            cur = cur[key]
        else:
            if key not in cur or cur[key] is None:
                cur[key] = [] if nxt.isdigit() else {}
            cur = cur[key]
    last = parts[-1]
    if isinstance(cur, list):
        k = int(last)
        while len(cur) <= k:
            cur.append(None)
        cur[k] = val
    else:
        cur[last] = val


def delp(obj, path):
    cur = obj
    parts = path.split(".")
    try:
        for p in parts[:-1]:
            cur = cur[int(p) if isinstance(cur, list) else p]
        if isinstance(cur, list):
            cur.pop(int(parts[-1]))
        else:
            cur.pop(parts[-1], None)
    except (KeyError, IndexError, TypeError):
        pass


def apply(obj, ops):
    o = copy.deepcopy(obj)
    for op in ops:
        if op[0] == "set":
            setp(o, op[1], op[2])
        else:
            delp(o, op[1])
    return o


def S(path, val):
    return ("set", path, val)


def D(path):
    return ("del", path)


def tmpl(spec, labels=None):
    return {"metadata": {"labels": labels or {"a": "b"}}, "spec": spec}


POD = {"containers": [{"name": "c", "image": "busybox"}]}
SEL = {"matchLabels": {"a": "b"}}
NS = "default"

# kind -> (apiVersion, namespaced, base)
BASES = {
    "Pod": ("v1", True, {"spec": copy.deepcopy(POD)}),
    "ConfigMap": ("v1", True, {"data": {"k": "v"}}),
    "Secret": ("v1", True, {"type": "Opaque", "data": {"k": "dg=="}}),
    "ServiceAccount": ("v1", True, {}),
    "Namespace": ("v1", False, {}),
    "Node": ("v1", False, {"spec": {}}),
    "PersistentVolume": ("v1", False, {"spec": {"capacity": {"storage": "1Gi"}, "accessModes": ["ReadWriteOnce"],
                                                "hostPath": {"path": "/x"}}}),
    "PersistentVolumeClaim": ("v1", True, {"spec": {"accessModes": ["ReadWriteOnce"],
                                                    "resources": {"requests": {"storage": "1Gi"}}}}),
    "ReplicationController": ("v1", True, {"spec": {"replicas": 1, "selector": {"a": "b"},
                                                     "template": tmpl(POD)}}),
    "LimitRange": ("v1", True, {"spec": {"limits": [{"type": "Container", "max": {"cpu": "2"}, "min": {"cpu": "1"}}]}}),
    "ResourceQuota": ("v1", True, {"spec": {"hard": {"pods": "10"}}}),
    "Endpoints": ("v1", True, {"subsets": [{"addresses": [{"ip": "1.2.3.4"}], "ports": [{"port": 80}]}]}),
    "Deployment": ("apps/v1", True, {"spec": {"selector": SEL, "template": tmpl(POD)}}),
    "ReplicaSet": ("apps/v1", True, {"spec": {"selector": SEL, "template": tmpl(POD)}}),
    "StatefulSet": ("apps/v1", True, {"spec": {"selector": SEL, "serviceName": "s", "template": tmpl(POD)}}),
    "DaemonSet": ("apps/v1", True, {"spec": {"selector": SEL, "template": tmpl(POD)}}),
    "Job": ("batch/v1", True, {"spec": {"template": tmpl({**POD, "restartPolicy": "Never"})}}),
    "CronJob": ("batch/v1", True, {"spec": {"schedule": "* * * * *", "jobTemplate": {"spec": {
        "template": tmpl({**POD, "restartPolicy": "Never"})}}}}),
    "HorizontalPodAutoscaler": ("autoscaling/v2", True, {"spec": {"maxReplicas": 3,
        "scaleTargetRef": {"apiVersion": "apps/v1", "kind": "Deployment", "name": "d"}}}),
    "Ingress": ("networking.k8s.io/v1", True, {"spec": {"defaultBackend": {"service": {"name": "s", "port": {"number": 80}}}}}),
    "NetworkPolicy": ("networking.k8s.io/v1", True, {"spec": {"podSelector": {}}}),
    "PodDisruptionBudget": ("policy/v1", True, {"spec": {"minAvailable": 1, "selector": SEL}}),
    "StorageClass": ("storage.k8s.io/v1", False, {"provisioner": "example.com/p"}),
    "EndpointSlice": ("discovery.k8s.io/v1", True, {"addressType": "IPv4", "endpoints": [{"addresses": ["1.2.3.4"]}],
                                                    "ports": [{"port": 80}]}),
    "Role": ("rbac.authorization.k8s.io/v1", True, {"rules": [{"apiGroups": [""], "resources": ["pods"], "verbs": ["get"]}]}),
    "RoleBinding": ("rbac.authorization.k8s.io/v1", True, {"roleRef": {"apiGroup": "rbac.authorization.k8s.io",
        "kind": "Role", "name": "r"}, "subjects": [{"kind": "User", "name": "u", "apiGroup": "rbac.authorization.k8s.io"}]}),
    "PriorityClass": ("scheduling.k8s.io/v1", False, {"value": 100}),
}

# Generic metadata mutations, applied to every kind.
# Further resources of the core, apps and networking groups. Appended to BASES so
# the cases of the kinds above keep their order.
BASES.update({
    "PodTemplate": ("v1", True, {"template": tmpl(copy.deepcopy(POD))}),
    "ControllerRevision": ("apps/v1", True, {"revision": 1, "data": {"spec": {"template": "x"}}}),
    "IngressClass": ("networking.k8s.io/v1", False, {"spec": {"controller": "example.com/ingress"}}),
    "ServiceCIDR": ("networking.k8s.io/v1", False, {"spec": {"cidrs": ["10.96.0.0/24"]}}),
    "IPAddress": ("networking.k8s.io/v1", False, {
        "spec": {"parentRef": {"group": "", "resource": "services", "namespace": "default", "name": "s"}}}),
})

# Service (ValidateServiceCreate/Update) and Event, both on the core group and
# on events.k8s.io, whose rules differ (ValidateEventCreate).
REF = {"apiVersion": "v1", "kind": "Pod", "name": "p", "namespace": NS}
MICRO = "2026-01-01T00:00:00.000000Z"
BASES.update({
    "Service": ("v1", True, {"spec": {"selector": {"a": "b"}, "ports": [{"port": 80}]}}),
    "Event": ("v1", True, {"involvedObject": REF, "reason": "R", "message": "m", "type": "Normal"}),
    "EventsV1": ("events.k8s.io/v1", True, {"eventTime": MICRO, "reportingController": "example.com/c",
        "reportingInstance": "i", "action": "A", "reason": "R", "regarding": REF, "note": "m", "type": "Normal"}),
})
# Case keys that are not the object's kind.
KIND_OF = {"EventsV1": "Event"}

LB = S("spec.type", "LoadBalancer")
NODEPORT = S("spec.type", "NodePort")
EXTNAME = [S("spec.type", "ExternalName"), S("spec.externalName", "example.com")]
PORT = {"port": 80}

META = {
    "name-upper": [S("metadata.name", "Bad_Name")],
    "name-empty": [S("metadata.name", "")],
    "name-long": [S("metadata.name", "a" * 300)],
    "name-dots": [S("metadata.name", "a..b")],
    "name-slash": [S("metadata.name", "a/b")],
    "name-dotdot": [S("metadata.name", "..")],
    "label-key-bad": [S("metadata.labels", {"bad key!": "v"})],
    "label-val-bad": [S("metadata.labels", {"k": "bad value!"})],
    "label-val-long": [S("metadata.labels", {"k": "v" * 70})],
    "label-prefix-bad": [S("metadata.labels", {"Bad.Prefix/k": "v"})],
    "annotation-key-bad": [S("metadata.annotations", {"bad key!": "v"})],
    "annotation-huge": [S("metadata.annotations", {"k": "v" * 300000})],
    "finalizer-bad": [S("metadata.finalizers", ["not a finalizer!"])],
    "finalizer-dup": [S("metadata.finalizers", ["example.com/f", "example.com/f"])],
    "finalizer-unqualified": [S("metadata.finalizers", ["plain"])],
    "ownerref-empty": [S("metadata.ownerReferences", [{"apiVersion": "", "kind": "", "name": "", "uid": ""}])],
    "ownerref-ok": [S("metadata.ownerReferences", [{"apiVersion": "v1", "kind": "ConfigMap", "name": "o", "uid": "u1"}])],
    "ownerref-two-controllers": [S("metadata.ownerReferences", [
        {"apiVersion": "v1", "kind": "ConfigMap", "name": "o", "uid": "u1", "controller": True},
        {"apiVersion": "v1", "kind": "ConfigMap", "name": "p", "uid": "u2", "controller": True}])],
    "generatename-bad": [S("metadata.generateName", "Bad_")],
    "generatename-and-name": [S("metadata.generateName", "ok-")],
    "ns-other": [S("metadata.namespace", "other")],
    "ns-bad": [S("metadata.namespace", "Bad_NS")],
    "generation-set": [S("metadata.generation", 5)],
    "managedfields-bad": [S("metadata.managedFields", [{"manager": "", "operation": "Bogus"}])],
    "resourceversion-set": [S("metadata.resourceVersion", "7")],
    "deletion-ts": [S("metadata.deletionTimestamp", "2026-01-01T00:00:00Z")],
}

POOLS = {}
POOLS["Pod"] = {
    "no-containers": [S("spec.containers", [])],
    "container-name-empty": [S("spec.containers.0.name", "")],
    "container-name-bad": [S("spec.containers.0.name", "Bad_Name")],
    "container-name-dup": [S("spec.containers", [{"name": "c", "image": "a"}, {"name": "c", "image": "b"}])],
    "image-empty": [S("spec.containers.0.image", "")],
    "image-bad": [S("spec.containers.0.image", "Bad Image")],
    "image-spaces": [S("spec.containers.0.image", " busybox ")],
    "port-zero": [S("spec.containers.0.ports", [{"containerPort": 0}])],
    "port-high": [S("spec.containers.0.ports", [{"containerPort": 99999}])],
    "port-neg": [S("spec.containers.0.ports", [{"containerPort": -1}])],
    "port-proto-bad": [S("spec.containers.0.ports", [{"containerPort": 80, "protocol": "ICMP"}])],
    "port-name-bad": [S("spec.containers.0.ports", [{"containerPort": 80, "name": "Bad_Name"}])],
    "port-name-dup": [S("spec.containers.0.ports", [{"containerPort": 80, "name": "a"}, {"containerPort": 81, "name": "a"}])],
    "port-hostport-high": [S("spec.containers.0.ports", [{"containerPort": 80, "hostPort": 70000}])],
    "port-dup": [S("spec.containers.0.ports", [{"containerPort": 80, "hostPort": 8080}, {"containerPort": 81, "hostPort": 8080}])],
    "hostnet-hostport-mismatch": [S("spec.hostNetwork", True), S("spec.containers.0.ports", [{"containerPort": 80, "hostPort": 81}])],
    "req-gt-limit": [S("spec.containers.0.resources", {"requests": {"cpu": "2"}, "limits": {"cpu": "1"}})],
    "req-neg": [S("spec.containers.0.resources", {"requests": {"cpu": "-1"}})],
    "req-badqty": [S("spec.containers.0.resources", {"requests": {"cpu": "abc"}})],
    "limit-badname": [S("spec.containers.0.resources", {"limits": {"Bad Name": "1"}})],
    "mem-fractional": [S("spec.containers.0.resources", {"limits": {"memory": "1.5"}})],
    "hugepages-nolimit": [S("spec.containers.0.resources", {"requests": {"hugepages-2Mi": "2Mi"}})],
    "ext-resource-fractional": [S("spec.containers.0.resources", {"limits": {"example.com/foo": "1.5"}})],
    "restart-bad": [S("spec.restartPolicy", "Sometimes")],
    "dns-bad": [S("spec.dnsPolicy", "Nope")],
    "dns-none-nocfg": [S("spec.dnsPolicy", "None")],
    "dns-cfg-ndots": [S("spec.dnsConfig", {"options": [{"name": "ndots", "value": "-1"}]})],
    "tgps-neg": [S("spec.terminationGracePeriodSeconds", -5)],
    "ads-zero": [S("spec.activeDeadlineSeconds", 0)],
    "sa-bad": [S("spec.serviceAccountName", "Bad_SA")],
    "hostname-bad": [S("spec.hostname", "Bad_Host")],
    "subdomain-bad": [S("spec.subdomain", "Bad_Sub")],
    "nodename-bad": [S("spec.nodeName", "Bad_Node")],
    "nodeselector-bad": [S("spec.nodeSelector", {"bad key!": "v"})],
    "priority-bad": [S("spec.priorityClassName", "Bad_PC")],
    "scheduler-empty": [S("spec.schedulerName", "")],
    "preemption-bad": [S("spec.preemptionPolicy", "Maybe")],
    "env-name-bad": [S("spec.containers.0.env", [{"name": "1BAD", "value": "x"}])],
    "env-name-empty": [S("spec.containers.0.env", [{"name": "", "value": "x"}])],
    "env-both": [S("spec.containers.0.env", [{"name": "A", "value": "x", "valueFrom": {"fieldRef": {"fieldPath": "metadata.name"}}}])],
    "env-fieldref-bad": [S("spec.containers.0.env", [{"name": "A", "valueFrom": {"fieldRef": {"fieldPath": "spec.bogus"}}}])],
    "env-secretref-noname": [S("spec.containers.0.env", [{"name": "A", "valueFrom": {"secretKeyRef": {"key": "k"}}}])],
    "envfrom-prefix-bad": [S("spec.containers.0.envFrom", [{"prefix": "1bad", "configMapRef": {"name": "c"}}])],
    "volume-dup": [S("spec.volumes", [{"name": "v", "emptyDir": {}}, {"name": "v", "emptyDir": {}}])],
    "volume-name-bad": [S("spec.volumes", [{"name": "Bad_V", "emptyDir": {}}])],
    "volume-nosource": [S("spec.volumes", [{"name": "v"}])],
    "volume-two-sources": [S("spec.volumes", [{"name": "v", "emptyDir": {}, "hostPath": {"path": "/x"}}])],
    "volume-hostpath-rel": [S("spec.volumes", [{"name": "v", "hostPath": {"path": "x"}}])],
    "volume-hostpath-type": [S("spec.volumes", [{"name": "v", "hostPath": {"path": "/x", "type": "Bogus"}}])],
    "volume-emptydir-medium": [S("spec.volumes", [{"name": "v", "emptyDir": {"medium": "Disk"}}])],
    "volume-emptydir-size-neg": [S("spec.volumes", [{"name": "v", "emptyDir": {"sizeLimit": "-1"}}])],
    "volume-secret-mode": [S("spec.volumes", [{"name": "v", "secret": {"secretName": "s", "defaultMode": 1000}}])],
    "volume-configmap-noname": [S("spec.volumes", [{"name": "v", "configMap": {}}])],
    "volume-pvc-noname": [S("spec.volumes", [{"name": "v", "persistentVolumeClaim": {}}])],
    "volume-nfs-bad": [S("spec.volumes", [{"name": "v", "nfs": {"server": "", "path": "x"}}])],
    "volume-projected-empty": [S("spec.volumes", [{"name": "v", "projected": {"sources": []}}])],
    "mount-missing-volume": [S("spec.containers.0.volumeMounts", [{"name": "nope", "mountPath": "/m"}])],
    "mount-path-empty": [S("spec.volumes", [{"name": "v", "emptyDir": {}}]),
                         S("spec.containers.0.volumeMounts", [{"name": "v", "mountPath": ""}])],
    "mount-path-colon": [S("spec.volumes", [{"name": "v", "emptyDir": {}}]),
                         S("spec.containers.0.volumeMounts", [{"name": "v", "mountPath": "/a:b"}])],
    "mount-dup-path": [S("spec.volumes", [{"name": "v", "emptyDir": {}}]),
                       S("spec.containers.0.volumeMounts", [{"name": "v", "mountPath": "/m"}, {"name": "v", "mountPath": "/m"}])],
    "mount-subpath-abs": [S("spec.volumes", [{"name": "v", "emptyDir": {}}]),
                          S("spec.containers.0.volumeMounts", [{"name": "v", "mountPath": "/m", "subPath": "/abs"}])],
    "mount-subpath-both": [S("spec.volumes", [{"name": "v", "emptyDir": {}}]),
                           S("spec.containers.0.volumeMounts", [{"name": "v", "mountPath": "/m", "subPath": "a", "subPathExpr": "b"}])],
    "probe-noaction": [S("spec.containers.0.livenessProbe", {})],
    "probe-two": [S("spec.containers.0.livenessProbe", {"exec": {"command": ["x"]}, "tcpSocket": {"port": 80}})],
    "probe-port-bad": [S("spec.containers.0.livenessProbe", {"tcpSocket": {"port": 0}})],
    "probe-period-neg": [S("spec.containers.0.livenessProbe", {"exec": {"command": ["x"]}, "periodSeconds": -1})],
    "probe-thresh-zero": [S("spec.containers.0.readinessProbe", {"exec": {"command": ["x"]}, "successThreshold": 2})],
    "probe-startup-thresh": [S("spec.containers.0.startupProbe", {"exec": {"command": ["x"]}, "successThreshold": 2})],
    "probe-httpget-scheme": [S("spec.containers.0.livenessProbe", {"httpGet": {"port": 80, "scheme": "FTP"}})],
    "probe-grpc-port": [S("spec.containers.0.livenessProbe", {"grpc": {"port": 0}})],
    "probe-tgps-neg": [S("spec.containers.0.livenessProbe", {"exec": {"command": ["x"]}, "terminationGracePeriodSeconds": -1})],
    "lifecycle-noaction": [S("spec.containers.0.lifecycle", {"postStart": {}})],
    "lifecycle-sleep-neg": [S("spec.containers.0.lifecycle", {"preStop": {"sleep": {"seconds": -1}}})],
    "secctx-runasuser-neg": [S("spec.securityContext", {"runAsUser": -1})],
    "secctx-fsgroup-neg": [S("spec.securityContext", {"fsGroup": -1})],
    "secctx-sysctl-bad": [S("spec.securityContext", {"sysctls": [{"name": "bad name", "value": "1"}]})],
    "secctx-seccomp-bad": [S("spec.securityContext", {"seccompProfile": {"type": "Localhost"}})],
    "secctx-seccomp-unknown": [S("spec.securityContext", {"seccompProfile": {"type": "Bogus"}})],
    "secctx-selinux-bad": [S("spec.securityContext", {"seLinuxOptions": {"level": "bad"}})],
    "secctx-proc-mount": [S("spec.containers.0.securityContext", {"procMount": "Bogus"})],
    "secctx-privileged-allowesc": [S("spec.containers.0.securityContext", {"privileged": True, "allowPrivilegeEscalation": False})],
    "secctx-caps-bad": [S("spec.containers.0.securityContext", {"capabilities": {"add": ["bad cap"]}})],
    "secctx-runasnonroot-root": [S("spec.containers.0.securityContext", {"runAsNonRoot": True, "runAsUser": 0})],
    "secctx-windows-linux-opts": [S("spec.os", {"name": "windows"}), S("spec.securityContext", {"runAsUser": 1})],
    "os-bad": [S("spec.os", {"name": "plan9"})],
    "hostusers-hostnet": [S("spec.hostUsers", False), S("spec.hostNetwork", True)],
    "sharedpid-hostpid": [S("spec.shareProcessNamespace", True), S("spec.hostPID", True)],
    "toleration-op-bad": [S("spec.tolerations", [{"key": "k", "operator": "Bogus"}])],
    "toleration-exists-value": [S("spec.tolerations", [{"key": "k", "operator": "Exists", "value": "v"}])],
    "toleration-effect-bad": [S("spec.tolerations", [{"key": "k", "operator": "Exists", "effect": "Bogus"}])],
    "toleration-seconds-noexec": [S("spec.tolerations", [{"key": "k", "operator": "Exists", "effect": "NoSchedule", "tolerationSeconds": 5}])],
    "affinity-op-bad": [S("spec.affinity", {"nodeAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": {
        "nodeSelectorTerms": [{"matchExpressions": [{"key": "k", "operator": "Bogus"}]}]}}})],
    "affinity-in-novalues": [S("spec.affinity", {"nodeAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": {
        "nodeSelectorTerms": [{"matchExpressions": [{"key": "k", "operator": "In"}]}]}}})],
    "affinity-terms-empty": [S("spec.affinity", {"nodeAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": {
        "nodeSelectorTerms": []}}})],
    "podaffinity-notopology": [S("spec.affinity", {"podAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": [
        {"labelSelector": SEL, "topologyKey": ""}]}})],
    "podaffinity-weight": [S("spec.affinity", {"podAntiAffinity": {"preferredDuringSchedulingIgnoredDuringExecution": [
        {"weight": 0, "podAffinityTerm": {"labelSelector": SEL, "topologyKey": "k"}}]}})],
    "spread-maxskew": [S("spec.topologySpreadConstraints", [{"maxSkew": 0, "topologyKey": "k", "whenUnsatisfiable": "DoNotSchedule"}])],
    "spread-when-bad": [S("spec.topologySpreadConstraints", [{"maxSkew": 1, "topologyKey": "k", "whenUnsatisfiable": "Bogus"}])],
    "spread-dup": [S("spec.topologySpreadConstraints", [
        {"maxSkew": 1, "topologyKey": "k", "whenUnsatisfiable": "DoNotSchedule"},
        {"maxSkew": 1, "topologyKey": "k", "whenUnsatisfiable": "DoNotSchedule"}])],
    "hostaliases-bad": [S("spec.hostAliases", [{"ip": "not-an-ip", "hostnames": ["h"]}])],
    "hostaliases-nohost": [S("spec.hostAliases", [{"ip": "1.2.3.4"}])],
    "imagepullsecret-empty": [S("spec.imagePullSecrets", [{"name": ""}])],
    "readinessgate-bad": [S("spec.readinessGates", [{"conditionType": "bad type!"}])],
    "overhead-neg": [S("spec.overhead", {"cpu": "-1"})],
    "init-name-dup-main": [S("spec.initContainers", [{"name": "c", "image": "i"}])],
    "init-restartpolicy-bad": [S("spec.initContainers", [{"name": "i", "image": "i", "restartPolicy": "Never"}])],
    "init-sidecar-probe": [S("spec.initContainers", [{"name": "i", "image": "i", "restartPolicy": "Always",
                                                      "livenessProbe": {"exec": {"command": ["x"]}}}])],
    "init-nonsidecar-probe": [S("spec.initContainers", [{"name": "i", "image": "i", "livenessProbe": {"exec": {"command": ["x"]}}}])],
    "ephemeral-in-create": [S("spec.ephemeralContainers", [{"name": "e", "image": "i"}])],
    "pod-resources-lt-containers": [S("spec.resources", {"limits": {"cpu": "1"}}),
                                    S("spec.containers.0.resources", {"limits": {"cpu": "2"}})],
    "pod-resources-bad": [S("spec.resources", {"requests": {"cpu": "2"}, "limits": {"cpu": "1"}})],
    "resource-claims-dup": [S("spec.resourceClaims", [{"name": "r", "resourceClaimName": "a"}, {"name": "r", "resourceClaimName": "b"}])],
    "resource-claims-both": [S("spec.resourceClaims", [{"name": "r", "resourceClaimName": "a", "resourceClaimTemplateName": "b"}])],
    "status-phase-set": [S("status.phase", "Running")],
    "qos-guaranteed": [S("spec.containers.0.resources", {"requests": {"cpu": "1", "memory": "1Gi"}, "limits": {"cpu": "1", "memory": "1Gi"}})],
    "automount-bad-type": [S("spec.automountServiceAccountToken", None)],
    "termination-msg-policy": [S("spec.containers.0.terminationMessagePolicy", "Bogus")],
    "termination-msg-path-rel": [S("spec.containers.0.terminationMessagePath", "rel")],
    "pull-policy-bad": [S("spec.containers.0.imagePullPolicy", "Sometimes")],
    "resize-policy-bad": [S("spec.containers.0.resizePolicy", [{"resourceName": "cpu", "restartPolicy": "Bogus"}])],
    "resize-policy-resource": [S("spec.containers.0.resizePolicy", [{"resourceName": "disk", "restartPolicy": "NotRequired"}])],
    "stdin-once": [S("spec.containers.0.stdinOnce", True)],
    "tty-no-stdin": [S("spec.containers.0.tty", True)],
    "workingdir-rel": [S("spec.containers.0.workingDir", "rel")],
    "command-empty-str": [S("spec.containers.0.command", [""])],
    "volumedevice-nopvc": [S("spec.containers.0.volumeDevices", [{"name": "nope", "devicePath": "/d"}])],
    "enableservicelinks-null": [S("spec.enableServiceLinks", None)],
    "setHostnameAsFQDN-long": [S("spec.setHostnameAsFQDN", True), S("spec.hostname", "h" * 60)],
}
POOLS["ConfigMap"] = {
    "data-key-bad": [S("data", {"bad key!": "v"})],
    "data-key-dotdot": [S("data", {"..": "v"})],
    "data-key-empty": [S("data", {"": "v"})],
    "binarydata-dup": [S("binaryData", {"k": "dg=="})],
    "immutable-true": [S("immutable", True)],
    "data-huge": [S("data", {"k": "v" * (1024 * 1024 + 10)})],
    "data-key-long": [S("data", {"k" * 300: "v"})],
}
POOLS["Secret"] = {
    "type-tls-missing": [S("type", "kubernetes.io/tls")],
    "type-basic-missing": [S("type", "kubernetes.io/basic-auth")],
    "type-ssh-missing": [S("type", "kubernetes.io/ssh-auth")],
    "type-dockercfg-missing": [S("type", "kubernetes.io/dockercfg")],
    "type-dockerjson-bad": [S("type", "kubernetes.io/dockerconfigjson"), S("data", {".dockerconfigjson": "e30="})],
    "type-sa-noannotation": [S("type", "kubernetes.io/service-account-token")],
    "type-bootstrap-bad": [S("type", "bootstrap.kubernetes.io/token"), S("data", {"token-id": "YQ=="})],
    "type-empty": [S("type", "")],
    "data-key-bad": [S("data", {"bad key!": "dg=="})],
    "stringdata-key-bad": [S("stringData", {"bad key!": "v"})],
    "type-unqualified": [S("type", "custom")],
}
POOLS["ServiceAccount"] = {
    "secret-dup": [S("secrets", [{"name": "a"}, {"name": "a"}])],
    "imagepullsecret-empty": [S("imagePullSecrets", [{"name": ""}])],
    "automount-null": [S("automountServiceAccountToken", None)],
}
POOLS["Namespace"] = {
    "finalizer-bad": [S("spec.finalizers", ["bad finalizer!"])],
    "name-dots": [S("metadata.name", "a.b")],
    "name-default-uppercase": [S("metadata.name", "Default")],
    "name-longer-63": [S("metadata.name", "a" * 64)],
    "namespace-set": [S("metadata.namespace", "x")],
}
POOLS["Node"] = {
    "taint-key-bad": [S("spec.taints", [{"key": "bad key!", "effect": "NoSchedule"}])],
    "taint-effect-bad": [S("spec.taints", [{"key": "k", "effect": "Bogus"}])],
    "taint-dup": [S("spec.taints", [{"key": "k", "effect": "NoSchedule"}, {"key": "k", "effect": "NoSchedule"}])],
    "podcidr-bad": [S("spec.podCIDR", "not-a-cidr")],
    "podcidrs-dup": [S("spec.podCIDRs", ["10.0.0.0/24", "10.0.1.0/24"])],
    "podcidrs-v4v4": [S("spec.podCIDR", "10.0.0.0/24"), S("spec.podCIDRs", ["10.0.0.0/24", "10.0.1.0/24"])],
    "providerid-bad": [S("spec.providerID", " ")],
    "config-source-two": [S("spec.configSource", {"configMap": {"name": "c", "namespace": "n", "kubeletConfigKey": "k"}})],
    "capacity-neg": [S("status.capacity", {"cpu": "-1"})],
    "name-upper": [S("metadata.name", "Node_A")],
}
POOLS["PersistentVolume"] = {
    "no-capacity": [D("spec.capacity")],
    "capacity-zero": [S("spec.capacity", {"storage": "0"})],
    "capacity-bad-key": [S("spec.capacity", {"cpu": "1"})],
    "no-source": [D("spec.hostPath")],
    "two-sources": [S("spec.nfs", {"server": "s", "path": "/p"})],
    "access-modes-none": [S("spec.accessModes", [])],
    "access-modes-bad": [S("spec.accessModes", ["Bogus"])],
    "access-modes-dup": [S("spec.accessModes", ["ReadWriteOnce", "ReadWriteOnce"])],
    "reclaim-bad": [S("spec.persistentVolumeReclaimPolicy", "Keep")],
    "volumemode-bad": [S("spec.volumeMode", "Bogus")],
    "mountoptions-bad": [S("spec.mountOptions", [""])],
    "node-affinity-empty": [S("spec.nodeAffinity", {"required": {"nodeSelectorTerms": []}})],
    "storageclass-bad": [S("spec.storageClassName", "Bad_SC")],
    "claimref-ns": [S("spec.claimRef", {"name": "c"})],
    "hostpath-rel": [S("spec.hostPath.path", "rel")],
    "hostpath-dotdot": [S("spec.hostPath.path", "/a/../b")],
    "csi-noname": [D("spec.hostPath"), S("spec.csi", {"driver": "", "volumeHandle": ""})],
    "local-nopath": [D("spec.hostPath"), S("spec.local", {"path": ""})],
    "local-no-affinity": [D("spec.hostPath"), S("spec.local", {"path": "/x"})],
    "namespace-set": [S("metadata.namespace", "x")],
}
POOLS["PersistentVolumeClaim"] = {
    "no-resources": [D("spec.resources")],
    "storage-zero": [S("spec.resources.requests.storage", "0")],
    "storage-bad": [S("spec.resources.requests.storage", "abc")],
    "limits-lt-requests": [S("spec.resources.limits", {"storage": "100Mi"})],
    "no-access-modes": [S("spec.accessModes", [])],
    "access-bad": [S("spec.accessModes", ["Bogus"])],
    "volumemode-bad": [S("spec.volumeMode", "Bogus")],
    "storageclass-empty": [S("spec.storageClassName", "")],
    "storageclass-bad": [S("spec.storageClassName", "Bad_SC")],
    "datasource-nokind": [S("spec.dataSource", {"name": "n"})],
    "datasourceref-ns-nogate": [S("spec.dataSourceRef", {"kind": "K", "name": "n", "namespace": "other"})],
    "selector-bad": [S("spec.selector", {"matchExpressions": [{"key": "k", "operator": "Bogus"}]})],
    "volumename-bad": [S("spec.volumeName", "Bad_Vol")],
    "vac-bad": [S("spec.volumeAttributesClassName", "Bad_VAC")],
    "status-phase": [S("status.phase", "Bound")],
}
POOLS["ReplicationController"] = {
    "replicas-neg": [S("spec.replicas", -1)],
    "selector-empty": [S("spec.selector", {})],
    "selector-mismatch": [S("spec.selector", {"x": "y"})],
    "no-template": [D("spec.template")],
    "restart-bad": [S("spec.template.spec.restartPolicy", "Never")],
    "minready-neg": [S("spec.minReadySeconds", -1)],
    "selector-key-bad": [S("spec.selector", {"bad key!": "v"}), S("spec.template.metadata.labels", {"bad key!": "v"})],
}
POOLS["LimitRange"] = {
    "type-bad": [S("spec.limits.0.type", "Bogus")],
    "min-gt-max": [S("spec.limits.0.min.cpu", "3")],
    "default-gt-max": [S("spec.limits.0.default", {"cpu": "5"})],
    "defaultrequest-gt-default": [S("spec.limits.0.default", {"cpu": "1"}), S("spec.limits.0.defaultRequest", {"cpu": "2"})],
    "ratio-lt-1": [S("spec.limits.0.maxLimitRequestRatio", {"cpu": "0.5"})],
    "pod-with-default": [S("spec.limits.0.type", "Pod"), S("spec.limits.0.default", {"cpu": "1"})],
    "pvc-badresource": [S("spec.limits.0.type", "PersistentVolumeClaim"), S("spec.limits.0.max", {"cpu": "1"})],
    "resource-name-bad": [S("spec.limits.0.max", {"Bad Name": "1"})],
    "dup-type": [S("spec.limits", [{"type": "Container"}, {"type": "Container"}])],
}
POOLS["ResourceQuota"] = {
    "hard-neg": [S("spec.hard", {"pods": "-1"})],
    "hard-badname": [S("spec.hard", {"Bad Name": "1"})],
    "scope-bad": [S("spec.scopes", ["Bogus"])],
    "scope-conflict": [S("spec.scopes", ["Terminating", "NotTerminating"])],
    "scope-selector-bad-op": [S("spec.scopeSelector", {"matchExpressions": [{"scopeName": "PriorityClass", "operator": "Bogus"}]})],
    "scope-selector-exists-values": [S("spec.scopeSelector", {"matchExpressions": [
        {"scopeName": "PriorityClass", "operator": "Exists", "values": ["a"]}]})],
    "scope-selector-in-novalues": [S("spec.scopeSelector", {"matchExpressions": [{"scopeName": "PriorityClass", "operator": "In"}]})],
    "hard-fractional-count": [S("spec.hard", {"pods": "1.5"})],
}
POOLS["Endpoints"] = {
    "ip-bad": [S("subsets.0.addresses.0.ip", "999.1.1.1")],
    "ip-loopback": [S("subsets.0.addresses.0.ip", "127.0.0.1")],
    "ip-linklocal": [S("subsets.0.addresses.0.ip", "169.254.1.1")],
    "ip-unspecified": [S("subsets.0.addresses.0.ip", "0.0.0.0")],
    "port-zero": [S("subsets.0.ports.0.port", 0)],
    "port-high": [S("subsets.0.ports.0.port", 70000)],
    "port-negative": [S("subsets.0.ports.0.port", -1)],
    "port-name-bad": [S("subsets.0.ports.0.name", "Bad_Name")],
    "port-multi-noname": [S("subsets.0.ports", [{"port": 80}, {"port": 81}])],
    "port-proto-bad": [S("subsets.0.ports.0.protocol", "ICMP")],
    "no-addresses": [S("subsets.0.addresses", [])],
    "hostname-bad": [S("subsets.0.addresses.0.hostname", "Bad_H")],
    "nodename-bad": [S("subsets.0.addresses.0.nodeName", "Bad_N")],
    "name-upper": [S("metadata.name", "Bad_Name")],
}
WL = lambda: {  # workload pool shared by Deployment/RS/StatefulSet/DaemonSet
    "selector-empty": [S("spec.selector", {})],
    "selector-missing": [D("spec.selector")],
    "selector-nomatch": [S("spec.selector", {"matchLabels": {"x": "y"}})],
    "selector-op-bad": [S("spec.selector", {"matchExpressions": [{"key": "a", "operator": "Bogus", "values": ["b"]}]})],
    "selector-in-novalues": [S("spec.selector", {"matchExpressions": [{"key": "a", "operator": "In"}]})],
    "selector-exists-values": [S("spec.selector", {"matchExpressions": [{"key": "a", "operator": "Exists", "values": ["b"]}]})],
    "selector-key-bad": [S("spec.selector", {"matchLabels": {"bad key!": "v"}})],
    "template-restart-never": [S("spec.template.spec.restartPolicy", "Never")],
    "template-restart-onfailure": [S("spec.template.spec.restartPolicy", "OnFailure")],
    "template-no-containers": [S("spec.template.spec.containers", [])],
    "template-container-image-empty": [S("spec.template.spec.containers.0.image", "")],
    "template-labels-nomatch": [S("spec.template.metadata.labels", {"x": "y"})],
    "template-labels-empty": [S("spec.template.metadata.labels", {})],
    "template-name-set": [S("spec.template.metadata.name", "n")],
    "template-ns-set": [S("spec.template.metadata.namespace", "n")],
    "template-ephemeral": [S("spec.template.spec.ephemeralContainers", [{"name": "e", "image": "i"}])],
    "template-nodename": [S("spec.template.spec.nodeName", "n")],
    "template-volume-dup": [S("spec.template.spec.volumes", [{"name": "v", "emptyDir": {}}, {"name": "v", "emptyDir": {}}])],
    "template-port-bad": [S("spec.template.spec.containers.0.ports", [{"containerPort": 0}])],
    "template-hostnet-ports": [S("spec.template.spec.hostNetwork", True), S("spec.template.spec.containers.0.ports", [{"containerPort": 80, "hostPort": 81}])],
    "minready-neg": [S("spec.minReadySeconds", -1)],
    "replicas-neg": [S("spec.replicas", -1)],
}
POOLS["Deployment"] = {**WL(),
    "history-neg": [S("spec.revisionHistoryLimit", -1)],
    "progress-lt-minready": [S("spec.progressDeadlineSeconds", 5), S("spec.minReadySeconds", 10)],
    "progress-zero": [S("spec.progressDeadlineSeconds", 0)],
    "strategy-bad": [S("spec.strategy.type", "Bogus")],
    "strategy-recreate-rolling": [S("spec.strategy", {"type": "Recreate", "rollingUpdate": {"maxSurge": 1}})],
    "maxsurge-zero-unavail-zero": [S("spec.strategy", {"type": "RollingUpdate", "rollingUpdate": {"maxSurge": 0, "maxUnavailable": 0}})],
    "maxsurge-neg": [S("spec.strategy", {"type": "RollingUpdate", "rollingUpdate": {"maxSurge": -1}})],
    "maxsurge-pct-bad": [S("spec.strategy", {"type": "RollingUpdate", "rollingUpdate": {"maxSurge": "101%"}})],
    "maxsurge-str-bad": [S("spec.strategy", {"type": "RollingUpdate", "rollingUpdate": {"maxSurge": "abc"}})],
    "maxunavail-gt-100": [S("spec.strategy", {"type": "RollingUpdate", "rollingUpdate": {"maxUnavailable": "101%"}})],
    "paused": [S("spec.paused", True)],
}
POOLS["ReplicaSet"] = WL()
POOLS["StatefulSet"] = {**WL(),
    "servicename-empty": [S("spec.serviceName", "")],
    "servicename-bad": [S("spec.serviceName", "Bad_S")],
    "podmgmt-bad": [S("spec.podManagementPolicy", "Bogus")],
    "update-strategy-bad": [S("spec.updateStrategy.type", "Bogus")],
    "ondelete-rolling": [S("spec.updateStrategy", {"type": "OnDelete", "rollingUpdate": {"partition": 1}})],
    "partition-neg": [S("spec.updateStrategy", {"type": "RollingUpdate", "rollingUpdate": {"partition": -1}})],
    "maxunavail-zero": [S("spec.updateStrategy", {"type": "RollingUpdate", "rollingUpdate": {"maxUnavailable": 0}})],
    "retention-bad": [S("spec.persistentVolumeClaimRetentionPolicy", {"whenDeleted": "Bogus"})],
    "vct-bad": [S("spec.volumeClaimTemplates", [{"metadata": {"name": "d"}, "spec": {}}])],
    "vct-dup": [S("spec.volumeClaimTemplates", [
        {"metadata": {"name": "d"}, "spec": {"accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": "1Gi"}}}},
        {"metadata": {"name": "d"}, "spec": {"accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": "1Gi"}}}}])],
    "ordinals-neg": [S("spec.ordinals", {"start": -1})],
    "template-restart-never": [S("spec.template.spec.restartPolicy", "Never")],
}
POOLS["DaemonSet"] = {**WL(),
    "update-strategy-bad": [S("spec.updateStrategy.type", "Bogus")],
    "maxunavail-zero-surge-zero": [S("spec.updateStrategy", {"type": "RollingUpdate", "rollingUpdate": {"maxUnavailable": 0, "maxSurge": 0}})],
    "maxsurge-and-unavail": [S("spec.updateStrategy", {"type": "RollingUpdate", "rollingUpdate": {"maxUnavailable": 1, "maxSurge": 1}})],
    "ondelete-rolling": [S("spec.updateStrategy", {"type": "OnDelete", "rollingUpdate": {"maxUnavailable": 1}})],
    "history-neg": [S("spec.revisionHistoryLimit", -1)],
    "template-restart-never": [S("spec.template.spec.restartPolicy", "Never")],
}
for _k in ("ReplicaSet",):
    POOLS[_k].pop("replicas-neg", None)
POOLS["DaemonSet"].pop("replicas-neg", None)
JT = "spec.template.spec."
POOLS["Job"] = {
    "restart-always": [S(JT + "restartPolicy", "Always")],
    "restart-missing": [D(JT + "restartPolicy")],
    "parallelism-neg": [S("spec.parallelism", -1)],
    "completions-neg": [S("spec.completions", -1)],
    "backoff-neg": [S("spec.backoffLimit", -1)],
    "ads-zero": [S("spec.activeDeadlineSeconds", 0)],
    "ttl-neg": [S("spec.ttlSecondsAfterFinished", -1)],
    "indexed-no-completions": [S("spec.completionMode", "Indexed")],
    "indexed-completions-huge": [S("spec.completionMode", "Indexed"), S("spec.completions", 1000000)],
    "mode-bad": [S("spec.completionMode", "Bogus")],
    "manual-selector": [S("spec.manualSelector", True)],
    "manual-selector-set": [S("spec.manualSelector", True), S("spec.selector", {"matchLabels": {"a": "b"}})],
    "selector-set-no-manual": [S("spec.selector", {"matchLabels": {"x": "y"}})],
    "suspend-true": [S("spec.suspend", True)],
    "podfailurepolicy-never-ok": [S("spec.podFailurePolicy", {"rules": [{"action": "Ignore", "onPodConditions": [{"type": "DisruptionTarget", "status": "True"}]}]})],
    "podfailurepolicy-restart-onfailure": [S("spec.podFailurePolicy", {"rules": [{"action": "Ignore", "onPodConditions": [{"type": "DisruptionTarget", "status": "True"}]}]}),
                                           S(JT + "restartPolicy", "OnFailure")],
    "podfailurepolicy-no-rules": [S("spec.podFailurePolicy", {"rules": []})],
    "podfailurepolicy-action-bad": [S("spec.podFailurePolicy", {"rules": [{"action": "Bogus", "onExitCodes": {"operator": "In", "values": [1]}}]})],
    "podfailurepolicy-both": [S("spec.podFailurePolicy", {"rules": [{"action": "Ignore", "onExitCodes": {"operator": "In", "values": [1]},
                                                                      "onPodConditions": [{"type": "X", "status": "True"}]}]})],
    "podfailurepolicy-exitcode-zero": [S("spec.podFailurePolicy", {"rules": [{"action": "Ignore", "onExitCodes": {"operator": "In", "values": [0]}}]})],
    "podfailurepolicy-values-dup": [S("spec.podFailurePolicy", {"rules": [{"action": "Ignore", "onExitCodes": {"operator": "In", "values": [1, 1]}}]})],
    "podfailurepolicy-container-bad": [S("spec.podFailurePolicy", {"rules": [{"action": "Ignore", "onExitCodes": {"containerName": "nope", "operator": "In", "values": [1]}}]})],
    "successpolicy-no-indexed": [S("spec.successPolicy", {"rules": [{"succeededCount": 1}]})],
    "successpolicy-empty-rule": [S("spec.completionMode", "Indexed"), S("spec.completions", 3), S("spec.successPolicy", {"rules": [{}]})],
    "successpolicy-count-gt": [S("spec.completionMode", "Indexed"), S("spec.completions", 3), S("spec.successPolicy", {"rules": [{"succeededCount": 5}]})],
    "successpolicy-indexes-bad": [S("spec.completionMode", "Indexed"), S("spec.completions", 3), S("spec.successPolicy", {"rules": [{"succeededIndexes": "a-b"}]})],
    "backoff-per-index-nonindexed": [S("spec.backoffLimitPerIndex", 1)],
    "backoff-per-index-neg": [S("spec.completionMode", "Indexed"), S("spec.completions", 3), S("spec.backoffLimitPerIndex", -1)],
    "max-failed-indexes-noper": [S("spec.completionMode", "Indexed"), S("spec.completions", 3), S("spec.maxFailedIndexes", 1)],
    "replacement-policy-bad": [S("spec.podReplacementPolicy", "Bogus")],
    "replacement-policy-failed-pfp": [S("spec.podReplacementPolicy", "TerminatingOrFailed"),
                                      S("spec.podFailurePolicy", {"rules": [{"action": "Ignore", "onPodConditions": [{"type": "X", "status": "True"}]}]})],
    "managed-by-bad": [S("spec.managedBy", "Bad Controller")],
    "template-labels-empty": [S("spec.template.metadata.labels", {})],
    "template-no-containers": [S(JT + "containers", [])],
    "template-name-set": [S("spec.template.metadata.name", "n")],
    "ttl-and-no-restart": [S(JT + "restartPolicy", "Always"), S("spec.ttlSecondsAfterFinished", 5)],
}
POOLS["CronJob"] = {
    "schedule-empty": [S("spec.schedule", "")],
    "schedule-bad": [S("spec.schedule", "not cron")],
    "schedule-tz-inline": [S("spec.schedule", "TZ=UTC * * * * *")],
    "schedule-cron-tz-inline": [S("spec.schedule", "CRON_TZ=UTC * * * * *")],
    "schedule-tz-bad": [S("spec.schedule", "TZ=Nope/Nope * * * * *")],
    "schedule-descriptor": [S("spec.schedule", "@hourly")],
    "schedule-6-fields": [S("spec.schedule", "0 * * * * *")],
    "timezone-bad": [S("spec.timeZone", "Nope/Nope")],
    "timezone-local": [S("spec.timeZone", "Local")],
    "timezone-empty": [S("spec.timeZone", "")],
    "timezone-ok": [S("spec.timeZone", "Europe/Amsterdam")],
    "timezone-and-inline": [S("spec.timeZone", "UTC"), S("spec.schedule", "TZ=UTC * * * * *")],
    "deadline-neg": [S("spec.startingDeadlineSeconds", -1)],
    "concurrency-bad": [S("spec.concurrencyPolicy", "Bogus")],
    "success-history-neg": [S("spec.successfulJobsHistoryLimit", -1)],
    "failed-history-neg": [S("spec.failedJobsHistoryLimit", -1)],
    "suspend": [S("spec.suspend", True)],
    "jt-restart-always": [S("spec.jobTemplate.spec.template.spec.restartPolicy", "Always")],
    "jt-parallelism-neg": [S("spec.jobTemplate.spec.parallelism", -1)],
    "jt-selector-set": [S("spec.jobTemplate.spec.selector", {"matchLabels": {"a": "b"}})],
    "jt-manual-selector": [S("spec.jobTemplate.spec.manualSelector", True)],
    "jt-no-containers": [S("spec.jobTemplate.spec.template.spec.containers", [])],
    "jt-labels-bad": [S("spec.jobTemplate.metadata.labels", {"bad key!": "v"})],
    "name-longer-52": [S("metadata.name", "a" * 53)],
    "name-52": [S("metadata.name", "a" * 52)],
    "jt-indexed-noncompletions": [S("spec.jobTemplate.spec.completionMode", "Indexed")],
}
POOLS["HorizontalPodAutoscaler"] = {
    "max-zero": [S("spec.maxReplicas", 0)],
    "min-zero": [S("spec.minReplicas", 0)],
    "min-gt-max": [S("spec.minReplicas", 5)],
    "target-nokind": [S("spec.scaleTargetRef.kind", "")],
    "target-noname": [S("spec.scaleTargetRef.name", "")],
    "target-name-bad": [S("spec.scaleTargetRef.name", "Bad Name!")],
    "metric-type-bad": [S("spec.metrics", [{"type": "Bogus"}])],
    "metric-resource-nocfg": [S("spec.metrics", [{"type": "Resource"}])],
    "metric-resource-target-bad": [S("spec.metrics", [{"type": "Resource", "resource": {"name": "cpu", "target": {"type": "Bogus"}}}])],
    "metric-util-and-value": [S("spec.metrics", [{"type": "Resource", "resource": {"name": "cpu", "target": {"type": "Utilization", "averageUtilization": 50, "value": "1"}}}])],
    "metric-util-zero": [S("spec.metrics", [{"type": "Resource", "resource": {"name": "cpu", "target": {"type": "Utilization", "averageUtilization": 0}}}])],
    "metric-pods-noselector": [S("spec.metrics", [{"type": "Pods", "pods": {"metric": {"name": ""}, "target": {"type": "AverageValue", "averageValue": "1"}}}])],
    "metric-external-both": [S("spec.metrics", [{"type": "External", "external": {"metric": {"name": "m"}, "target": {"type": "Value", "value": "1"}}, "object": {}}])],
    "behavior-window-neg": [S("spec.behavior", {"scaleUp": {"stabilizationWindowSeconds": -1}})],
    "behavior-window-big": [S("spec.behavior", {"scaleDown": {"stabilizationWindowSeconds": 4000}})],
    "behavior-policy-empty": [S("spec.behavior", {"scaleUp": {"policies": []}})],
    "behavior-policy-type-bad": [S("spec.behavior", {"scaleUp": {"policies": [{"type": "Bogus", "value": 1, "periodSeconds": 1}]}})],
    "behavior-policy-value-zero": [S("spec.behavior", {"scaleUp": {"policies": [{"type": "Pods", "value": 0, "periodSeconds": 1}]}})],
    "behavior-policy-period-big": [S("spec.behavior", {"scaleUp": {"policies": [{"type": "Pods", "value": 1, "periodSeconds": 4000}]}})],
    "behavior-select-bad": [S("spec.behavior", {"scaleUp": {"selectPolicy": "Bogus", "policies": [{"type": "Pods", "value": 1, "periodSeconds": 1}]}})],
    "behavior-tolerance-neg": [S("spec.behavior", {"scaleUp": {"tolerance": "-1"}})],
}
POOLS["Ingress"] = {
    "no-backend-no-rules": [D("spec.defaultBackend")],
    "backend-both": [S("spec.defaultBackend", {"service": {"name": "s", "port": {"number": 80}}, "resource": {"kind": "K", "name": "n"}})],
    "backend-neither": [S("spec.defaultBackend", {})],
    "backend-port-both": [S("spec.defaultBackend.service.port", {"number": 80, "name": "http"})],
    "backend-port-neither": [S("spec.defaultBackend.service.port", {})],
    "backend-port-zero": [S("spec.defaultBackend.service.port", {"number": 0})],
    "backend-port-name-bad": [S("spec.defaultBackend.service.port", {"name": "Bad_Name"})],
    "backend-service-name-bad": [S("spec.defaultBackend.service.name", "Bad_S")],
    "rule-host-bad": [S("spec.rules", [{"host": "Bad_Host", "http": {"paths": [{"path": "/", "pathType": "Prefix", "backend": {"service": {"name": "s", "port": {"number": 80}}}}]}}])],
    "rule-host-ip": [S("spec.rules", [{"host": "1.2.3.4", "http": {"paths": [{"path": "/", "pathType": "Prefix", "backend": {"service": {"name": "s", "port": {"number": 80}}}}]}}])],
    "rule-host-wildcard": [S("spec.rules", [{"host": "*.example.com", "http": {"paths": [{"path": "/", "pathType": "Prefix", "backend": {"service": {"name": "s", "port": {"number": 80}}}}]}}])],
    "rule-host-wildcard-bad": [S("spec.rules", [{"host": "*.*.com", "http": {"paths": [{"path": "/", "pathType": "Prefix", "backend": {"service": {"name": "s", "port": {"number": 80}}}}]}}])],
    "rule-no-paths": [S("spec.rules", [{"host": "a.com", "http": {"paths": []}}])],
    "path-no-type": [S("spec.rules", [{"http": {"paths": [{"path": "/", "backend": {"service": {"name": "s", "port": {"number": 80}}}}]}}])],
    "path-type-bad": [S("spec.rules", [{"http": {"paths": [{"path": "/", "pathType": "Bogus", "backend": {"service": {"name": "s", "port": {"number": 80}}}}]}}])],
    "path-exact-norelative": [S("spec.rules", [{"http": {"paths": [{"path": "x", "pathType": "Exact", "backend": {"service": {"name": "s", "port": {"number": 80}}}}]}}])],
    "path-prefix-dotdot": [S("spec.rules", [{"http": {"paths": [{"path": "/a/../b", "pathType": "Prefix", "backend": {"service": {"name": "s", "port": {"number": 80}}}}]}}])],
    "path-impl-specific-empty": [S("spec.rules", [{"http": {"paths": [{"path": "", "pathType": "ImplementationSpecific", "backend": {"service": {"name": "s", "port": {"number": 80}}}}]}}])],
    "path-regex-bad": [S("spec.rules", [{"http": {"paths": [{"path": "/(", "pathType": "ImplementationSpecific", "backend": {"service": {"name": "s", "port": {"number": 80}}}}]}}])],
    "tls-host-bad": [S("spec.tls", [{"hosts": ["Bad_Host"]}])],
    "tls-secret-bad": [S("spec.tls", [{"secretName": "Bad_S"}])],
    "class-bad": [S("spec.ingressClassName", "Bad_C")],
    "class-and-annotation": [S("spec.ingressClassName", "c"), S("metadata.annotations", {"kubernetes.io/ingress.class": "x"})],
}
POOLS["NetworkPolicy"] = {
    "podselector-op-bad": [S("spec.podSelector", {"matchExpressions": [{"key": "k", "operator": "Bogus"}]})],
    "policytype-bad": [S("spec.policyTypes", ["Bogus"])],
    "policytype-dup": [S("spec.policyTypes", ["Ingress", "Ingress"])],
    "policytype-empty": [S("spec.policyTypes", [])],
    "ingress-port-bad": [S("spec.ingress", [{"ports": [{"port": 0}]}])],
    "ingress-port-proto": [S("spec.ingress", [{"ports": [{"port": 80, "protocol": "ICMP"}]}])],
    "ingress-endport-lt": [S("spec.ingress", [{"ports": [{"port": 80, "endPort": 70}]}])],
    "ingress-endport-noport": [S("spec.ingress", [{"ports": [{"endPort": 70}]}])],
    "ingress-endport-named": [S("spec.ingress", [{"ports": [{"port": "http", "endPort": 90}]}])],
    "ingress-from-empty": [S("spec.ingress", [{"from": [{}]}])],
    "ingress-from-ipblock-and-selector": [S("spec.ingress", [{"from": [{"ipBlock": {"cidr": "10.0.0.0/8"}, "podSelector": {}}]}])],
    "ipblock-cidr-bad": [S("spec.ingress", [{"from": [{"ipBlock": {"cidr": "bad"}}]}])],
    "ipblock-except-outside": [S("spec.ingress", [{"from": [{"ipBlock": {"cidr": "10.0.0.0/8", "except": ["11.0.0.0/8"]}}]}])],
    "ipblock-except-same": [S("spec.ingress", [{"from": [{"ipBlock": {"cidr": "10.0.0.0/8", "except": ["10.0.0.0/8"]}}]}])],
    "ipblock-v4-except-v6": [S("spec.ingress", [{"from": [{"ipBlock": {"cidr": "10.0.0.0/8", "except": ["fd00::/8"]}}]}])],
    "ipblock-noncanonical": [S("spec.ingress", [{"from": [{"ipBlock": {"cidr": "10.1.2.3/8"}}]}])],
    "egress-to-bad-selector": [S("spec.egress", [{"to": [{"namespaceSelector": {"matchLabels": {"bad key!": "v"}}}]}])],
}
POOLS["PodDisruptionBudget"] = {
    "both": [S("spec.maxUnavailable", 1)],
    "neither": [D("spec.minAvailable")],
    "min-neg": [S("spec.minAvailable", -1)],
    "min-pct-bad": [S("spec.minAvailable", "101%")],
    "min-str-bad": [S("spec.minAvailable", "abc")],
    "max-pct": [D("spec.minAvailable"), S("spec.maxUnavailable", "50%")],
    "max-neg": [D("spec.minAvailable"), S("spec.maxUnavailable", -1)],
    "selector-op-bad": [S("spec.selector", {"matchExpressions": [{"key": "k", "operator": "Bogus"}]})],
    "selector-empty": [S("spec.selector", {})],
    "selector-missing": [D("spec.selector")],
    "policy-bad": [S("spec.unhealthyPodEvictionPolicy", "Bogus")],
}
POOLS["StorageClass"] = {
    "provisioner-empty": [S("provisioner", "")],
    "provisioner-bad": [S("provisioner", "Bad Name!")],
    "reclaim-bad": [S("reclaimPolicy", "Bogus")],
    "binding-bad": [S("volumeBindingMode", "Bogus")],
    "mountoptions-empty": [S("mountOptions", [""])],
    "allowed-topologies-empty": [S("allowedTopologies", [{"matchLabelExpressions": []}])],
    "allowed-topologies-key-bad": [S("allowedTopologies", [{"matchLabelExpressions": [{"key": "bad key!", "values": ["v"]}]}])],
    "params-huge": [S("parameters", {"k": "v" * 300000})],
    "params-empty-key": [S("parameters", {"": "v"})],
    "namespace-set": [S("metadata.namespace", "x")],
}
POOLS["EndpointSlice"] = {
    "addresstype-bad": [S("addressType", "Bogus")],
    "addresstype-fqdn-ip": [S("addressType", "FQDN")],
    "address-v6-in-v4": [S("endpoints.0.addresses", ["fd00::1"])],
    "address-bad": [S("endpoints.0.addresses", ["bad"])],
    "address-loopback": [S("endpoints.0.addresses", ["127.0.0.1"])],
    "address-dup": [S("endpoints.0.addresses", ["1.2.3.4", "1.2.3.4"])],
    "address-empty": [S("endpoints.0.addresses", [])],
    "port-zero": [S("ports.0.port", 0)],
    "port-name-bad": [S("ports.0.name", "Bad_Name")],
    "port-name-dup": [S("ports", [{"name": "a", "port": 80}, {"name": "a", "port": 81}])],
    "port-proto-bad": [S("ports.0.protocol", "ICMP")],
    "hostname-bad": [S("endpoints.0.hostname", "Bad_H")],
    "zone-long": [S("endpoints.0.zone", "z" * 300)],
    "nodename-bad": [S("endpoints.0.nodeName", "Bad_N")],
    "ready-conds": [S("endpoints.0.conditions", {"ready": True, "serving": False})],
    "too-many-endpoints": [S("endpoints", [{"addresses": [f"10.0.{i // 250}.{i % 250 + 1}"]} for i in range(1001)])],
    "hints-zone-empty": [S("endpoints.0.hints", {"forZones": [{"name": ""}]})],
    "targetref-bad": [S("endpoints.0.targetRef", {"kind": "", "name": ""})],
}
POOLS["Role"] = {
    "no-verbs": [S("rules.0.verbs", [])],
    "no-resources": [S("rules.0.resources", [])],
    "no-apigroups": [S("rules.0.apiGroups", [])],
    "resources-and-nonurl": [S("rules.0.nonResourceURLs", ["/x"])],
    "nonurl-in-role": [S("rules", [{"nonResourceURLs": ["/x"], "verbs": ["get"]}])],
    "verb-star-mixed": [S("rules.0.verbs", ["*", "get"])],
    "resource-star-mixed": [S("rules.0.resources", ["*", "pods"])],
    "subresource-star": [S("rules.0.resources", ["*/status"])],
    "resourcenames-with-create": [S("rules.0.resourceNames", ["a"]), S("rules.0.verbs", ["create"])],
    "aggregation-in-role": [S("aggregationRule", {"clusterRoleSelectors": []})],
    "resourcename-empty": [S("rules.0.resourceNames", [""])],
}
POOLS["RoleBinding"] = {
    "roleref-kind-bad": [S("roleRef.kind", "Bogus")],
    "roleref-apigroup-bad": [S("roleRef.apiGroup", "bad")],
    "roleref-name-empty": [S("roleRef.name", "")],
    "roleref-name-slash": [S("roleRef.name", "a/b")],
    "subject-kind-bad": [S("subjects.0.kind", "Bogus")],
    "subject-name-empty": [S("subjects.0.name", "")],
    "subject-user-apigroup": [S("subjects.0.apiGroup", "bad")],
    "subject-sa-ns-empty": [S("subjects", [{"kind": "ServiceAccount", "name": "s"}])],
    "subject-sa-apigroup": [S("subjects", [{"kind": "ServiceAccount", "name": "s", "namespace": "n", "apiGroup": "rbac.authorization.k8s.io"}])],
    "subject-group-ns": [S("subjects", [{"kind": "Group", "name": "g", "namespace": "n", "apiGroup": "rbac.authorization.k8s.io"}])],
    "subject-sa-name-bad": [S("subjects", [{"kind": "ServiceAccount", "name": "Bad_S", "namespace": "n"}])],
    "no-subjects": [S("subjects", [])],
}
POOLS["PriorityClass"] = {
    "value-high": [S("value", 2000000001)],
    "value-system-range": [S("value", 1500000000)],
    "value-low": [S("value", -2000000001)],
    "name-system-prefix": [S("metadata.name", "system-foo")],
    "preemption-bad": [S("preemptionPolicy", "Bogus")],
    "global-default": [S("globalDefault", True)],
    "description-long": [S("description", "d" * 100000)],
    "name-upper": [S("metadata.name", "Bad_Name")],
}

# Updates: kind -> {label: ops}. Immutable-field probes.
POOLS["PodTemplate"] = {
    "no-containers": [S("template.spec.containers", [])],
    "container-name-bad": [S("template.spec.containers.0.name", "Bad_Name")],
    "image-empty": [S("template.spec.containers.0.image", "")],
    "restart-bad": [S("template.spec.restartPolicy", "Bogus")],
    "restart-never": [S("template.spec.restartPolicy", "Never")],
    "template-label-bad": [S("template.metadata.labels", {"bad key!": "v"})],
    "template-annotation-bad": [S("template.metadata.annotations", {"bad key!": "v"})],
    "template-name-set": [S("template.metadata.name", "Bad_Name")],
    "ads-set": [S("template.spec.activeDeadlineSeconds", 10)],
    "ephemeral": [S("template.spec.ephemeralContainers", [{"name": "e", "image": "i"}])],
}
POOLS["ControllerRevision"] = {
    "data-missing": [D("data")],
    "data-null": [S("data", None)],
    "data-empty-object": [S("data", {})],
    "data-array": [S("data", [1])],
    "data-string": [S("data", "x")],
    "data-number": [S("data", 5)],
    "revision-zero": [S("revision", 0)],
    "revision-neg": [S("revision", -1)],
    "revision-missing": [D("revision")],
}
POOLS["IngressClass"] = {
    "no-spec": [D("spec")],
    "controller-empty": [S("spec.controller", "")],
    "controller-long": [S("spec.controller", "example.com/" + "a" * 260)],
    "controller-unprefixed": [S("spec.controller", "ingress")],
    "controller-bad-prefix": [S("spec.controller", "Bad_Domain/x")],
    "params-empty": [S("spec.parameters", {})],
    "params-ok": [S("spec.parameters", {"kind": "K", "name": "n"})],
    "params-apigroup-bad": [S("spec.parameters", {"apiGroup": "Bad_G", "kind": "K", "name": "n"})],
    "params-kind-bad": [S("spec.parameters", {"kind": "a/b", "name": "n"})],
    "params-name-bad": [S("spec.parameters", {"kind": "K", "name": ".."})],
    "params-scope-bad": [S("spec.parameters", {"kind": "K", "name": "n", "scope": "Bogus"})],
    "params-scope-empty": [S("spec.parameters", {"kind": "K", "name": "n", "scope": ""})],
    "params-namespaced-no-ns": [S("spec.parameters", {"kind": "K", "name": "n", "scope": "Namespace"})],
    "params-namespaced-bad-ns": [S("spec.parameters", {"kind": "K", "name": "n", "scope": "Namespace", "namespace": "Bad_N"})],
    "params-namespaced-ok": [S("spec.parameters", {"kind": "K", "name": "n", "scope": "Namespace", "namespace": "ns"})],
    "params-cluster-with-ns": [S("spec.parameters", {"kind": "K", "name": "n", "scope": "Cluster", "namespace": "ns"})],
}
POOLS["ServiceCIDR"] = {
    "no-spec": [D("spec")],
    "cidrs-empty": [S("spec.cidrs", [])],
    "cidrs-three": [S("spec.cidrs", ["10.0.0.0/24", "fd00::/108", "10.1.0.0/24"])],
    "cidrs-v4v4": [S("spec.cidrs", ["10.0.0.0/24", "10.1.0.0/24"])],
    "cidrs-v6v6": [S("spec.cidrs", ["fd00::/108", "fd01::/108"])],
    "cidrs-dual": [S("spec.cidrs", ["10.0.0.0/24", "fd00::/108"])],
    "cidr-bad": [S("spec.cidrs", ["bad"])],
    "cidr-empty": [S("spec.cidrs", [""])],
    "cidr-no-prefix": [S("spec.cidrs", ["10.0.0.0"])],
    "cidr-host-bits": [S("spec.cidrs", ["10.0.0.1/24"])],
    "cidr-leading-zeros": [S("spec.cidrs", ["010.000.000.000/24"])],
    "cidr-upper-v6": [S("spec.cidrs", ["FD00::/108"])],
    "cidr-mapped-v4": [S("spec.cidrs", ["::ffff:10.0.0.0/120"])],
}
POOLS["IPAddress"] = {
    "name-v4": [S("metadata.name", "10.96.0.1")],
    "name-v6": [S("metadata.name", "fd00::1")],
    "name-v6-noncanonical": [S("metadata.name", "FD00:0:0::1")],
    "name-leading-zeros": [S("metadata.name", "010.096.000.001")],
    "name-mapped-v4": [S("metadata.name", "::ffff:10.0.0.1")],
    "name-not-ip": [S("metadata.name", "x")],
    "no-spec": [D("spec")],
    "no-parentref": [D("spec.parentRef")],
    "resource-empty": [S("spec.parentRef.resource", "")],
    "resource-bad": [S("spec.parentRef.resource", "a/b")],
    "parent-name-empty": [S("spec.parentRef.name", "")],
    "parent-name-bad": [S("spec.parentRef.name", "..")],
    "parent-group-bad": [S("spec.parentRef.group", "a/b")],
    "parent-namespace-bad": [S("spec.parentRef.namespace", "..")],
}
POOLS["Service"] = {
    "ports-none": [S("spec.ports", [])],
    "headless": [S("spec.clusterIP", "None")],
    "headless-no-ports": [S("spec.clusterIP", "None"), S("spec.ports", [])],
    "port-zero": [S("spec.ports.0.port", 0)],
    "port-high": [S("spec.ports.0.port", 70000)],
    "port-negative": [S("spec.ports.0.port", -1)],
    "nodeport-high": [NODEPORT, S("spec.ports.0.nodePort", 70000)],
    "nodeport-negative": [NODEPORT, S("spec.ports.0.nodePort", -1)],
    "protocol-bad": [S("spec.ports.0.protocol", "ICMP")],
    "protocol-sctp": [S("spec.ports.0.protocol", "SCTP")],
    "targetport-name-bad": [S("spec.ports.0.targetPort", "Bad_Name")],
    "targetport-zero": [S("spec.ports.0.targetPort", 0)],
    "targetport-high": [S("spec.ports.0.targetPort", 70000)],
    "portname-bad": [S("spec.ports.0.name", "Bad_Name")],
    "two-ports-unnamed": [S("spec.ports", [PORT, {"port": 81}])],
    "two-ports-dup-name": [S("spec.ports", [{"name": "a", "port": 80}, {"name": "a", "port": 81}])],
    "two-ports-dup": [S("spec.ports", [{"name": "a", "port": 80}, {"name": "b", "port": 80}])],
    "appprotocol-bad": [S("spec.ports.0.appProtocol", "bad protocol!")],
    "nodeport-on-clusterip": [S("spec.ports.0.nodePort", 30000)],
    "nodeport-dup": [NODEPORT, S("spec.ports", [{"name": "a", "port": 80, "nodePort": 30000},
                                                {"name": "b", "port": 81, "nodePort": 30000}])],
    "selector-bad": [S("spec.selector", {"bad key!": "v"})],
    "type-bad": [S("spec.type", "Bogus")],
    "type-nodeport": [NODEPORT],
    "type-lb": [LB],
    "type-lb-headless": [LB, S("spec.clusterIP", "None")],
    "type-nodeport-headless": [NODEPORT, S("spec.clusterIP", "None")],
    "lb-port-kubelet": [LB, S("spec.ports.0.port", 10250)],
    "lb-ranges-bad": [LB, S("spec.loadBalancerSourceRanges", ["bad"])],
    "lb-ranges-leading-zeros": [LB, S("spec.loadBalancerSourceRanges", ["010.0.0.0/8"])],
    "ranges-on-clusterip": [S("spec.loadBalancerSourceRanges", ["10.0.0.0/8"])],
    "ranges-annotation-bad": [LB, S("metadata.annotations", {"service.beta.kubernetes.io/load-balancer-source-ranges": "bad"})],
    "lbclass-on-clusterip": [S("spec.loadBalancerClass", "example.com/lb")],
    "lbclass-bad": [LB, S("spec.loadBalancerClass", "Bad Class")],
    "allocate-nodeports-on-clusterip": [S("spec.allocateLoadBalancerNodePorts", True)],
    "externalname": EXTNAME,
    "externalname-empty": [S("spec.type", "ExternalName")],
    "externalname-bad": EXTNAME + [S("spec.externalName", "Bad_Name")],
    "externalname-clusterip": EXTNAME + [S("spec.clusterIP", "10.0.0.1")],
    "externalip-bad": [S("spec.externalIPs", ["bad"])],
    "externalip-loopback": [S("spec.externalIPs", ["127.0.0.1"])],
    "externalip-unspecified": [S("spec.externalIPs", ["0.0.0.0"])],
    "externalip-headless": [S("spec.clusterIP", "None"), S("spec.externalIPs", ["1.2.3.4"])],
    "clusterip-bad": [S("spec.clusterIP", "bad")],
    "clusterip-leading-zeros": [S("spec.clusterIP", "010.0.0.1")],
    "clusterips-only": [S("spec.clusterIPs", ["10.0.0.1"])],
    "clusterips-mismatch": [S("spec.clusterIP", "10.0.0.1"), S("spec.clusterIPs", ["10.0.0.2"])],
    "clusterips-same-family": [S("spec.clusterIP", "10.0.0.1"), S("spec.clusterIPs", ["10.0.0.1", "10.0.0.2"])],
    "clusterips-none-second": [S("spec.clusterIP", "10.0.0.1"), S("spec.clusterIPs", ["10.0.0.1", "None"])],
    "ipfamily-bad": [S("spec.ipFamilies", ["IPv5"])],
    "ipfamily-dup": [S("spec.ipFamilies", ["IPv4", "IPv4"])],
    "ipfamily-mismatch": [S("spec.clusterIP", "10.0.0.1"), S("spec.ipFamilies", ["IPv6"])],
    "ipfamilypolicy-bad": [S("spec.ipFamilyPolicy", "Bogus")],
    "single-stack-two-families": [S("spec.ipFamilyPolicy", "SingleStack"), S("spec.ipFamilies", ["IPv4", "IPv6"])],
    "affinity-bad": [S("spec.sessionAffinity", "Bogus")],
    "affinity-clientip": [S("spec.sessionAffinity", "ClientIP")],
    "affinity-timeout-bad": [S("spec.sessionAffinity", "ClientIP"),
                             S("spec.sessionAffinityConfig", {"clientIP": {"timeoutSeconds": 90000}})],
    "affinity-config-with-none": [S("spec.sessionAffinityConfig", {"clientIP": {"timeoutSeconds": 10}})],
    "etp-bad": [NODEPORT, S("spec.externalTrafficPolicy", "Bogus")],
    "etp-on-clusterip": [S("spec.externalTrafficPolicy", "Local")],
    "hcnp-without-lb": [NODEPORT, S("spec.healthCheckNodePort", 30001)],
    "itp-bad": [S("spec.internalTrafficPolicy", "Bogus")],
    "trafficdist-bad": [S("spec.trafficDistribution", "Bogus")],
    "trafficdist-preferclose": [S("spec.trafficDistribution", "PreferClose")],
    "topology-annotation-conflict": [S("metadata.annotations", {
        "service.kubernetes.io/topology-aware-hints": "Auto", "service.kubernetes.io/topology-mode": "Disabled"})],
}
EVENT_POOL = {
    "no-reportingcontroller": [D("reportingController")],
    "reportingcontroller-bad": [S("reportingController", "bad name!")],
    "no-reportinginstance": [D("reportingInstance")],
    "reportinginstance-long": [S("reportingInstance", "a" * 129)],
    "no-action": [D("action")],
    "action-long": [S("action", "a" * 129)],
    "no-reason": [D("reason")],
    "reason-long": [S("reason", "a" * 129)],
    "type-bad": [S("type", "Bogus")],
    "type-empty": [S("type", "")],
    "series": [S("series", {"count": 2, "lastObservedTime": MICRO})],
    "series-count-low": [S("series", {"count": 1, "lastObservedTime": MICRO})],
    "series-no-time": [S("series", {"count": 2})],
    "no-eventtime": [D("eventTime")],
}
POOLS["Event"] = {
    **EVENT_POOL,
    # core/v1 spells the field `reportingComponent`.
    "no-reportingcontroller": [D("reportingComponent")],
    "reportingcontroller-bad": [S("reportingComponent", "bad name!")],
    "eventtime": [S("eventTime", MICRO), S("reportingComponent", "example.com/c"),
                  S("reportingInstance", "i"), S("action", "A")],
    "message-long": [S("message", "a" * 1025)],
    "count": [S("count", 2), S("firstTimestamp", "2026-01-01T00:00:00Z"), S("source", {"component": "c"})],
    "involved-ns-other": [S("involvedObject.namespace", "other")],
    "involved-ns-empty": [S("involvedObject.namespace", "")],
    "involved-ns-bad": [S("involvedObject.namespace", "Bad_NS")],
    "involved-node": [S("involvedObject", {"kind": "Node", "name": "n", "apiVersion": "v1"})],
    "involved-apiversion-bad": [S("involvedObject.apiVersion", "a/b/c")],
}
POOLS["EventsV1"] = {
    **EVENT_POOL,
    "note-long": [S("note", "a" * 1025)],
    "deprecated-count": [S("deprecatedCount", 2)],
    "deprecated-first": [S("deprecatedFirstTimestamp", "2026-01-01T00:00:00Z")],
    "deprecated-last": [S("deprecatedLastTimestamp", "2026-01-01T00:00:00Z")],
    "deprecated-source": [S("deprecatedSource", {"component": "c"})],
    "regarding-ns-other": [S("regarding.namespace", "other")],
    "regarding-ns-empty": [S("regarding.namespace", "")],
    "regarding-node": [S("regarding", {"kind": "Node", "name": "n", "apiVersion": "v1"})],
    "regarding-apiversion-bad": [S("regarding.apiVersion", "a/b/c")],
}
# An IPAddress is named after its address, so the base name is one.
BASE_NAMES = {"IPAddress": "10.96.0.1"}

UPDATES = {
    "Pod": {
        "image-change": [S("spec.containers.0.image", "other")],
        "name-change": [S("spec.containers.0.name", "other")],
        "nodename-set": [S("spec.nodeName", "n1")],
        "restart-change": [S("spec.restartPolicy", "Never")],
        "ads-increase": [S("spec.activeDeadlineSeconds", 10)],
        "tolerations-add": [S("spec.tolerations", [{"key": "k", "operator": "Exists"}])],
        "tolerations-add-effect": [S("spec.tolerations", [{"key": "k", "operator": "Exists", "effect": "NoSchedule"}])],
        "labels-change": [S("metadata.labels", {"x": "y"})],
        "container-add": [S("spec.containers", [{"name": "c", "image": "busybox"}, {"name": "d", "image": "x"}])],
        "resources-change": [S("spec.containers.0.resources", {"requests": {"cpu": "1"}})],
        "uid-change": [S("metadata.uid", "other-uid")],
        "namespace-change": [S("metadata.namespace", "other")],
        "creation-change": [S("metadata.creationTimestamp", "2020-01-01T00:00:00Z")],
        "ownerref-add": [S("metadata.ownerReferences", [{"apiVersion": "v1", "kind": "ConfigMap", "name": "o", "uid": "u1"}])],
        "hostname-change": [S("spec.hostname", "h")],
        "sa-change": [S("spec.serviceAccountName", "other")],
        "priority-change": [S("spec.priority", 5)],
        "securitycontext-change": [S("spec.securityContext", {"runAsUser": 5})],
        "no-rv": [D("metadata.resourceVersion")],
        "name-mismatch": [S("metadata.name", "other")],
    },
    "ConfigMap": {
        "data-change": [S("data", {"k": "v2"})],
        "immutable-set": [S("immutable", True)],
        "key-add": [S("data", {"k": "v", "k2": "v2"})],
    },
    "Secret": {
        "type-change": [S("type", "custom/x")],
        "data-change": [S("data", {"k": "dj==="})],
        "immutable-set": [S("immutable", True)],
    },
    "Deployment": {
        "selector-change": [S("spec.selector", {"matchLabels": {"a": "c"}}), S("spec.template.metadata.labels", {"a": "c"})],
        "replicas-change": [S("spec.replicas", 3)],
        "template-image": [S("spec.template.spec.containers.0.image", "other")],
        "strategy-change": [S("spec.strategy.type", "Recreate")],
        "paused": [S("spec.paused", True)],
        "template-restart": [S("spec.template.spec.restartPolicy", "Never")],
    },
    "ReplicaSet": {"selector-change": [S("spec.selector", {"matchLabels": {"a": "c"}}), S("spec.template.metadata.labels", {"a": "c"})],
                   "replicas-change": [S("spec.replicas", 3)]},
    "StatefulSet": {
        "servicename-change": [S("spec.serviceName", "other")],
        "template-change": [S("spec.template.spec.containers.0.image", "other")],
        "replicas-change": [S("spec.replicas", 3)],
        "vct-change": [S("spec.volumeClaimTemplates", [{"metadata": {"name": "d"}, "spec": {"accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": "1Gi"}}}}])],
        "selector-change": [S("spec.selector", {"matchLabels": {"a": "c"}}), S("spec.template.metadata.labels", {"a": "c"})],
        "podmgmt-change": [S("spec.podManagementPolicy", "Parallel")],
        "updatestrategy-change": [S("spec.updateStrategy.type", "OnDelete")],
        "retention-change": [S("spec.persistentVolumeClaimRetentionPolicy", {"whenDeleted": "Delete"})],
        "minready-change": [S("spec.minReadySeconds", 3)],
        "ordinals-change": [S("spec.ordinals", {"start": 2})],
    },
    "DaemonSet": {"selector-change": [S("spec.selector", {"matchLabels": {"a": "c"}}), S("spec.template.metadata.labels", {"a": "c"})],
                  "template-change": [S("spec.template.spec.containers.0.image", "other")]},
    "Job": {
        "selector-change": [S("spec.selector", {"matchLabels": {"x": "y"}})],
        "completions-change": [S("spec.completions", 5)],
        "parallelism-change": [S("spec.parallelism", 5)],
        "template-change": [S("spec.template.spec.containers.0.image", "other")],
        "suspend-change": [S("spec.suspend", True)],
        "ads-change": [S("spec.activeDeadlineSeconds", 10)],
        "backoff-change": [S("spec.backoffLimit", 10)],
        "completion-mode-change": [S("spec.completionMode", "Indexed")],
        "ttl-change": [S("spec.ttlSecondsAfterFinished", 10)],
        "managedby-change": [S("spec.managedBy", "example.com/c")],
    },
    "CronJob": {
        "schedule-change": [S("spec.schedule", "*/5 * * * *")],
        "schedule-bad": [S("spec.schedule", "bad")],
        "timezone-change": [S("spec.timeZone", "UTC")],
        "template-change": [S("spec.jobTemplate.spec.template.spec.containers.0.image", "other")],
    },
    "PersistentVolume": {
        "capacity-change": [S("spec.capacity", {"storage": "2Gi"})],
        "source-change": [D("spec.hostPath"), S("spec.nfs", {"server": "s", "path": "/p"})],
        "access-change": [S("spec.accessModes", ["ReadWriteMany"])],
        "volumemode-change": [S("spec.volumeMode", "Block")],
        "nodeaffinity-change": [S("spec.nodeAffinity", {"required": {"nodeSelectorTerms": [{"matchExpressions": [{"key": "k", "operator": "Exists"}]}]}})],
        "reclaim-change": [S("spec.persistentVolumeReclaimPolicy", "Delete")],
        "storageclass-change": [S("spec.storageClassName", "x")],
        "claimref-change": [S("spec.claimRef", {"namespace": "n", "name": "c"})],
    },
    "PersistentVolumeClaim": {
        "storage-increase": [S("spec.resources.requests.storage", "2Gi")],
        "storage-decrease": [S("spec.resources.requests.storage", "1Mi")],
        "volumename-set": [S("spec.volumeName", "pv")],
        "access-change": [S("spec.accessModes", ["ReadWriteMany"])],
        "storageclass-change": [S("spec.storageClassName", "x")],
        "volumemode-change": [S("spec.volumeMode", "Block")],
        "selector-change": [S("spec.selector", SEL)],
    },
    "ReplicationController": {"selector-change": [S("spec.selector", {"a": "c"}), S("spec.template.metadata.labels", {"a": "c"})],
                              "replicas-change": [S("spec.replicas", 3)]},
    "Namespace": {"finalizers-change": [S("spec.finalizers", ["example.com/f"])], "labels-change": [S("metadata.labels", {"x": "y"})]},
    "Node": {"podcidr-set": [S("spec.podCIDR", "10.0.0.0/24")], "providerid-change": [S("spec.providerID", "aws:///x")],
             "taints-change": [S("spec.taints", [{"key": "k", "effect": "NoSchedule"}])],
             "unschedulable": [S("spec.unschedulable", True)]},
    "HorizontalPodAutoscaler": {"max-change": [S("spec.maxReplicas", 10)], "target-change": [S("spec.scaleTargetRef.name", "e")]},
    "Ingress": {"class-change": [S("spec.ingressClassName", "x")]},
    "NetworkPolicy": {"podselector-change": [S("spec.podSelector", SEL)], "policytypes-change": [S("spec.policyTypes", ["Egress"])]},
    "PodDisruptionBudget": {"min-change": [S("spec.minAvailable", 2)], "selector-change": [S("spec.selector", {"matchLabels": {"a": "c"}})]},
    "StorageClass": {"provisioner-change": [S("provisioner", "other")], "reclaim-change": [S("reclaimPolicy", "Retain")],
                     "params-change": [S("parameters", {"a": "b"})], "binding-change": [S("volumeBindingMode", "WaitForFirstConsumer")]},
    "EndpointSlice": {"addresstype-change": [S("addressType", "IPv6")], "ports-change": [S("ports.0.port", 81)]},
    "RoleBinding": {"roleref-change": [S("roleRef.name", "other")], "subjects-change": [S("subjects.0.name", "other")]},
    "Role": {"rules-change": [S("rules.0.verbs", ["list"])]},
    "PriorityClass": {"value-change": [S("value", 5)], "preemption-change": [S("preemptionPolicy", "Never")],
                      "globaldefault-change": [S("globalDefault", True)]},
    "LimitRange": {"limits-change": [S("spec.limits.0.max.cpu", "4")]},
    "ResourceQuota": {"hard-change": [S("spec.hard", {"pods": "20"})], "scopes-change": [S("spec.scopes", ["Terminating"])]},
    "Endpoints": {"subsets-change": [S("subsets.0.ports.0.port", 81)]},
    "ServiceAccount": {"secrets-change": [S("secrets", [{"name": "s"}])]},
    "PodTemplate": {"template-change": [S("template.spec.containers.0.image", "other")],
                    "template-bad": [S("template.spec.containers", [])]},
    "ControllerRevision": {"data-change": [S("data", {"spec": {}})], "data-reordered": [S("data", {"spec": {"template": "x"}})],
                           "revision-change": [S("revision", 2)], "revision-neg": [S("revision", -1)]},
    "IngressClass": {"controller-change": [S("spec.controller", "example.com/other")],
                     "params-add": [S("spec.parameters", {"kind": "K", "name": "n"})]},
    "ServiceCIDR": {"cidr-change": [S("spec.cidrs", ["10.97.0.0/24"])],
                    "cidr-add-v6": [S("spec.cidrs", ["10.96.0.0/24", "fd00::/108"])],
                    "cidr-add-v4": [S("spec.cidrs", ["10.96.0.0/24", "10.97.0.0/24"])],
                    "cidr-reorder": [S("spec.cidrs", ["fd00::/108", "10.96.0.0/24"])],
                    "cidrs-empty": [S("spec.cidrs", [])],
                    "cidrs-omitted": [D("spec.cidrs")]},
    "IPAddress": {"parent-change": [S("spec.parentRef.name", "other")], "parent-remove": [D("spec.parentRef")]},
    "Service": {
        "selector-change": [S("spec.selector", {"a": "c"})],
        "port-change": [S("spec.ports.0.port", 81)],
        "to-nodeport": [NODEPORT],
        "to-externalname": EXTNAME,
        "clusterip-set": [S("spec.clusterIP", "10.0.0.1")],
        "clusterip-headless": [S("spec.clusterIP", "None")],
        "ipfamilies-set": [S("spec.ipFamilies", ["IPv4"])],
        "lbclass-set": [LB, S("spec.loadBalancerClass", "example.com/lb")],
    },
    "Event": {
        "message-change": [S("message", "other")],
        "count-change": [S("count", 2)],
        "reason-change": [S("reason", "Other")],
        "type-change": [S("type", "Warning")],
        "involved-change": [S("involvedObject.name", "other")],
        "series-set": [S("series", {"count": 2, "lastObservedTime": MICRO})],
        "eventtime-set": [S("eventTime", MICRO)],
    },
    "EventsV1": {
        "note-change": [S("note", "other")],
        "reason-change": [S("reason", "Other")],
        "type-change": [S("type", "Warning")],
        "action-change": [S("action", "Other")],
        "regarding-change": [S("regarding.name", "other")],
        "eventtime-change": [S("eventTime", "2026-01-02T00:00:00.000000Z")],
        "series-set": [S("series", {"count": 2, "lastObservedTime": MICRO})],
        "deprecated-count-set": [S("deprecatedCount", 2)],
        "reportingcontroller-change": [S("reportingController", "example.com/d")],
        "reportinginstance-change": [S("reportingInstance", "j")],
        "related-set": [S("related", REF)],
    },
}


def mk(kind, name=None):
    api, namespaced, base = BASES[kind]
    o = copy.deepcopy(base)
    o["apiVersion"] = api
    o["kind"] = KIND_OF.get(kind, kind)
    o["metadata"] = {"name": name or BASE_NAMES.get(kind, "x")}
    if namespaced:
        o["metadata"]["namespace"] = NS
    return o


def add(cid, op, kind, obj, old=None, ns=None):
    api, namespaced, _ = BASES[kind]
    c = {"id": cid, "op": op, "apiVersion": api, "kind": KIND_OF.get(kind, kind),
         "namespace": (NS if namespaced else "") if ns is None else ns, "object": obj}
    if old is not None:
        c["old"] = old
    cases.append(c)


for kind in BASES:
    api, namespaced, _ = BASES[kind]
    base = mk(kind)
    add(f"{kind}/create/valid", "create", kind, base)
    pool = {**{k: v for k, v in META.items()}, **POOLS.get(kind, {})}
    for label, ops in pool.items():
        add(f"{kind}/create/{label}", "create", kind, apply(base, ops))
    # seeded combinations from the kind's own pool
    keys = sorted(POOLS.get(kind, {}))
    for n in range(40 if kind in ("Pod", "Deployment", "Job") else 12 if keys else 0):
        r = random.Random(f"{kind}-{n}")
        pick = r.sample(keys, min(len(keys), r.choice([2, 2, 3])))
        ops = [op for k in pick for op in POOLS[kind][k]]
        add(f"{kind}/create/combo-{n}:" + "+".join(pick), "create", kind, apply(base, ops))
    # request/object namespace probes
    if namespaced:
        add(f"{kind}/create/req-ns-mismatch", "create", kind, base, ns="other")
        add(f"{kind}/create/req-ns-empty", "create", kind, base, ns="")
    else:
        add(f"{kind}/create/req-ns-set", "create", kind, base, ns="default")
    # updates
    old = copy.deepcopy(base)
    old["metadata"]["resourceVersion"] = "1"
    add(f"{kind}/update/noop", "update", kind, apply(base, [S("metadata.resourceVersion", "1")]), old=old)
    for label, ops in UPDATES.get(kind, {}).items():
        new = apply(base, [S("metadata.resourceVersion", "1")] + ops)
        add(f"{kind}/update/{label}", "update", kind, new, old=old)
    for label in ("name-upper", "label-key-bad", "finalizer-bad", "ownerref-empty", "generation-set"):
        new = apply(base, [S("metadata.resourceVersion", "1")] + META[label])
        add(f"{kind}/update/{label}", "update", kind, new, old=old)
    for n in range(8 if keys else 0):
        r = random.Random(f"u-{kind}-{n}")
        pick = r.sample(keys, min(len(keys), 2))
        ops = [op for k in pick for op in POOLS[kind][k]]
        add(f"{kind}/update/combo-{n}:" + "+".join(pick), "update", kind,
            apply(base, [S("metadata.resourceVersion", "1")] + ops), old=old)

# Seccomp / AppArmor annotation-vs-field consistency
# (validateSeccompAnnotationsAndFields, validateAppArmorAnnotationsAndFieldsMatchOnCreate).
# Appended explicitly so the seeded combinations above do not change.
SECCOMP_POD = "seccomp.security.alpha.kubernetes.io/pod"
SECCOMP_CTR = "container.seccomp.security.alpha.kubernetes.io/c"
APPARMOR_CTR = "container.apparmor.security.beta.kubernetes.io/c"


def seccomp(t, profile=None):
    p = {"type": t}
    if profile:
        p["localhostProfile"] = profile
    return {"seccompProfile": p}


def apparmor(t, profile=None):
    p = {"type": t}
    if profile:
        p["localhostProfile"] = profile
    return {"appArmorProfile": p}


# label -> (annotations, pod securityContext, container securityContext)
PROFILE_CASES = {}
for name, value, t, profile in [
    ("unconfined-ok", "unconfined", "Unconfined", None),
    ("unconfined-bad", "runtime/default", "Unconfined", None),
    ("default-ok", "runtime/default", "RuntimeDefault", None),
    ("docker-default-ok", "docker/default", "RuntimeDefault", None),
    ("default-bad", "unconfined", "RuntimeDefault", None),
    ("localhost-ok", "localhost/p.json", "Localhost", "p.json"),
    ("localhost-type-bad", "runtime/default", "Localhost", "p.json"),
    ("localhost-profile-bad", "localhost/other.json", "Localhost", "p.json"),
]:
    PROFILE_CASES[f"seccomp-pod-{name}"] = ({SECCOMP_POD: value}, seccomp(t, profile), None)
    PROFILE_CASES[f"seccomp-ctr-{name}"] = ({SECCOMP_CTR: value}, None, seccomp(t, profile))
    if name != "docker-default-ok":
        PROFILE_CASES[f"apparmor-ctr-{name}"] = ({APPARMOR_CTR: value}, None, apparmor(t, profile))
        PROFILE_CASES[f"apparmor-pod-{name}"] = ({APPARMOR_CTR: value}, apparmor(t, profile), None)

for label, (annotations, pod_sc, ctr_sc) in PROFILE_CASES.items():
    spec = copy.deepcopy(POD)
    if pod_sc:
        spec["securityContext"] = pod_sc
    if ctr_sc:
        spec["containers"][0]["securityContext"] = ctr_sc
    pod = mk("Pod")
    pod["spec"] = copy.deepcopy(spec)
    pod["metadata"]["annotations"] = annotations
    add(f"Pod/create/{label}", "create", "Pod", pod)
    dep = mk("Deployment")
    dep["spec"]["template"]["spec"] = copy.deepcopy(spec)
    dep["spec"]["template"]["metadata"]["annotations"] = annotations
    add(f"Deployment/create/{label}", "create", "Deployment", dep)
    # ValidatePodUpdate does not run the consistency checks.
    old = copy.deepcopy(pod)
    old["metadata"]["resourceVersion"] = "1"
    add(f"Pod/update/{label}", "update", "Pod", copy.deepcopy(old), old=old)

# Subresource strategies (status, resize, ephemeralcontainers): update only,
# appended last so the ids above do not move. Every kind also probes that the
# strategy resets `spec` and `metadata` changes.
def C(t, **kw):
    return {"type": t, "status": "True", **kw}


T0 = "2026-01-01T00:00:00Z"
T1 = "2026-01-02T00:00:00Z"
RUNNING = {"running": {"startedAt": T0}}
CS = {"name": "c", "image": "busybox", "imageID": "i", "ready": True, "restartCount": 0, "state": RUNNING}


def ST(**kw):
    return [S("status." + k, v) for k, v in kw.items()]


def counters(*names):
    return {f"{n}-negative": ST(**{n: -1}) for n in names}


REPLICAS = {
    **counters("replicas", "readyReplicas", "availableReplicas", "observedGeneration"),
    "ready-gt-replicas": ST(replicas=1, readyReplicas=2),
    "available-gt-ready": ST(replicas=2, readyReplicas=1, availableReplicas=2),
    "valid": ST(replicas=2, readyReplicas=1, availableReplicas=1),
}
LB_STATUS = {
    "lb-ip": ST(loadBalancer={"ingress": [{"ip": "1.2.3.4"}]}),
    "lb-ip-bad": ST(loadBalancer={"ingress": [{"ip": "bad"}]}),
    "lb-host": ST(loadBalancer={"ingress": [{"hostname": "a.example.com"}]}),
    "lb-host-bad": ST(loadBalancer={"ingress": [{"hostname": "Bad_H"}]}),
    "lb-host-is-ip": ST(loadBalancer={"ingress": [{"hostname": "1.2.3.4"}]}),
    "lb-ipmode": ST(loadBalancer={"ingress": [{"ip": "1.2.3.4", "ipMode": "Bogus"}]}),
    "lb-ipmode-no-ip": ST(loadBalancer={"ingress": [{"hostname": "a.example.com", "ipMode": "VIP"}]}),
}
COND = {
    "conditions-valid": ST(conditions=[C("Ready", reason="R", lastTransitionTime=T0)]),
    "conditions-dup": ST(conditions=[C("A", reason="R", lastTransitionTime=T0), C("A", reason="R", lastTransitionTime=T0)]),
    "conditions-bad": ST(conditions=[{"type": "bad type!", "status": "Maybe", "reason": "bad reason!"}]),
}

STATUS = {
    "Pod": {
        "phase": ST(phase="Running"),
        "phase-unknown-value": ST(phase="Bogus"),
        "restart-count-negative": ST(containerStatuses=[{**CS, "restartCount": -1}]),
        "conditions": ST(conditions=[C("Ready")]),
        "condition-custom-bad": ST(conditions=[C("bad type!")]),
        "podip": ST(podIP="1.2.3.4", podIPs=[{"ip": "1.2.3.4"}]),
        "podip-bad": ST(podIPs=[{"ip": "bad"}]),
        "podips-same-family": ST(podIPs=[{"ip": "1.2.3.4"}, {"ip": "1.2.3.5"}]),
        "hostips-mismatch": ST(hostIP="1.2.3.4", hostIPs=[{"ip": "1.2.3.5"}]),
        "container-statuses": ST(containerStatuses=[CS]),
        "init-terminated": ST(initContainerStatuses=[{**CS, "state": {"terminated": {"exitCode": 0}}}]),
        "nominated-bad": ST(nominatedNodeName="Bad_N"),
        "qos-change": ST(qosClass="Guaranteed"),
        "observed-negative": ST(observedGeneration=-1),
    },
    "Node": {
        **COND,
        "capacity": ST(capacity={"cpu": "1", "memory": "1Gi"}),
        "capacity-negative": ST(capacity={"cpu": "-1"}),
        "addresses-dup": ST(addresses=[{"type": "InternalIP", "address": "1.2.3.4"}] * 2),
    },
    "Namespace": {
        "phase-active": ST(phase="Active"),
        "phase-terminating": ST(phase="Terminating"),
        "phase-unknown-value": ST(phase="Bogus"),
    },
    "PersistentVolume": {
        "phase": ST(phase="Available"),
        "message": ST(message="m", reason="R"),
        "phase-unknown-value": ST(
            phase="Bogus", lastPhaseTransitionTime="2026-01-01T00:00:00Z"
        ),
    },
    "PersistentVolumeClaim": {
        "bound": ST(phase="Bound", accessModes=["ReadWriteOnce"], capacity={"storage": "1Gi"}),
        "capacity-negative": ST(capacity={"storage": "-1"}),
        "phase-unknown-value": ST(phase="Bogus"),
        "allocated": ST(allocatedResources={"storage": "1Gi"}),
        "allocated-unknown": ST(allocatedResources={"example.com/x": "1"}),
        "allocated-bad-name": ST(allocatedResources={"cpu": "1"}),
        "resize-status": ST(allocatedResourceStatuses={"storage": "ControllerResizeInProgress"}),
        "resize-status-bad": ST(allocatedResourceStatuses={"storage": "Bogus"}),
    },
    "ReplicationController": {k: v for k, v in REPLICAS.items()},
    "ReplicaSet": {**REPLICAS, **counters("fullyLabeledReplicas", "terminatingReplicas")},
    "Deployment": {**REPLICAS, **counters("updatedReplicas", "collisionCount", "unavailableReplicas", "terminatingReplicas")},
    "StatefulSet": {**REPLICAS, **counters("currentReplicas", "updatedReplicas", "collisionCount")},
    "DaemonSet": {
        **counters("currentNumberScheduled", "numberMisscheduled", "desiredNumberScheduled", "numberReady",
                   "observedGeneration", "updatedNumberScheduled", "numberAvailable", "numberUnavailable",
                   "collisionCount"),
    },
    "Job": {
        **counters("active", "succeeded", "failed", "ready", "terminating"),
        "running": ST(startTime=T0, active=1),
        "complete-no-time": ST(startTime=T0, conditions=[C("Complete"), C("SuccessCriteriaMet")]),
        "complete": ST(startTime=T0, completionTime=T1, succeeded=1,
                       conditions=[C("SuccessCriteriaMet"), C("Complete")]),
        "completion-without-complete": ST(startTime=T0, completionTime=T1),
        "completion-before-start": ST(startTime=T1, completionTime=T0,
                                      conditions=[C("SuccessCriteriaMet"), C("Complete")]),
        "failed-and-complete": ST(startTime=T0, completionTime=T1,
                                  conditions=[C("FailureTarget"), C("Failed"), C("SuccessCriteriaMet"), C("Complete")]),
        "failed-no-target": ST(startTime=T0, conditions=[C("Failed")]),
        "finished-active": ST(startTime=T0, active=1, conditions=[C("FailureTarget"), C("Failed")]),
        "completed-indexes": ST(completedIndexes="0"),
        "failed-indexes": ST(failedIndexes="0"),
        "uncounted-dup": ST(uncountedTerminatedPods={"succeeded": ["u", "u"], "failed": [""]}),
        "ready-gt-active": ST(active=0, ready=1),
    },
    "CronJob": {
        "active": ST(active=[{"apiVersion": "batch/v1", "kind": "Job", "name": "j", "namespace": NS}]),
        "scheduled": ST(lastScheduleTime=T0, lastSuccessfulTime=T1),
    },
    "HorizontalPodAutoscaler": {
        **counters("currentReplicas", "desiredReplicas", "observedGeneration"),
        "valid": ST(currentReplicas=1, desiredReplicas=2),
    },
    "Service": {**LB_STATUS, **COND},
    "Ingress": LB_STATUS,
    "PodDisruptionBudget": {
        **counters("disruptionsAllowed", "currentHealthy", "desiredHealthy", "expectedPods", "observedGeneration"),
        **COND,
    },
    "ResourceQuota": {
        "used": ST(hard={"pods": "10"}, used={"pods": "1"}),
        "used-negative": ST(used={"pods": "-1"}),
        "hard-bad-name": ST(hard={"bad name!": "1"}),
        "used-fraction": ST(used={"pods": "1.5"}),
    },
    "ServiceCIDR": COND,
}
STATUS_RESETS = {
    "labels-change": [S("metadata.labels", {"n": "v"})],
    "annotations-change": [S("metadata.annotations", {"n": "v"})],
    "finalizers-change": [S("metadata.finalizers", ["example.com/f"])],
    "ownerrefs-change": [S("metadata.ownerReferences", [{"apiVersion": "v1", "kind": "ConfigMap", "name": "o", "uid": "u1"}])],
    "spec-change": [S("spec.extraProbe", None)],
}
SPEC_CHANGE = {
    "Pod": S("spec.activeDeadlineSeconds", 5),
    "Node": S("spec.unschedulable", True),
    "Namespace": S("spec.finalizers", ["example.com/f"]),
    "PersistentVolume": S("spec.capacity.storage", "2Gi"),
    "PersistentVolumeClaim": S("spec.resources.requests.storage", "2Gi"),
    "ReplicationController": S("spec.replicas", 5),
    "ReplicaSet": S("spec.replicas", 5),
    "Deployment": S("spec.replicas", 5),
    "StatefulSet": S("spec.replicas", 5),
    "DaemonSet": S("spec.minReadySeconds", 5),
    "Job": S("spec.parallelism", 5),
    "CronJob": S("spec.schedule", "0 0 * * *"),
    "HorizontalPodAutoscaler": S("spec.maxReplicas", 5),
    "Service": S("spec.selector", {"a": "c"}),
    "Ingress": S("spec.defaultBackend.service.port.number", 81),
    "PodDisruptionBudget": S("spec.minAvailable", 2),
    "ResourceQuota": S("spec.hard.pods", "20"),
    "ServiceCIDR": S("spec.cidrs", ["10.97.0.0/24"]),
}


# A status the reset probes carry, as a real status update does. An object
# without one is the `no-status` case below.
BASE_STATUS = {
    "Pod": {"phase": "Running"},
    "Node": {"daemonEndpoints": {"kubeletEndpoint": {"Port": 10250}}, "capacity": {"cpu": "1"}},
    "Namespace": {"phase": "Active"},
    "PersistentVolume": {"phase": "Available"},
    "PersistentVolumeClaim": {"phase": "Pending"},
    "ReplicationController": {"replicas": 1},
    "ReplicaSet": {"replicas": 1},
    "Deployment": {"replicas": 1},
    "StatefulSet": {"replicas": 1, "availableReplicas": 1},
    "DaemonSet": {"currentNumberScheduled": 1, "desiredNumberScheduled": 1, "numberMisscheduled": 1,
                  "numberReady": 1},
    "Job": {"active": 1, "startTime": T0},
    "CronJob": {"lastScheduleTime": T0},
    "HorizontalPodAutoscaler": {"currentReplicas": 1, "desiredReplicas": 1},
    "Service": {"loadBalancer": {"ingress": [{"ip": "1.2.3.4", "ipMode": "VIP"}]}},
    "Ingress": {"loadBalancer": {"ingress": [{"ip": "1.2.3.4"}]}},
    "PodDisruptionBudget": {"disruptionsAllowed": 1, "currentHealthy": 1, "desiredHealthy": 1, "expectedPods": 1},
    "ResourceQuota": {"hard": {"pods": "10"}, "used": {"pods": "1"}},
    "ServiceCIDR": {"conditions": [{"type": "Ready", "status": "True", "reason": "R", "message": "m",
                                    "lastTransitionTime": T0}]},
}


def add_sub(sub, label, kind, old, ops):
    add(f"{kind}/update-{sub}/{label}", "update", kind, apply(old, ops), old=old)
    cases[-1]["subresource"] = sub


for kind, pool in STATUS.items():
    old = mk(kind)
    old["metadata"]["resourceVersion"] = "1"
    old["status"] = copy.deepcopy(BASE_STATUS[kind])
    add_sub("status", "noop", kind, old, [])
    resets = {**STATUS_RESETS, "spec-change": [SPEC_CHANGE[kind]]}
    for label, ops in {**resets, **pool}.items():
        add_sub("status", label, kind, old, ops)

RES = {"requests": {"cpu": "1", "memory": "1Gi"}, "limits": {"cpu": "2", "memory": "2Gi"}}
resize_old = mk("Pod")
resize_old["metadata"]["resourceVersion"] = "1"
resize_old["status"] = copy.deepcopy(BASE_STATUS["Pod"])
resize_old["spec"]["containers"][0]["resources"] = copy.deepcopy(RES)
R0 = "spec.containers.0.resources."
for label, ops in {
    "noop": [],
    "cpu-up": [S(R0 + "requests.cpu", "1500m")],
    "memory-down": [S(R0 + "limits.memory", "1536Mi")],
    "request-gt-limit": [S(R0 + "requests.cpu", "3")],
    "negative": [S(R0 + "requests.cpu", "-1")],
    "qos-change": [S(R0 + "requests", {"cpu": "2", "memory": "2Gi"})],
    "requests-removed": [D(R0 + "requests.cpu")],
    "limits-removed": [D(R0 + "limits")],
    "extended": [S(R0 + "requests", {"cpu": "1", "memory": "1Gi", "example.com/x": "1"})],
    "image-change": [S("spec.containers.0.image", "other")],
    "container-added": [S("spec.containers.1", {"name": "d", "image": "busybox"})],
    "resize-policy-change": [S("spec.containers.0.resizePolicy",
                              [{"resourceName": "cpu", "restartPolicy": "RestartContainer"}])],
    "labels-change": [S("metadata.labels", {"n": "v"})],
    "status-change": [S("status.phase", "Running")],
}.items():
    add_sub("resize", label, "Pod", resize_old, ops)

eph_old = mk("Pod")
eph_old["metadata"]["resourceVersion"] = "1"
eph_old["status"] = copy.deepcopy(BASE_STATUS["Pod"])
EPH = {"name": "dbg", "image": "busybox"}
for label, extra in {
    "add": {},
    "name-dup": {"name": "c"},
    "name-bad": {"name": "Bad_N"},
    "no-image": {"image": ""},
    "target-missing": {"targetContainerName": "nope"},
    "target-ok": {"targetContainerName": "c"},
    "ports": {"ports": [{"containerPort": 80}]},
    "resources": {"resources": {"requests": {"cpu": "1"}}},
    "probe": {"livenessProbe": {"exec": {"command": ["true"]}}},
    "lifecycle": {"lifecycle": {"preStop": {"exec": {"command": ["true"]}}}},
    "restart-policy": {"restartPolicy": "Always"},
}.items():
    add_sub("ephemeralcontainers", label, "Pod", eph_old, [S("spec.ephemeralContainers", [{**EPH, **extra}])])
with_eph = apply(eph_old, [S("spec.ephemeralContainers", [EPH])])
add_sub("ephemeralcontainers", "removed", "Pod", with_eph, [D("spec.ephemeralContainers")])
add_sub("ephemeralcontainers", "changed", "Pod", with_eph, [S("spec.ephemeralContainers.0.image", "other")])
add_sub("ephemeralcontainers", "spec-change", "Pod", eph_old, [S("spec.activeDeadlineSeconds", 5)])

# `status` is a struct upstream: an object that never had one is still written
# with the fields that have no `omitempty` (`replicas: 0`).
for kind in STATUS:
    old = mk(kind)
    old["metadata"]["resourceVersion"] = "1"
    add_sub("status", "no-status", kind, old, [S("metadata.labels", {"n": "v"})])

json.dump(cases, open(sys.argv[1], "w"), indent=1, sort_keys=True)
open(sys.argv[1], "a").write("\n")

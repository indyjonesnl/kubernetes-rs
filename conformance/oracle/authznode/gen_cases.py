#!/usr/bin/env python3
"""Deterministically write cases.json for the Node authorizer oracle."""
import json, sys, copy

cases = []

def pod(name, ns, node, uid=None, **spec):
    s = {"nodeName": node, "containers": [{"name": "c", "image": "i"}]}
    s.update(spec)
    return {"apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": name, "namespace": ns, "uid": uid or f"uid-{ns}-{name}"}, "spec": s}

# A pod on node0 that references one of everything the graph walks.
RICH = pod("rich", "ns1", "node0",
    serviceAccountName="sa1",
    imagePullSecrets=[{"name": "pull-secret"}],
    containers=[{"name": "c", "image": "i",
                 "env": [{"name": "A", "valueFrom": {"secretKeyRef": {"name": "env-secret", "key": "k"}}},
                         {"name": "B", "valueFrom": {"configMapKeyRef": {"name": "env-cm", "key": "k"}}}],
                 "envFrom": [{"secretRef": {"name": "from-secret"}}, {"configMapRef": {"name": "from-cm"}}]}],
    initContainers=[{"name": "i", "image": "i", "envFrom": [{"secretRef": {"name": "init-secret"}}]}],
    volumes=[
        {"name": "v1", "secret": {"secretName": "vol-secret"}},
        {"name": "v2", "configMap": {"name": "vol-cm"}},
        {"name": "v3", "persistentVolumeClaim": {"claimName": "claim1"}},
        {"name": "v4", "ephemeral": {"volumeClaimTemplate": {"spec": {"accessModes": ["ReadWriteOnce"]}}}},
        {"name": "v5", "projected": {"sources": [{"secret": {"name": "proj-secret"}}, {"configMap": {"name": "proj-cm"}},
                                                  {"serviceAccountToken": {"path": "t", "audience": "a"}}]}},
        {"name": "v6", "csi": {"driver": "d", "nodePublishSecretRef": {"name": "csi-secret"}}},
        {"name": "v7", "rbd": {"monitors": ["m"], "image": "i", "secretRef": {"name": "rbd-secret"}}},
    ],
    resourceClaims=[{"name": "rc1", "resourceClaimName": "claim-direct"}, {"name": "rc2", "resourceClaimTemplateName": "tmpl"}])
RICH["status"] = {"resourceClaimStatuses": [{"name": "rc2", "resourceClaimName": "claim-from-tmpl"}]}
OTHER = pod("other", "ns1", "node1", volumes=[{"name": "v", "secret": {"secretName": "other-secret"}},
                                              {"name": "p", "persistentVolumeClaim": {"claimName": "claim-other"}}],
            serviceAccountName="sa-other")
SHARED_A = pod("sh-a", "ns1", "node0", volumes=[{"name": "v", "secret": {"secretName": "shared"}}])
SHARED_B = pod("sh-b", "ns1", "node1", volumes=[{"name": "v", "secret": {"secretName": "shared"}}])
UNSCHED = pod("unsched", "ns1", "", volumes=[{"name": "v", "secret": {"secretName": "unsched-secret"}}])
NS2 = pod("rich", "ns2", "node1", volumes=[{"name": "v", "secret": {"secretName": "vol-secret"}}])

PV1 = {"apiVersion": "v1", "kind": "PersistentVolume", "metadata": {"name": "pv1", "uid": "pv1"},
       "spec": {"claimRef": {"namespace": "ns1", "name": "claim1"},
                "csi": {"driver": "d", "volumeHandle": "h", "nodePublishSecretRef": {"name": "pv-secret", "namespace": "ns-pv"},
                        "nodeStageSecretRef": {"name": "pv-stage", "namespace": "ns-pv"}}}}
PV_OTHER = {"apiVersion": "v1", "kind": "PersistentVolume", "metadata": {"name": "pv-other", "uid": "pv2"},
            "spec": {"claimRef": {"namespace": "ns1", "name": "claim-other"}, "csi": {"driver": "d", "volumeHandle": "h2"}}}
PV_UNBOUND = {"apiVersion": "v1", "kind": "PersistentVolume", "metadata": {"name": "pv-free", "uid": "pv3"}, "spec": {}}
VA0 = {"apiVersion": "storage.k8s.io/v1", "kind": "VolumeAttachment", "metadata": {"name": "va0"},
       "spec": {"attacher": "d", "nodeName": "node0", "source": {"persistentVolumeName": "pv1"}}}
VA1 = {"apiVersion": "storage.k8s.io/v1", "kind": "VolumeAttachment", "metadata": {"name": "va1"},
       "spec": {"attacher": "d", "nodeName": "node1", "source": {"persistentVolumeName": "pv-other"}}}
SL0 = {"apiVersion": "resource.k8s.io/v1", "kind": "ResourceSlice", "metadata": {"name": "slice0"},
       "spec": {"nodeName": "node0", "driver": "d", "pool": {"name": "p", "generation": 1, "resourceSliceCount": 1}}}
SL1 = {"apiVersion": "resource.k8s.io/v1", "kind": "ResourceSlice", "metadata": {"name": "slice1"},
       "spec": {"nodeName": "node1", "driver": "d", "pool": {"name": "p", "generation": 1, "resourceSliceCount": 1}}}

WORLDS = {
    "full": dict(pods=[RICH, OTHER, SHARED_A, SHARED_B, UNSCHED, NS2], pvs=[PV1, PV_OTHER, PV_UNBOUND],
                 attachments=[VA0, VA1], slices=[SL0, SL1]),
    "empty": dict(pods=[], pvs=[], attachments=[], slices=[]),
    "nopods": dict(pods=[], pvs=[PV1], attachments=[VA0], slices=[SL0]),
}

USERS = {
    "node0": ("system:node:node0", ["system:nodes"]),
    "node1": ("system:node:node1", ["system:nodes"]),
    "unregistered": ("system:node:nodeunregistered", ["system:nodes"]),
    "noname": ("system:node:", ["system:nodes"]),
    "nogroup": ("system:node:node0", ["system:authenticated"]),
    "nonode": ("alice", ["system:authenticated"]),
    "groupnoprefix": ("node0", ["system:nodes"]),
}

def A(verb="get", group="", resource="", name="", ns="", sub="", **kw):
    a = {"verb": verb, "apiGroup": group, "apiVersion": "v1", "resource": resource, "subresource": sub, "name": name,
         "namespace": ns, "path": "", "resourceRequest": True, "fieldSelector": [], "fieldSelectorErr": ""}
    a.update(kw); return a

REQS = {}
def req(id, a): REQS[id] = a
for v in ("get", "list", "watch", "create", "update", "delete"):
    for n in ("vol-secret", "env-secret", "from-secret", "init-secret", "pull-secret", "proj-secret", "csi-secret", "rbd-secret",
              "pv-secret", "pv-stage", "other-secret", "shared", "unsched-secret", "nosuch", ""):
        req(f"secret/{v}/{n or 'none'}", A(v, "", "secrets", n, "ns1"))
    req(f"secret/{v}/pv-secret-nspv", A(v, "", "secrets", "pv-secret", "ns-pv"))
    req(f"secret/{v}/vol-secret-ns2", A(v, "", "secrets", "vol-secret", "ns2"))
    for n in ("env-cm", "from-cm", "vol-cm", "proj-cm", "nosuch"):
        req(f"cm/{v}/{n}", A(v, "", "configmaps", n, "ns1"))
    for n in ("claim1", "claim-other", "nosuch", "rich-v4"):
        req(f"pvc/{v}/{n}", A(v, "", "persistentvolumeclaims", n, "ns1"))
        req(f"pvc-status/{v}/{n}", A(v, "", "persistentvolumeclaims", n, "ns1", sub="status"))
    for n in ("pv1", "pv-other", "pv-free", "nosuch"):
        req(f"pv/{v}/{n}", A(v, "", "persistentvolumes", n))
    for n in ("claim-direct", "claim-from-tmpl", "tmpl", "nosuch"):
        req(f"rc/{v}/{n}", A(v, "resource.k8s.io", "resourceclaims", n, "ns1"))
    for n in ("va0", "va1", "nosuch"):
        req(f"va/{v}/{n}", A(v, "storage.k8s.io", "volumeattachments", n))
    for n in ("sa1", "sa-other", "nosuch"):
        req(f"sa/{v}/{n}", A(v, "", "serviceaccounts", n, "ns1"))
        req(f"sa-token/{v}/{n}", A(v, "", "serviceaccounts", n, "ns1", sub="token"))
    for n in ("node0", "node1", "other", ""):
        req(f"lease/{v}/{n or 'none'}", A(v, "coordination.k8s.io", "leases", n, "kube-node-lease"))
    req(f"lease/{v}/node0-default-ns", A(v, "coordination.k8s.io", "leases", "node0", "default"))
    for n in ("node0", "node1", ""):
        req(f"csinode/{v}/{n or 'none'}", A(v, "storage.k8s.io", "csinodes", n))
        req(f"node/{v}/{n or 'none'}", A(v, "", "nodes", n))
        req(f"node-status/{v}/{n or 'none'}", A(v, "", "nodes", n, sub="status"))
    for n in ("slice0", "slice1", "nosuch", ""):
        req(f"slice/{v}/{n or 'none'}", A(v, "resource.k8s.io", "resourceslices", n))
    for n in ("rich", "other", "nosuch", ""):
        req(f"pod/{v}/{n or 'none'}", A(v, "", "pods", n, "ns1"))
        for sub in ("status", "eviction", "binding", "exec"):
            req(f"pod-{sub}/{v}/{n or 'none'}", A(v, "", "pods", n, "ns1", sub=sub))
    req(f"pcr/{v}", A(v, "certificates.k8s.io", "podcertificaterequests", "x", "ns1"))
    req(f"static-events/{v}", A(v, "", "events", "", "ns1"))
    req(f"static-endpoints/{v}", A(v, "", "endpoints", "", "ns1"))
    req(f"static-services/{v}", A(v, "", "services", "", ""))
    req(f"static-csidrivers/{v}", A(v, "storage.k8s.io", "csidrivers", "", ""))
    req(f"static-runtimeclasses/{v}", A(v, "node.k8s.io", "runtimeclasses", "", ""))
    req(f"static-ctb/{v}", A(v, "certificates.k8s.io", "clustertrustbundles", "", ""))
    req(f"static-csr/{v}", A(v, "certificates.k8s.io", "certificatesigningrequests", "", ""))
    req(f"static-csr-nodeclient/{v}", A(v, "certificates.k8s.io", "certificatesigningrequests/nodeclient", "", ""))
    req(f"static-tokenreview/{v}", A(v, "authentication.k8s.io", "tokenreviews", "", ""))
    req(f"static-sar/{v}", A(v, "authorization.k8s.io", "subjectaccessreviews", "", ""))
    req(f"static-deploy/{v}", A(v, "apps", "deployments", "d", "ns1"))
    req(f"static-pvc-star/{v}", A(v, "", "persistentvolumeclaims", "", "ns1"))
    req(f"nonresource/{v}", A(v, "", "", "", "", resourceRequest=False, path="/healthz", apiVersion=""))
    req(f"nonresource-api/{v}", A(v, "", "", "", "", resourceRequest=False, path="/api", apiVersion=""))

# Field selector forms for list/watch of pods and nodes.
def fs(field, op, value): return {"field": field, "op": op, "value": value}
SELS = {
    "own": [fs("spec.nodeName", "=", "node0")],
    "other": [fs("spec.nodeName", "=", "node1")],
    "neq": [fs("spec.nodeName", "!=", "node0")],
    "wrongfield": [fs("metadata.name", "=", "rich")],
    "two": [fs("status.phase", "=", "Running"), fs("spec.nodeName", "=", "node0")],
    "none": [],
}
for v in ("list", "watch", "get"):
    for sn, sel in SELS.items():
        req(f"podsel/{v}/{sn}", A(v, "", "pods", "", "ns1", fieldSelector=sel))
        req(f"podsel-name/{v}/{sn}", A(v, "", "pods", "rich", "ns1", fieldSelector=sel))
        req(f"podsel-name-other/{v}/{sn}", A(v, "", "pods", "other", "ns1", fieldSelector=sel))
    req(f"podsel/{v}/parse-err", A(v, "", "pods", "", "ns1", fieldSelectorErr="bad selector"))

# Each world x user x request, but keep the corpus bounded: all requests for the
# main users in the full world; a spread for the others.
for wn, w in WORLDS.items():
    for un, (u, g) in USERS.items():
        full = (wn == "full" and un in ("node0", "node1")) or (wn == "empty" and un == "node0")
        for rn, a in REQS.items():
            if not full and not (rn.split("/")[0] in ("secret", "pod", "node", "lease", "pv", "sa-token", "slice", "static-events", "nonresource")
                                  and rn.endswith(("/get", "/get/vol-secret", "/get/rich", "/get/node0", "/get/pv1", "/get/sa1", "/get/slice0", "/get/node0-default-ns"))):
                continue
            cases.append({"id": f"{wn}/{un}/{rn}", **copy.deepcopy(w), "user": u, "groups": g, "attrs": a})

json.dump(cases, open(sys.argv[1], "w"), indent=1, sort_keys=True)
print(len(cases), "cases")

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


# ---- Event-sequence scenarios: informer add/update/delete replayed through the
# real graphPopulator handlers (graph_populator.go), then probed. ----
def step(kind, op, obj, old=None):
    d = {"kind": kind, "op": op, "obj": obj}
    if old is not None:
        d["old"] = old
    return d

def with_(o, **kw):
    o = copy.deepcopy(o)
    for k, v in kw.items():
        if k in ("nodeName", "volumes", "containers", "ephemeralContainers", "serviceAccountName", "resourceClaims"):
            o["spec"][k] = v
        elif k == "uid":
            o["metadata"]["uid"] = v
        elif k == "status":
            o["status"] = v
        elif k == "claimRef":
            o["spec"]["claimRef"] = v
        elif k == "csi":
            o["spec"]["csi"] = v
        elif k == "attNode":
            o["spec"]["nodeName"] = v
        elif k == "sliceNode":
            o["spec"]["nodeName"] = v
    return o

def vol(secret): return [{"name": "v", "secret": {"secretName": secret}}]
P1 = pod("p1", "ns1", "node0", volumes=vol("s-a"))
P1_NODE1 = with_(P1, nodeName="node1")
P1_NEWSECRET = with_(P1, volumes=vol("s-b"))
P1_NEWUID = with_(P1, uid="uid-new", volumes=vol("s-b"))
P1_EPH = with_(P1, volumes=vol("s-b"), ephemeralContainers=[{"name": "e", "image": "i", "env": [{"name": "X", "valueFrom": {"secretKeyRef": {"name": "s-eph", "key": "k"}}}]}])
P1_EPH_SAME = with_(P1, ephemeralContainers=[{"name": "e", "image": "i"}])
P2 = pod("p2", "ns1", "node0", volumes=vol("s-a"))
P_RC = pod("prc", "ns1", "node0", resourceClaims=[{"name": "rc", "resourceClaimTemplateName": "tmpl"}])
P_RC_STATUS = with_(P_RC, status={"resourceClaimStatuses": [{"name": "rc", "resourceClaimName": "gen-claim"}]})
P_NONODE = pod("pn", "ns1", "", volumes=vol("s-a"))
P_NONODE_BOUND = with_(P_NONODE, nodeName="node0")
PV1_MOVED = with_(PV1, claimRef={"namespace": "ns1", "name": "claim-moved"})
PV1_NOREF = with_(PV1, claimRef=None)
VA0_NODE1 = with_(VA0, attNode="node1")
SL0_NODE1 = with_(SL0, sliceNode="node1")
PCR0 = {"apiVersion": "certificates.k8s.io/v1beta1", "kind": "PodCertificateRequest",
        "metadata": {"name": "pcr0", "namespace": "ns1"},
        "spec": {"nodeName": "node0", "podName": "p1", "podUID": "u", "serviceAccountName": "sa1", "serviceAccountUID": "su",
                 "signerName": "example.com/s", "pkixPublicKey": "AA==", "proofOfPossession": "AA=="}}

SCEN = {
    "pod-add-delete": [step("pod", "add", P1), step("pod", "delete", P1)],
    "pod-add-only": [step("pod", "add", P1)],
    "pod-add-update-node": [step("pod", "add", P1), step("pod", "update", P1_NODE1, P1)],
    "pod-update-secret-skipped": [step("pod", "add", P1), step("pod", "update", P1_NEWSECRET, P1)],
    "pod-update-uid": [step("pod", "add", P1), step("pod", "update", P1_NEWUID, P1)],
    "pod-update-ephemeral": [step("pod", "add", P1), step("pod", "update", P1_EPH, P1)],
    "pod-update-ephemeral-same-count": [step("pod", "add", P1_EPH_SAME), step("pod", "update", with_(P1_EPH_SAME, volumes=vol("s-b")), P1_EPH_SAME)],
    "pod-update-claim-status": [step("pod", "add", P_RC), step("pod", "update", P_RC_STATUS, P_RC)],
    "pod-update-claim-status-same": [step("pod", "add", P_RC_STATUS), step("pod", "update", with_(P_RC_STATUS, volumes=vol("s-b")), P_RC_STATUS)],
    "pod-nonode-then-bound": [step("pod", "add", P_NONODE), step("pod", "update", P_NONODE_BOUND, P_NONODE)],
    "pod-nonode-delete": [step("pod", "add", P_NONODE), step("pod", "delete", P_NONODE)],
    "pod-delete-unknown": [step("pod", "delete", P1)],
    "pod-shared-secret-delete-one": [step("pod", "add", P1), step("pod", "add", P2), step("pod", "delete", P1)],
    "pod-shared-secret-delete-both": [step("pod", "add", P1), step("pod", "add", P2), step("pod", "delete", P1), step("pod", "delete", P2)],
    "pod-readd-after-delete": [step("pod", "add", P1), step("pod", "delete", P1), step("pod", "add", P1_NEWSECRET)],
    "pv-add": [step("pv", "add", PV1)],
    "pv-update-claim": [step("pv", "add", PV1), step("pv", "update", PV1_MOVED, PV1)],
    "pv-update-noref": [step("pv", "add", PV1), step("pv", "update", PV1_NOREF, PV1)],
    "pv-add-delete": [step("pv", "add", PV1), step("pv", "delete", PV1)],
    "pod-pv-delete-pv": [step("pod", "add", RICH), step("pv", "add", PV1), step("pv", "delete", PV1)],
    "pod-pv-pv-after-pod": [step("pv", "add", PV1), step("pod", "add", RICH)],
    "pod-pv-delete-pod": [step("pod", "add", RICH), step("pv", "add", PV1), step("pod", "delete", RICH)],
    "va-add": [step("va", "add", VA0)],
    "va-update-node": [step("va", "add", VA0), step("va", "update", VA0_NODE1, VA0)],
    "va-update-same-node": [step("va", "add", VA0), step("va", "update", VA0, VA0)],
    "va-add-delete": [step("va", "add", VA0), step("va", "delete", VA0)],
    "va-with-pv-moved": [step("pv", "add", PV1), step("va", "add", VA0), step("va", "update", VA0_NODE1, VA0)],
    "slice-add": [step("slice", "add", SL0)],
    "slice-add-delete": [step("slice", "add", SL0), step("slice", "delete", SL0)],
    "slice-update-ignored": [step("slice", "add", SL0), step("slice", "update", SL0_NODE1, SL0)],
    "slice-delete-unknown": [step("slice", "delete", SL0)],
    "pcr-add": [step("pcr", "add", PCR0)],
    "pcr-add-delete": [step("pcr", "add", PCR0), step("pcr", "delete", PCR0)],
    "pcr-update-ignored": [step("pcr", "add", PCR0), step("pcr", "update", with_(PCR0), PCR0)],
    "all-delete": [step("pod", "add", RICH), step("pv", "add", PV1), step("va", "add", VA0), step("slice", "add", SL0),
                   step("pod", "delete", RICH), step("pv", "delete", PV1), step("va", "delete", VA0), step("slice", "delete", SL0)],
}
PROBES = {
    "secret-s-a": A("get", "", "secrets", "s-a", "ns1"),
    "secret-s-b": A("get", "", "secrets", "s-b", "ns1"),
    "secret-s-eph": A("get", "", "secrets", "s-eph", "ns1"),
    "secret-vol": A("get", "", "secrets", "vol-secret", "ns1"),
    "secret-pv": A("get", "", "secrets", "pv-secret", "ns-pv"),
    "pvc-claim1": A("get", "", "persistentvolumeclaims", "claim1", "ns1"),
    "pvc-moved": A("get", "", "persistentvolumeclaims", "claim-moved", "ns1"),
    "pv1": A("get", "", "persistentvolumes", "pv1"),
    "rc-gen": A("get", "resource.k8s.io", "resourceclaims", "gen-claim", "ns1"),
    "rc-tmpl": A("get", "resource.k8s.io", "resourceclaims", "tmpl", "ns1"),
    "va0": A("get", "storage.k8s.io", "volumeattachments", "va0"),
    "slice0": A("get", "resource.k8s.io", "resourceslices", "slice0"),
    "pod-p1": A("get", "", "pods", "p1", "ns1"),
    "pod-pn": A("get", "", "pods", "pn", "ns1"),
    "pcr0": A("get", "certificates.k8s.io", "podcertificaterequests", "pcr0", "ns1"),
    "pcr-list-own": A("list", "certificates.k8s.io", "podcertificaterequests", "", "ns1", fieldSelector=[fs("spec.nodeName", "=", "node0")]),
    "pcr-list-bare": A("list", "certificates.k8s.io", "podcertificaterequests", "", "ns1"),
    "pcr-create": A("create", "certificates.k8s.io", "podcertificaterequests", "", "ns1"),
    "pcr-status": A("get", "certificates.k8s.io", "podcertificaterequests", "pcr0", "ns1", sub="status"),
    "sa-token": A("get", "", "serviceaccounts", "sa1", "ns1", sub="token"),
    "sa-get": A("get", "", "serviceaccounts", "sa1", "ns1"),
}
for sn, steps in SCEN.items():
    for gate in (False, True):
        if gate is False and not sn.startswith("pcr") and sn not in ("pod-add-only",):
            pass
        if gate and not (sn.startswith("pcr") or sn in ("pod-add-only", "pod-add-update-node")):
            continue
        for un in ("node0", "node1"):
            u, g = USERS[un]
            for pn, a in PROBES.items():
                cases.append({"id": f"steps/{sn}/{'gate' if gate else 'nogate'}/{un}/{pn}",
                              "pods": [], "pvs": [], "attachments": [], "slices": [],
                              "steps": copy.deepcopy(steps), "pcrGate": gate,
                              "user": u, "groups": g, "attrs": a})

# RulesFor: node identities report incomplete + an error; everyone else none.
for un, (u, g) in USERS.items():
    for ns in ("", "ns1"):
        cases.append({"id": f"rules/{un}/{ns or 'none'}", "pods": [], "pvs": [], "attachments": [], "slices": [],
                      "rules": True, "user": u, "groups": g, "attrs": A("get", "", "pods", "p", ns)})

json.dump(cases, open(sys.argv[1], "w"), separators=(",", ":"), sort_keys=True)
print(len(cases), "cases")

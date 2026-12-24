#!/usr/bin/env python3
"""Deterministically write cases.json: plugin x (pod, nodes, running pods)."""
import json, random, sys

def node(name, labels=None, taints=None, unsched=False, cpu="4", mem="8Gi", pods="110", extra=None):
    l = {"kubernetes.io/hostname": name}
    l.update(labels or {})
    alloc = {"cpu": cpu, "memory": mem, "pods": pods, "ephemeral-storage": "100Gi"}
    alloc.update(extra or {})
    n = {"metadata": {"name": name, "labels": l},
         "spec": {}, "status": {"allocatable": alloc, "capacity": dict(alloc)}}
    if taints: n["spec"]["taints"] = taints
    if unsched: n["spec"]["unschedulable"] = True
    return n

NODES = [
  node("n1", {"zone": "a", "disk": "ssd", "gen": "5"}),
  node("n2", {"zone": "b", "disk": "hdd", "gen": "3"}, taints=[{"key": "dedicated", "value": "gpu", "effect": "NoSchedule"}]),
  node("n3", {"zone": "a"}, unsched=True),
  node("n4", {"zone": "c", "gen": "7"}, taints=[{"key": "soft", "value": "x", "effect": "PreferNoSchedule"}, {"key": "soft2", "effect": "PreferNoSchedule"}]),
  node("n5", {"zone": "b", "rack": "r1", "gen": "10"}, cpu="8", mem="16Gi"),
  node("n6", {"zone": "c"}, cpu="1", mem="1Gi", pods="2", extra={"example.com/foo": "2", "hugepages-2Mi": "1Gi"}),
  node("n7", {"zone": "a"}, taints=[{"key": "evict", "effect": "NoExecute"}]),
  node("n8", {}, cpu="2", mem="4Gi"),
]

def ctr(name="c", cpu=None, mem=None, ports=None, extra=None, limits=None, image="busybox"):
    r = {}
    if cpu: r["cpu"] = cpu
    if mem: r["memory"] = mem
    r.update(extra or {})
    c = {"name": name, "image": image}
    if r or limits:
        c["resources"] = {}
        if r: c["resources"]["requests"] = r
        if limits: c["resources"]["limits"] = limits
    if ports: c["ports"] = ports
    return c

def pod(name="p", containers=None, **spec):
    s = {"containers": containers or [ctr()]}
    s.update(spec)
    return {"metadata": {"name": name, "namespace": "default", "uid": name + "-uid"}, "spec": s}

def running(name, node_name, containers=None, **spec):
    p = pod(name, containers, **spec)
    p["spec"]["nodeName"] = node_name
    return p

RUNNING = [
  running("r1", "n1", [ctr(cpu="2", mem="4Gi", ports=[{"containerPort": 80, "hostPort": 8080, "protocol": "TCP"}])]),
  running("r2", "n5", [ctr(cpu="1", mem="1Gi", ports=[{"containerPort": 80, "hostPort": 9090, "hostIP": "10.0.0.1", "protocol": "UDP"}])]),
  running("r3", "n6", [ctr(cpu="500m", mem="256Mi")]),
  running("r4", "n6", [ctr(cpu="100m", mem="100Mi")]),
  running("r5", "n8", [ctr(cpu="1500m", mem="3Gi")]),
]

cases = []
def add(plugin, id, p, args=None, nodes=None, pods=None):
    cases.append({"id": f"{plugin}/{id}", "plugin": plugin, "pod": p,
                  "nodes": NODES if nodes is None else nodes, "pods": RUNNING if pods is None else pods,
                  "args": args or {}})

# ---- NodeUnschedulable
P = "NodeUnschedulable"
add(P, "plain", pod())
add(P, "tolerates", pod(tolerations=[{"key": "node.kubernetes.io/unschedulable", "operator": "Exists", "effect": "NoSchedule"}]))
add(P, "tolerates-nokey-exists", pod(tolerations=[{"operator": "Exists"}]))
add(P, "tolerates-wrong-effect", pod(tolerations=[{"key": "node.kubernetes.io/unschedulable", "operator": "Exists", "effect": "NoExecute"}]))
add(P, "tolerates-equal", pod(tolerations=[{"key": "node.kubernetes.io/unschedulable", "operator": "Equal", "value": "", "effect": "NoSchedule"}]))
add(P, "tolerates-equal-value", pod(tolerations=[{"key": "node.kubernetes.io/unschedulable", "operator": "Equal", "value": "x", "effect": "NoSchedule"}]))
add(P, "tolerates-no-effect", pod(tolerations=[{"key": "node.kubernetes.io/unschedulable", "operator": "Exists"}]))

# ---- NodeName
P = "NodeName"
for n in ["", "n1", "n3", "zzz"]:
    add(P, "node-" + (n or "empty"), pod(nodeName=n) if n else pod())

# ---- TaintToleration
P = "TaintToleration"
def tol(**k): return k
tcases = {
 "none": [],
 "gpu-equal": [tol(key="dedicated", operator="Equal", value="gpu", effect="NoSchedule")],
 "gpu-exists": [tol(key="dedicated", operator="Exists")],
 "gpu-wrong-value": [tol(key="dedicated", operator="Equal", value="cpu", effect="NoSchedule")],
 "gpu-wrong-effect": [tol(key="dedicated", operator="Exists", effect="NoExecute")],
 "all-exists": [tol(operator="Exists")],
 "all-exists-noschedule": [tol(operator="Exists", effect="NoSchedule")],
 "evict": [tol(key="evict", operator="Exists", effect="NoExecute")],
 "evict-seconds": [tol(key="evict", operator="Exists", effect="NoExecute", tolerationSeconds=30)],
 "soft": [tol(key="soft", operator="Equal", value="x", effect="PreferNoSchedule")],
 "soft-both": [tol(key="soft", operator="Exists"), tol(key="soft2", operator="Exists")],
 "empty-operator": [tol(key="dedicated", value="gpu", effect="NoSchedule")],
 "empty-effect-matches-all": [tol(key="soft", operator="Exists", effect="")],
 "gt-op": [tol(key="dedicated", operator="Gt", value="1", effect="NoSchedule")],
 "lt-op": [tol(key="soft", operator="Lt", value="9")],
 "bad-op": [tol(key="dedicated", operator="Foo")],
 "exists-with-value": [tol(key="dedicated", operator="Exists", value="gpu", effect="NoSchedule")],
 "key-empty-equal": [tol(key="", operator="Equal", value="x")],
}
for k, t in tcases.items():
    add(P, k, pod(tolerations=t) if t else pod())
# numeric comparison taints (TaintTolerationComparisonOperators)
NUM = [node("m1", taints=[{"key": "level", "value": "5", "effect": "NoSchedule"}]),
       node("m2", taints=[{"key": "level", "value": "abc", "effect": "NoSchedule"}]),
       node("m3", taints=[{"key": "level", "value": "10", "effect": "NoSchedule"}]),
       node("m4", taints=[{"key": "level", "value": "-3", "effect": "NoSchedule"}]),
       node("m5", taints=[{"key": "level", "value": "5.5", "effect": "NoSchedule"}]),
       node("m6", taints=[{"key": "level", "value": "05", "effect": "NoSchedule"}])]
for op in ["Gt", "Lt", "Equal", "Exists"]:
    for v in ["5", "4", "abc", "9223372036854775807", "-4"]:
        add(P, f"numeric-{op}-{v}", pod(tolerations=[tol(key="level", operator=op, value=v, effect="NoSchedule")]), nodes=NUM)

# ---- NodeAffinity
P = "NodeAffinity"
def req(*terms): return {"nodeAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": list(terms)}}}
def me(k, op, vals=None): 
    d = {"key": k, "operator": op}
    if vals is not None: d["values"] = vals
    return d
def term(*exprs, fields=None):
    t = {}
    if exprs: t["matchExpressions"] = list(exprs)
    if fields: t["matchFields"] = list(fields)
    return t
def pref(w, *exprs, fields=None):
    return {"weight": w, "preference": term(*exprs, fields=fields)}
def prefs(*ps): return {"nodeAffinity": {"preferredDuringSchedulingIgnoredDuringExecution": list(ps)}}
aff = {
 "nodeselector-match": pod(nodeSelector={"zone": "a"}),
 "nodeselector-two": pod(nodeSelector={"zone": "a", "disk": "ssd"}),
 "nodeselector-nomatch": pod(nodeSelector={"zone": "zzz"}),
 "nodeselector-empty-value": pod(nodeSelector={"zone": ""}),
 "in": pod(affinity=req(term(me("zone", "In", ["a", "b"])))),
 "notin": pod(affinity=req(term(me("zone", "NotIn", ["a"])))),
 "notin-missing-key": pod(affinity=req(term(me("rack", "NotIn", ["r1"])))),
 "exists": pod(affinity=req(term(me("rack", "Exists")))),
 "doesnotexist": pod(affinity=req(term(me("rack", "DoesNotExist")))),
 "gt": pod(affinity=req(term(me("gen", "Gt", ["4"])))),
 "lt": pod(affinity=req(term(me("gen", "Lt", ["8"])))),
 "gt-nonnumeric-value": pod(affinity=req(term(me("gen", "Gt", ["x"])))),
 "gt-two-values": pod(affinity=req(term(me("gen", "Gt", ["1", "2"])))),
 "gt-nonnumeric-label": pod(affinity=req(term(me("zone", "Gt", ["1"])))),
 "in-no-values": pod(affinity=req(term(me("zone", "In", [])))),
 "exists-with-values": pod(affinity=req(term(me("zone", "Exists", ["a"])))),
 "bad-operator": pod(affinity=req(term(me("zone", "Foo", ["a"])))),
 "two-terms-or": pod(affinity=req(term(me("zone", "In", ["a"])), term(me("rack", "Exists")))),
 "term-and": pod(affinity=req(term(me("zone", "In", ["a"]), me("disk", "In", ["ssd"])))),
 "empty-term": pod(affinity=req(term())),
 "empty-terms-list": pod(affinity=req()),
 "match-fields-name": pod(affinity=req(term(fields=[me("metadata.name", "In", ["n1", "n5"])]))),
 "match-fields-name-single": pod(affinity=req(term(fields=[me("metadata.name", "In", ["n5"])]))),
 "match-fields-name-notin": pod(affinity=req(term(fields=[me("metadata.name", "NotIn", ["n1"])]))),
 "match-fields-bad-key": pod(affinity=req(term(fields=[me("metadata.labels", "In", ["x"])]))),
 "match-fields-and-expr": pod(affinity=req(term(me("zone", "In", ["b"]), fields=[me("metadata.name", "In", ["n5", "n2"])]))),
 "match-fields-two-terms": pod(affinity=req(term(fields=[me("metadata.name", "In", ["n1"])]), term(fields=[me("metadata.name", "In", ["n8"])]))),
 "selector-and-affinity": pod(nodeSelector={"zone": "a"}, affinity=req(term(me("disk", "In", ["ssd"])))),
 "pref-one": pod(affinity=prefs(pref(10, me("zone", "In", ["a"])))),
 "pref-weights": pod(affinity=prefs(pref(10, me("zone", "In", ["a"])), pref(30, me("disk", "In", ["ssd"])), pref(5, me("gen", "Gt", ["6"])))),
 "pref-none-match": pod(affinity=prefs(pref(10, me("zone", "In", ["zzz"])))),
 "pref-empty-term": pod(affinity=prefs(pref(10))),
 "pref-fields": pod(affinity=prefs(pref(7, fields=[me("metadata.name", "In", ["n8"])]))),
 "pref-zero-weight": pod(affinity=prefs(pref(0, me("zone", "In", ["a"])))),
 "pref-and-req": pod(affinity={"nodeAffinity": {**req(term(me("zone", "In", ["a", "b"])))["nodeAffinity"], **prefs(pref(50, me("disk", "In", ["ssd"])))["nodeAffinity"]}}),
 "pref-big-weights": pod(affinity=prefs(pref(100, me("zone", "In", ["a"])), pref(100, me("zone", "In", ["b"])), pref(100, me("gen", "Exists")))),
 "no-affinity": pod(),
}
for k, p in aff.items():
    add(P, k, p)
ADDED = {"addedAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": [term(me("zone", "In", ["a", "b"]))]},
         "preferredDuringSchedulingIgnoredDuringExecution": [pref(20, me("disk", "In", ["ssd"]))]}}
add(P, "added-only", pod(), args=ADDED)
add(P, "added-plus-pod", pod(nodeSelector={"zone": "b"}), args=ADDED)
add(P, "added-plus-pod-affinity", pod(affinity=prefs(pref(5, me("gen", "Gt", ["6"])))), args=ADDED)
add(P, "added-fields", pod(), args={"addedAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": [term(fields=[me("metadata.name", "In", ["n1"])])]}}})
# PreScore parse errors (#4814): getPodPreferredNodeAffinity -> NewPreferredSchedulingTerms
# fails, which is an Error status from PreScore (not a silent non-match).
bad = {
 "bad-operator": pod(affinity=prefs(pref(10, me("zone", "Foo", ["a"])))),
 "exists-with-values": pod(affinity=prefs(pref(10, me("zone", "Exists", ["a"])))),
 "gt-two-values": pod(affinity=prefs(pref(10, me("gen", "Gt", ["1", "2"])))),
 "gt-nonnumeric": pod(affinity=prefs(pref(10, me("gen", "Gt", ["x"])))),
 "in-no-values": pod(affinity=prefs(pref(10, me("zone", "In", [])))),
 "in-absent-values": pod(affinity=prefs(pref(10, me("zone", "In")))),
 "bad-key": pod(affinity=prefs(pref(10, me("bad key!", "In", ["a"])))),
 "bad-value": pod(affinity=prefs(pref(10, me("zone", "In", ["a b"])))),
 "fields-two-values": pod(affinity=prefs(pref(10, fields=[me("metadata.name", "In", ["n1", "n2"])]))),
 "fields-no-values": pod(affinity=prefs(pref(10, fields=[me("metadata.name", "In")]))),
 "fields-bad-operator": pod(affinity=prefs(pref(10, fields=[me("metadata.name", "Exists")]))),
 "second-term-bad": pod(affinity=prefs(pref(10, me("zone", "In", ["a"])), pref(5, me("zone", "Foo", ["a"])))),
 "two-bad-terms": pod(affinity=prefs(pref(10, me("zone", "Foo", ["a"])), pref(5, me("gen", "Gt", ["x"])))),
 "two-bad-in-one-term": pod(affinity=prefs(pref(10, me("zone", "Foo", ["a"]), me("gen", "Exists", ["1"])))),
 "expr-and-field-bad": pod(affinity=prefs(pref(10, me("zone", "Foo"), fields=[me("metadata.name", "Exists")]))),
 "zero-weight-bad-skipped": pod(affinity=prefs(pref(0, me("zone", "Foo", ["a"])), pref(10, me("zone", "In", ["a"])))),
 "empty-term-skipped": pod(affinity=prefs(pref(10), pref(10, me("zone", "In", ["a"])))),
 "empty-prefs-list": pod(affinity=prefs()),
 "bad-required-good-pref": pod(affinity={"nodeAffinity": {**req(term(me("zone", "Foo", ["a"])))["nodeAffinity"], **prefs(pref(10, me("zone", "In", ["a"])))["nodeAffinity"]}}),
}
for k, p in bad.items():
    add(P, "prescore-" + k, p)

# ---- NodePorts
P = "NodePorts"
def hp(port, proto="TCP", ip=None):
    d = {"containerPort": port, "hostPort": port, "protocol": proto}
    if ip: d["hostIP"] = ip
    return d
ports = {
 "none": pod(),
 "free": pod(containers=[ctr(ports=[hp(7000)])]),
 "conflict-tcp": pod(containers=[ctr(ports=[hp(8080)])]),
 "other-proto": pod(containers=[ctr(ports=[hp(8080, "UDP")])]),
 "udp-conflict": pod(containers=[ctr(ports=[hp(9090, "UDP")])]),
 "udp-conflict-specific-ip": pod(containers=[ctr(ports=[hp(9090, "UDP", "10.0.0.1")])]),
 "udp-other-ip": pod(containers=[ctr(ports=[hp(9090, "UDP", "10.0.0.2")])]),
 "wildcard-vs-specific": pod(containers=[ctr(ports=[hp(9090, "UDP", "0.0.0.0")])]),
 "tcp-specific-vs-wildcard": pod(containers=[ctr(ports=[hp(8080, "TCP", "10.1.1.1")])]),
 "no-host-port": pod(containers=[ctr(ports=[{"containerPort": 8080, "protocol": "TCP"}])]),
 "two-containers": pod(containers=[ctr("a", ports=[hp(7001)]), ctr("b", ports=[hp(8080)])]),
 "init-container": pod(containers=[ctr()], initContainers=[ctr("i", ports=[hp(8080)])]),
 "default-proto": pod(containers=[ctr(ports=[{"containerPort": 8080, "hostPort": 8080}])]),
 "ipv6": pod(containers=[ctr(ports=[hp(8080, "TCP", "::1")])]),
 "sctp": pod(containers=[ctr(ports=[hp(8080, "SCTP")])]),
}
for k, p in ports.items(): add(P, k, p)

# ---- NodeResourcesFit
P = "NodeResourcesFit"
fit = {
 "empty": pod(containers=[ctr()]),
 "small": pod(containers=[ctr(cpu="100m", mem="100Mi")]),
 "cpu-3": pod(containers=[ctr(cpu="3", mem="1Gi")]),
 "cpu-fits-n1-after-r1": pod(containers=[ctr(cpu="2", mem="4Gi")]),
 "cpu-too-big": pod(containers=[ctr(cpu="9")]),
 "mem-too-big": pod(containers=[ctr(mem="20Gi")]),
 "both-too-big": pod(containers=[ctr(cpu="9", mem="20Gi")]),
 "extended-ok": pod(containers=[ctr(extra={"example.com/foo": "1"})]),
 "extended-too-many": pod(containers=[ctr(extra={"example.com/foo": "3"})]),
 "extended-absent": pod(containers=[ctr(extra={"example.com/bar": "1"})]),
 "hugepages": pod(containers=[ctr(extra={"hugepages-2Mi": "512Mi"})]),
 "hugepages-too-big": pod(containers=[ctr(extra={"hugepages-2Mi": "2Gi"})]),
 "ephemeral": pod(containers=[ctr(extra={"ephemeral-storage": "50Gi"})]),
 "ephemeral-too-big": pod(containers=[ctr(extra={"ephemeral-storage": "200Gi"})]),
 "two-containers-sum": pod(containers=[ctr("a", cpu="1", mem="1Gi"), ctr("b", cpu="1", mem="1Gi")]),
 "init-larger": pod(containers=[ctr(cpu="500m")], initContainers=[ctr("i", cpu="3")]),
 "init-sum-smaller": pod(containers=[ctr(cpu="1")], initContainers=[ctr("i", cpu="500m")]),
 "overhead": pod(containers=[ctr(cpu="500m")], overhead={"cpu": "1", "memory": "1Gi"}),
 "overhead-too-big": pod(containers=[ctr(cpu="500m")], overhead={"cpu": "4"}),
 "limits-only": pod(containers=[ctr(limits={"cpu": "2", "memory": "1Gi"})]),
 "sidecar": pod(containers=[ctr(cpu="1")], initContainers=[{**ctr("sc", cpu="1"), "restartPolicy": "Always"}]),
 "sidecar-then-init": pod(containers=[ctr(cpu="500m")], initContainers=[{**ctr("sc", cpu="1"), "restartPolicy": "Always"}, ctr("i", cpu="2")]),
 "pod-level": pod(containers=[ctr(cpu="100m")], resources={"requests": {"cpu": "3", "memory": "2Gi"}}),
 "fractional-mem": pod(containers=[ctr(mem="1500Mi")]),
 "pods-count": pod(containers=[ctr()]),
}
for k, p in fit.items():
    add(P, k, p)
    if k in ("empty", "small", "cpu-3", "two-containers-sum", "init-larger", "sidecar", "overhead", "limits-only", "fractional-mem"):
        add(P, k + "/most", p, args={"strategy": "MostAllocated"})
P2 = "NodeResourcesBalancedAllocation"
for k, p in fit.items():
    if k in ("empty", "small", "cpu-3", "cpu-fits-n1-after-r1", "two-containers-sum", "init-larger", "sidecar", "overhead", "limits-only", "mem-too-big", "fractional-mem", "extended-ok"):
        add(P2, k, p)

# ---- seeded random combos
rnd = random.Random(20260702)
def rand_tols():
    pool = [tol(key="dedicated", operator="Equal", value="gpu", effect="NoSchedule"), tol(key="dedicated", operator="Exists"),
            tol(key="soft", operator="Exists", effect="PreferNoSchedule"), tol(key="evict", operator="Exists"),
            tol(operator="Exists"), tol(key="soft2", operator="Exists"), tol(key="node.kubernetes.io/unschedulable", operator="Exists")]
    return rnd.sample(pool, rnd.randint(0, 3))
for i in range(25):
    add("TaintToleration", f"rand-{i}", pod(tolerations=rand_tols()))
    add("NodeUnschedulable", f"rand-{i}", pod(tolerations=rand_tols()))
keys = [("zone", ["a", "b", "c"]), ("disk", ["ssd", "hdd"]), ("gen", ["3", "5", "7", "10"]), ("rack", ["r1"])]
def rand_expr():
    k, vs = rnd.choice(keys)
    op = rnd.choice(["In", "NotIn", "Exists", "DoesNotExist", "Gt", "Lt"])
    if op in ("Exists", "DoesNotExist"): return me(k, op)
    if op in ("Gt", "Lt"): return me("gen", op, [rnd.choice(["3", "5", "7", "9"])])
    return me(k, op, rnd.sample(vs, rnd.randint(1, len(vs))))
for i in range(40):
    a = {}
    if rnd.random() < .7:
        a = req(*[term(*[rand_expr() for _ in range(rnd.randint(1, 2))]) for _ in range(rnd.randint(1, 2))])
    if rnd.random() < .6:
        pr = prefs(*[pref(rnd.randint(1, 100), *[rand_expr() for _ in range(rnd.randint(1, 2))]) for _ in range(rnd.randint(1, 3))])
        a.setdefault("nodeAffinity", {}).update(pr["nodeAffinity"])
    ns = {}
    if rnd.random() < .2: ns = {"zone": rnd.choice(["a", "b", "c"])}
    add("NodeAffinity", f"rand-{i}", pod(affinity=a, nodeSelector=ns) if (a or ns) else pod())
for i in range(40):
    cs = [ctr(f"c{j}", cpu=rnd.choice([None, "100m", "500m", "1", "1500m", "3"]), mem=rnd.choice([None, "128Mi", "1Gi", "3Gi", "6Gi"])) for j in range(rnd.randint(1, 3))]
    inits = [ctr("i", cpu=rnd.choice(["200m", "2"]))] if rnd.random() < .3 else []
    spec = {"initContainers": inits} if inits else {}
    if rnd.random() < .2: spec["overhead"] = {"cpu": rnd.choice(["100m", "1"])}
    p = pod(containers=cs, **spec)
    add("NodeResourcesFit", f"rand-{i}", p, args={"strategy": rnd.choice(["LeastAllocated", "MostAllocated"])})
    if i % 2 == 0: add("NodeResourcesBalancedAllocation", f"rand-{i}", p)
for i in range(20):
    ps = [hp(rnd.choice([8080, 9090, 7000]), rnd.choice(["TCP", "UDP"]), rnd.choice([None, "10.0.0.1", "0.0.0.0", "10.0.0.2"])) for _ in range(rnd.randint(1, 3))]
    add("NodePorts", f"rand-{i}", pod(containers=[ctr(ports=ps)]))


# =====================================================================
# Handle-based plugins: ImageLocality, InterPodAffinity, PodTopologySpread.
# Own RNG so the cases above keep their exact content.
# =====================================================================
rnd2 = random.Random(20261202)
MB = 1024 * 1024
def lpod(name, labels=None, ns="default", node_name=None, containers=None, **spec):
    p = pod(name, containers, **spec)
    p["metadata"]["namespace"] = ns
    if labels: p["metadata"]["labels"] = labels
    if node_name: p["spec"]["nodeName"] = node_name
    return p
NAMESPACES = [
  {"metadata": {"name": "default", "labels": {"team": "x", "kubernetes.io/metadata.name": "default"}}},
  {"metadata": {"name": "ns-a", "labels": {"team": "a", "kubernetes.io/metadata.name": "ns-a"}}},
  {"metadata": {"name": "ns-b", "labels": {"team": "b", "kubernetes.io/metadata.name": "ns-b"}}},
]
def add2(plugin, id, p, args=None, nodes=None, pods=None):
    c = {"id": f"{plugin}/{id}", "plugin": plugin, "pod": p,
         "nodes": NODES if nodes is None else nodes, "pods": [] if pods is None else pods,
         "args": args or {}, "namespaces": NAMESPACES}
    cases.append(c)

# ---- ImageLocality
P = "ImageLocality"
def img(names, mb): return {"names": names, "sizeBytes": int(mb * MB)}
def with_images(n, images):
    n = json.loads(json.dumps(n)); n["status"]["images"] = images; return n
IMG_NODES = [
  with_images(NODES[0], [img(["busybox:latest", "docker.io/library/busybox:latest"], 40), img(["nginx:1.25"], 150), img(["registry.k8s.io/pause:3.9"], 1)]),
  with_images(NODES[1], [img(["nginx:1.25"], 150), img(["redis:7"], 900)]),
  with_images(NODES[3], [img(["busybox:latest"], 40), img(["nginx:1.25"], 150), img(["redis:7"], 900), img(["big:1"], 3000)]),
  with_images(NODES[4], [img(["tiny:1"], 5), img(["app@sha256:abcd"], 300)]),
  NODES[5], NODES[7],
]
imgs = ["busybox", "busybox:latest", "nginx:1.25", "nginx", "redis:7", "big:1", "tiny:1", "app@sha256:abcd",
        "docker.io/library/busybox:latest", "registry.k8s.io/pause:3.9", "unknown:1"]
for i, im in enumerate(imgs):
    add2(P, f"single-{i}", pod(containers=[ctr(image=im)]), nodes=IMG_NODES)
add2(P, "multi", pod(containers=[ctr("a", image="busybox:latest"), ctr("b", image="nginx:1.25")]), nodes=IMG_NODES)
add2(P, "init", pod(containers=[ctr("a", image="busybox:latest")], initContainers=[ctr("i", image="redis:7")]), nodes=IMG_NODES)
add2(P, "dup", pod(containers=[ctr("a", image="nginx:1.25"), ctr("b", image="nginx:1.25")]), nodes=IMG_NODES)
add2(P, "empty-nodes", pod(containers=[ctr(image="busybox:latest")]), nodes=NODES)
add2(P, "single-node", pod(containers=[ctr(image="busybox:latest")]), nodes=IMG_NODES[:1])
for i in range(25):
    cs = [ctr(f"c{j}", image=rnd2.choice(imgs)) for j in range(rnd2.randint(1, 4))]
    ins = [ctr("i", image=rnd2.choice(imgs))] if rnd2.random() < .3 else []
    add2(P, f"rand-{i}", pod(containers=cs, **({"initContainers": ins} if ins else {})), nodes=rnd2.sample(IMG_NODES, rnd2.randint(1, len(IMG_NODES))))

# ---- InterPodAffinity
P = "InterPodAffinity"
EXISTING = [
  lpod("e1", {"app": "web", "tier": "fe"}, node_name="n1"),
  lpod("e2", {"app": "web", "tier": "fe"}, node_name="n5"),
  lpod("e3", {"app": "db"}, node_name="n2"),
  lpod("e4", {"app": "web"}, ns="ns-a", node_name="n4"),
  lpod("e5", {"app": "cache"}, ns="ns-b", node_name="n8"),
  lpod("e6", {"app": "anti"}, node_name="n1", affinity={"podAntiAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": [
      {"labelSelector": {"matchLabels": {"app": "web"}}, "topologyKey": "zone"}]}}),
  lpod("e7", {"app": "aff"}, node_name="n5", affinity={"podAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": [
      {"labelSelector": {"matchLabels": {"app": "web"}}, "topologyKey": "zone"}],
      "preferredDuringSchedulingIgnoredDuringExecution": [
      {"weight": 7, "podAffinityTerm": {"labelSelector": {"matchLabels": {"app": "web"}}, "topologyKey": "zone"}}]}}),
  lpod("e8", {"app": "panti"}, node_name="n4", affinity={"podAntiAffinity": {"preferredDuringSchedulingIgnoredDuringExecution": [
      {"weight": 5, "podAffinityTerm": {"labelSelector": {"matchLabels": {"app": "web"}}, "topologyKey": "kubernetes.io/hostname"}}]}}),
]
def term(sel, key="zone", **k):
    t = {"labelSelector": sel, "topologyKey": key}; t.update(k); return t
def paff(req=None, pref=None): 
    a = {}
    if req: a["requiredDuringSchedulingIgnoredDuringExecution"] = req
    if pref: a["preferredDuringSchedulingIgnoredDuringExecution"] = [{"weight": w, "podAffinityTerm": t} for w, t in pref]
    return a
def ipod(name, labels=None, aff=None, anti=None, ns="default"):
    a = {}
    if aff: a["podAffinity"] = aff
    if anti: a["podAntiAffinity"] = anti
    return lpod(name, labels, ns=ns, **({"affinity": a} if a else {}))
web = {"matchLabels": {"app": "web"}}
ipa = {
 "no-affinity": ipod("p"),
 "no-affinity-matches-existing-anti": ipod("p", {"app": "web"}),
 "no-affinity-label-nomatch": ipod("p", {"app": "zzz"}),
 "req-affinity-zone": ipod("p", aff=paff(req=[term(web)])),
 "req-affinity-host": ipod("p", aff=paff(req=[term(web, "kubernetes.io/hostname")])),
 "req-affinity-nomatch": ipod("p", aff=paff(req=[term({"matchLabels": {"app": "nothing"}})])),
 "req-affinity-self": ipod("p", {"app": "self"}, aff=paff(req=[term({"matchLabels": {"app": "self"}})])),
 "req-affinity-self-ns-mismatch": ipod("p", {"app": "self"}, ns="ns-a", aff=paff(req=[term({"matchLabels": {"app": "self"}})])),
 "req-anti-zone": ipod("p", anti=paff(req=[term(web)])),
 "req-anti-host": ipod("p", anti=paff(req=[term(web, "kubernetes.io/hostname")])),
 "req-anti-nomatch": ipod("p", anti=paff(req=[term({"matchLabels": {"app": "nothing"}})])),
 "req-both": ipod("p", aff=paff(req=[term({"matchLabels": {"app": "db"}})]), anti=paff(req=[term(web, "kubernetes.io/hostname")])),
 "pref-affinity": ipod("p", aff=paff(pref=[(10, term(web))])),
 "pref-anti": ipod("p", anti=paff(pref=[(10, term(web))])),
 "pref-both": ipod("p", aff=paff(pref=[(10, term(web)), (3, term({"matchLabels": {"app": "db"}}, "kubernetes.io/hostname"))]), anti=paff(pref=[(6, term({"matchLabels": {"app": "cache"}}, "zone", namespaces=["ns-b"]))])),
 "ns-list": ipod("p", aff=paff(req=[term(web, namespaces=["ns-a"])])),
 "ns-list-two": ipod("p", aff=paff(req=[term(web, namespaces=["ns-a", "default"])])),
 "ns-selector-team-a": ipod("p", aff=paff(req=[term(web, namespaceSelector={"matchLabels": {"team": "a"}})])),
 "ns-selector-all": ipod("p", aff=paff(req=[term(web, namespaceSelector={})])),
 "ns-selector-and-list": ipod("p", aff=paff(req=[term(web, namespaces=["default"], namespaceSelector={"matchLabels": {"team": "b"}})])),
 "ns-selector-nomatch": ipod("p", aff=paff(req=[term(web, namespaceSelector={"matchLabels": {"team": "zzz"}})])),
 "ns-selector-expr": ipod("p", aff=paff(req=[term(web, namespaceSelector={"matchExpressions": [{"key": "team", "operator": "In", "values": ["a", "b"]}]})])),
 "missing-topology-key": ipod("p", aff=paff(req=[term(web, "no-such-key")])),
 "anti-missing-topology-key": ipod("p", anti=paff(req=[term(web, "no-such-key")])),
 "expr-selector": ipod("p", aff=paff(req=[term({"matchExpressions": [{"key": "app", "operator": "In", "values": ["web", "db"]}]})])),
 "expr-notin": ipod("p", aff=paff(req=[term({"matchExpressions": [{"key": "app", "operator": "NotIn", "values": ["web"]}]}, "kubernetes.io/hostname")])),
 "expr-exists": ipod("p", aff=paff(req=[term({"matchExpressions": [{"key": "tier", "operator": "Exists"}]})])),
 "empty-selector": ipod("p", aff=paff(req=[term({})])),
 "nil-selector": ipod("p", aff=paff(req=[{"topologyKey": "zone"}])),
 "bad-selector-op": ipod("p", aff=paff(req=[term({"matchExpressions": [{"key": "app", "operator": "Bogus", "values": ["x"]}]})])),
 "bad-selector-in-novalues": ipod("p", aff=paff(req=[term({"matchExpressions": [{"key": "app", "operator": "In"}]})])),
 "bad-selector-pref": ipod("p", aff=paff(pref=[(5, term({"matchExpressions": [{"key": "app", "operator": "Bogus", "values": ["x"]}]}))])),
 "bad-nsselector": ipod("p", aff=paff(req=[term(web, namespaceSelector={"matchExpressions": [{"key": "team", "operator": "Bogus", "values": ["x"]}]})])),
 "matchLabelKeys": ipod("p", {"app": "web"}, aff=paff(req=[term({"matchLabels": {"tier": "fe"}}, matchLabelKeys=["app"])])),
 "mismatchLabelKeys": ipod("p", {"app": "db"}, anti=paff(req=[term({"matchLabels": {"tier": "fe"}}, mismatchLabelKeys=["app"])])),
 "matchLabelKeys-missing-key": ipod("p", {"x": "y"}, aff=paff(req=[term(web, matchLabelKeys=["app"])])),
 "labelkeys-pref": ipod("p", {"app": "web"}, aff=paff(pref=[(4, term({"matchLabels": {"tier": "fe"}}, matchLabelKeys=["app"]))])),
 "weights-mixed": ipod("p", aff=paff(pref=[(100, term(web)), (1, term({"matchLabels": {"app": "db"}}))]), anti=paff(pref=[(50, term(web, "kubernetes.io/hostname"))])),
}
for k, v in ipa.items():
    add2(P, k, v, pods=EXISTING)
    add2(P, k + "/hard0", v, args={"hardPodAffinityWeight": 0}, pods=EXISTING)
    add2(P, k + "/hard100-ignore", v, args={"hardPodAffinityWeight": 100, "ignorePreferredTermsOfExistingPods": True}, pods=EXISTING)
add2(P, "no-existing-pods-self", ipa["req-affinity-self"], pods=[])
add2(P, "no-existing-pods-aff", ipa["req-affinity-zone"], pods=[])
add2(P, "existing-with-unscheduled-node", ipa["req-affinity-zone"], pods=EXISTING + [lpod("ghost", {"app": "web"}, node_name="gone")])
def rsel():
    k = rnd2.choice(["app", "tier"]); vs = {"app": ["web", "db", "cache", "anti"], "tier": ["fe", "be"]}[k]
    op = rnd2.choice(["In", "NotIn", "Exists", "DoesNotExist", "eq"])
    if op == "eq": return {"matchLabels": {k: rnd2.choice(vs)}}
    if op in ("Exists", "DoesNotExist"): return {"matchExpressions": [{"key": k, "operator": op}]}
    return {"matchExpressions": [{"key": k, "operator": op, "values": rnd2.sample(vs, rnd2.randint(1, len(vs)))}]}
def rterm():
    t = term(rsel(), rnd2.choice(["zone", "kubernetes.io/hostname", "zone", "rack"]))
    r = rnd2.random()
    if r < .2: t["namespaces"] = rnd2.sample(["default", "ns-a", "ns-b"], rnd2.randint(1, 2))
    elif r < .4: t["namespaceSelector"] = rnd2.choice([{}, {"matchLabels": {"team": "a"}}, {"matchLabels": {"team": "x"}}])
    return t
for i in range(60):
    aff = anti = None
    if rnd2.random() < .5: aff = paff(req=[rterm() for _ in range(rnd2.randint(0, 2))] or None, pref=[(rnd2.randint(1, 100), rterm()) for _ in range(rnd2.randint(0, 2))] or None)
    if rnd2.random() < .5: anti = paff(req=[rterm() for _ in range(rnd2.randint(0, 2))] or None, pref=[(rnd2.randint(1, 100), rterm()) for _ in range(rnd2.randint(0, 2))] or None)
    lab = rnd2.choice([{"app": "web"}, {"app": "db", "tier": "be"}, {"tier": "fe"}, {}])
    add2(P, f"rand-{i}", ipod("p", lab or None, aff or None, anti or None, ns=rnd2.choice(["default", "default", "ns-a"])), pods=EXISTING)

# ---- PodTopologySpread
P = "PodTopologySpread"
PTS_NODES = [
  node("n1", {"zone": "a", "rack": "r1"}),
  node("n2", {"zone": "a", "rack": "r2"}),
  node("n3", {"zone": "b", "rack": "r1"}),
  node("n4", {"zone": "b"}, taints=[{"key": "dedicated", "value": "gpu", "effect": "NoSchedule"}]),
  node("n5", {"zone": "c"}),
  node("n6", {"rack": "r9"}),
  node("n7", {"zone": "a", "disk": "ssd"}),
]
PTS_PODS = [
  lpod("s1", {"app": "web"}, node_name="n1"), lpod("s2", {"app": "web"}, node_name="n1"),
  lpod("s3", {"app": "web"}, node_name="n2"), lpod("s4", {"app": "web"}, node_name="n3"),
  lpod("s5", {"app": "db"}, node_name="n3"), lpod("s6", {"app": "web"}, node_name="n4"),
  lpod("s7", {"app": "web"}, ns="ns-a", node_name="n5"), lpod("s8", {"app": "web", "ver": "1"}, node_name="n5"),
  lpod("s9", {"app": "web", "ver": "2"}, node_name="n7"),
]
def tsc(skew=1, key="zone", when="DoNotSchedule", sel=web, **k):
    c = {"maxSkew": skew, "topologyKey": key, "whenUnsatisfiable": when}
    if sel is not None: c["labelSelector"] = sel
    c.update(k); return c
def tpod(cs, labels=None, **spec): return lpod("p", labels or {"app": "web"}, topologySpreadConstraints=cs, **spec)
pts = {
 "none": lpod("p", {"app": "web"}),
 "zone-skew1": tpod([tsc()]),
 "zone-skew2": tpod([tsc(2)]),
 "zone-skew3": tpod([tsc(3)]),
 "host-skew1": tpod([tsc(1, "kubernetes.io/hostname")]),
 "rack": tpod([tsc(1, "rack")]),
 "zone-anyway": tpod([tsc(1, "zone", "ScheduleAnyway")]),
 "host-anyway": tpod([tsc(1, "kubernetes.io/hostname", "ScheduleAnyway")]),
 "both-hard": tpod([tsc(1, "zone"), tsc(1, "kubernetes.io/hostname")]),
 "hard-and-soft": tpod([tsc(1, "zone"), tsc(1, "kubernetes.io/hostname", "ScheduleAnyway")]),
 "two-soft": tpod([tsc(1, "zone", "ScheduleAnyway"), tsc(2, "rack", "ScheduleAnyway")]),
 "mindomains2": tpod([tsc(1, "zone", minDomains=2)]),
 "mindomains5": tpod([tsc(1, "zone", minDomains=5)]),
 "mindomains-anyway": tpod([tsc(1, "zone", "ScheduleAnyway", minDomains=5)]),
 "sel-db": tpod([tsc(1, "zone", sel={"matchLabels": {"app": "db"}})]),
 "sel-nomatch": tpod([tsc(1, "zone", sel={"matchLabels": {"app": "nothing"}})]),
 "sel-nil": tpod([tsc(1, "zone", sel=None)]),
 "sel-empty": tpod([tsc(1, "zone", sel={})]),
 "sel-expr": tpod([tsc(1, "zone", sel={"matchExpressions": [{"key": "app", "operator": "In", "values": ["web", "db"]}]})]),
 "sel-bad": tpod([tsc(1, "zone", sel={"matchExpressions": [{"key": "app", "operator": "Bogus", "values": ["x"]}]})]),
 "sel-bad-soft": tpod([tsc(1, "zone", "ScheduleAnyway", sel={"matchExpressions": [{"key": "app", "operator": "Bogus", "values": ["x"]}]})]),
 "matchLabelKeys": tpod([tsc(1, "zone", matchLabelKeys=["ver"])], {"app": "web", "ver": "1"}),
 "matchLabelKeys-missing": tpod([tsc(1, "zone", matchLabelKeys=["nokey"])], {"app": "web"}),
 "matchLabelKeys-nosel": tpod([tsc(1, "zone", sel=None, matchLabelKeys=["app"])], {"app": "web"}),
 "nodeaffinity-ignore": tpod([tsc(1, "zone", nodeAffinityPolicy="Ignore")], nodeSelector={"zone": "a"}),
 "nodeaffinity-honor": tpod([tsc(1, "zone", nodeAffinityPolicy="Honor")], nodeSelector={"zone": "a"}),
 "nodeaffinity-default": tpod([tsc(1, "zone")], nodeSelector={"zone": "a"}),
 "nodetaints-honor": tpod([tsc(1, "zone", nodeTaintsPolicy="Honor")]),
 "nodetaints-ignore": tpod([tsc(1, "zone", nodeTaintsPolicy="Ignore")]),
 "nodetaints-honor-tolerated": tpod([tsc(1, "zone", nodeTaintsPolicy="Honor")], tolerations=[{"key": "dedicated", "operator": "Exists"}]),
 "missing-key-hard": tpod([tsc(1, "disk")]),
 "missing-key-soft": tpod([tsc(1, "disk", "ScheduleAnyway")]),
 "pod-in-other-ns": lpod("p", {"app": "web"}, ns="ns-a", topologySpreadConstraints=[tsc()]),
 "self-nomatch-labels": tpod([tsc(1, "zone")], {"app": "other"}),
}
for k, v in pts.items():
    add2(P, k, v, nodes=PTS_NODES, pods=PTS_PODS)
    add2(P, k + "/no-pods", v, nodes=PTS_NODES, pods=[])
DEFC = [tsc(1, "zone", "ScheduleAnyway", sel=None)]
add2(P, "default-list", lpod("p", {"app": "web"}), args={"defaultingType": "List", "defaultConstraints": DEFC}, nodes=PTS_NODES, pods=PTS_PODS)
add2(P, "default-list-podspec-wins", tpod([tsc(2)]), args={"defaultingType": "List", "defaultConstraints": DEFC}, nodes=PTS_NODES, pods=PTS_PODS)
add2(P, "default-system", lpod("p", {"app": "web"}), args={"defaultingType": "System"}, nodes=PTS_NODES, pods=PTS_PODS)
add2(P, "default-system-nolabels", lpod("p"), args={"defaultingType": "System"}, nodes=PTS_NODES, pods=PTS_PODS)
add2(P, "default-list-nolabels", lpod("p"), args={"defaultingType": "List", "defaultConstraints": DEFC}, nodes=PTS_NODES, pods=PTS_PODS)
for i in range(60):
    cs = []
    for _ in range(rnd2.randint(1, 3)):
        extra = {}
        if rnd2.random() < .2: extra["minDomains"] = rnd2.randint(1, 5)
        if rnd2.random() < .2: extra["nodeAffinityPolicy"] = rnd2.choice(["Honor", "Ignore"])
        if rnd2.random() < .2: extra["nodeTaintsPolicy"] = rnd2.choice(["Honor", "Ignore"])
        when = rnd2.choice(["DoNotSchedule", "ScheduleAnyway"])
        if when == "ScheduleAnyway": extra.pop("minDomains", None)
        cs.append(tsc(rnd2.randint(1, 3), rnd2.choice(["zone", "kubernetes.io/hostname", "rack", "disk"]), when,
                      rnd2.choice([web, {"matchLabels": {"app": "db"}}, {}, None]), **extra))
    spec = {}
    if rnd2.random() < .3: spec["nodeSelector"] = {"zone": rnd2.choice(["a", "b", "c"])}
    if rnd2.random() < .2: spec["tolerations"] = [{"key": "dedicated", "operator": "Exists"}]
    add2(P, f"rand-{i}", lpod("p", rnd2.choice([{"app": "web"}, {"app": "web", "ver": "1"}, {"app": "db"}]), topologySpreadConstraints=cs, **spec), nodes=PTS_NODES, pods=PTS_PODS)

# ---- PodTopologySpread default selectors (helper.DefaultSelector): the pod's
# Services and controller (RC / RS / StatefulSet) feed the default constraints.
def add3(id, p, args, **objs):
    c = {"id": f"PodTopologySpread/{id}", "plugin": "PodTopologySpread", "pod": p, "args": args or {},
         "nodes": PTS_NODES, "pods": PTS_PODS, "namespaces": []}
    c.update(objs)
    cases.append(c)
def svc(name, sel, ns="default"):
    s = {"metadata": {"name": name, "namespace": ns}, "spec": {}}
    if sel is not None: s["spec"]["selector"] = sel
    return s
def own(kind, name, api="apps/v1", controller=True):
    return [{"apiVersion": api, "kind": kind, "name": name, "uid": "u-" + name, "controller": controller}]
def dpod(labels, owners=None, ns="default"):
    p = lpod("p", labels, ns=ns)
    if owners: p["metadata"]["ownerReferences"] = owners
    return p
SYS = {"defaultingType": "System"}
LST = {"defaultingType": "List", "defaultConstraints": [tsc(1, "zone", "ScheduleAnyway", sel=None), tsc(2, "kubernetes.io/hostname", "DoNotSchedule", sel=None)]}
RS = lambda name, sel, ns="default": {"metadata": {"name": name, "namespace": ns}, "spec": {"selector": sel}}
RC = lambda name, sel, ns="default": {"metadata": {"name": name, "namespace": ns}, "spec": {"selector": sel}}
for dn, da in (("sys", SYS), ("list", LST)):
    add3(dn + "-svc-match", dpod({"app": "web"}), da, services=[svc("s", {"app": "web"})])
    add3(dn + "-svc-nomatch", dpod({"app": "web"}), da, services=[svc("s", {"app": "db"})])
    add3(dn + "-svc-nil-selector", dpod({"app": "web"}), da, services=[svc("s", None)])
    add3(dn + "-svc-other-ns", dpod({"app": "web"}), da, services=[svc("s", {"app": "web"}, ns="ns-a")])
    add3(dn + "-svc-merge", dpod({"app": "web", "ver": "1"}), da, services=[svc("a", {"app": "web"}), svc("b", {"ver": "1"})])
    add3(dn + "-svc-empty-selector", dpod({"app": "web"}), da, services=[svc("s", {})])
    add3(dn + "-rc-owner", dpod({"app": "web"}, own("ReplicationController", "rc1", "v1")), da, replicationControllers=[RC("rc1", {"app": "web"})])
    add3(dn + "-rc-missing", dpod({"app": "web"}, own("ReplicationController", "rc1", "v1")), da)
    add3(dn + "-rc-nil-selector", dpod({"app": "web"}, own("ReplicationController", "rc1", "v1")), da, replicationControllers=[{"metadata": {"name": "rc1", "namespace": "default"}, "spec": {}}])
    add3(dn + "-rs-labels", dpod({"app": "web"}, own("ReplicaSet", "rs1")), da, replicaSets=[RS("rs1", {"matchLabels": {"app": "web"}})])
    add3(dn + "-rs-exprs", dpod({"app": "web"}, own("ReplicaSet", "rs1")), da, replicaSets=[RS("rs1", {"matchExpressions": [{"key": "app", "operator": "In", "values": ["web", "db"]}]})])
    add3(dn + "-rs-notin", dpod({"app": "web"}, own("ReplicaSet", "rs1")), da, replicaSets=[RS("rs1", {"matchExpressions": [{"key": "app", "operator": "NotIn", "values": ["db"]}]})])
    add3(dn + "-rs-empty-selector", dpod({"app": "web"}, own("ReplicaSet", "rs1")), da, replicaSets=[RS("rs1", {})])
    add3(dn + "-rs-bad-selector", dpod({"app": "web"}, own("ReplicaSet", "rs1")), da, replicaSets=[RS("rs1", {"matchExpressions": [{"key": "app", "operator": "Bogus"}]})])
    add3(dn + "-rs-plus-svc", dpod({"app": "web"}, own("ReplicaSet", "rs1")), da, replicaSets=[RS("rs1", {"matchLabels": {"app": "web"}})], services=[svc("s", {"app": "web"})])
    add3(dn + "-rs-wrong-version", dpod({"app": "web"}, own("ReplicaSet", "rs1", "extensions/v1beta1")), da, replicaSets=[RS("rs1", {"matchLabels": {"app": "web"}})])
    add3(dn + "-rs-not-controller", dpod({"app": "web"}, own("ReplicaSet", "rs1", controller=False)), da, replicaSets=[RS("rs1", {"matchLabels": {"app": "web"}})])
    add3(dn + "-rs-other-ns", dpod({"app": "web"}, own("ReplicaSet", "rs1")), da, replicaSets=[RS("rs1", {"matchLabels": {"app": "web"}}, ns="ns-a")])
    add3(dn + "-ss-owner", dpod({"app": "web"}, own("StatefulSet", "ss1")), da, statefulSets=[RS("ss1", {"matchLabels": {"app": "web"}})])
    add3(dn + "-deployment-owner", dpod({"app": "web"}, own("Deployment", "d1")), da, replicaSets=[RS("d1", {"matchLabels": {"app": "web"}})])
    add3(dn + "-job-owner", dpod({"app": "web"}, own("Job", "j1", "batch/v1")), da, services=[svc("s", {"app": "web"})])
    add3(dn + "-no-labels-no-owner", dpod({}), da)
    add3(dn + "-svc-selects-nolabel-pod", dpod({}), da, services=[svc("s", {"app": "web"})])
    add3(dn + "-rc-and-svc-merge", dpod({"app": "web", "ver": "1"}, own("ReplicationController", "rc1", "v1")), da, replicationControllers=[RC("rc1", {"ver": "1"})], services=[svc("s", {"app": "web"})])

# ---- VolumeRestrictions: legacy disk conflicts (GCE PD / AWS EBS / ISCSI /
# RBD) against the pods on each node, and ReadWriteOncePod PVCs in use.
P = "VolumeRestrictions"
def gce(pd, ro=False): return {"name": "v-" + pd, "gcePersistentDisk": {"pdName": pd, "readOnly": ro}}
def ebs(vid): return {"name": "v-" + vid, "awsElasticBlockStore": {"volumeID": vid}}
def iscsi(iqn, ro=False): return {"name": "v-" + iqn, "iscsi": {"targetPortal": "10.0.0.1:3260", "iqn": iqn, "lun": 0, "readOnly": ro}}
def rbd(mons, pool, image, ro=False): return {"name": "v-" + image, "rbd": {"monitors": mons, "pool": pool, "image": image, "readOnly": ro}}
def pvcv(claim): return {"name": "v-" + claim, "persistentVolumeClaim": {"claimName": claim}}
def pvc(name, modes, ns="default"):
    return {"metadata": {"name": name, "namespace": ns}, "spec": {"accessModes": modes}}
def vr(id, p, existing, pvcs=None, ns_pods=None):
    cases.append({"id": f"{P}/{id}", "plugin": P, "pod": p, "args": {}, "nodes": PTS_NODES,
                  "pods": existing, "namespaces": [], "pvcs": pvcs or []})
def vpod(vols, ns="default", name="p"): return lpod(name, None, ns=ns, volumes=vols)
def vex(name, node_name, vols, ns="default"): return lpod(name, None, ns=ns, node_name=node_name, volumes=vols)
vr("no-volumes", lpod("p"), [vex("e1", "n1", [gce("d1")])])
vr("emptydir-only", vpod([{"name": "x", "emptyDir": {}}]), [vex("e1", "n1", [gce("d1")])])
vr("gce-rw-rw", vpod([gce("d1")]), [vex("e1", "n1", [gce("d1")])])
vr("gce-ro-ro", vpod([gce("d1", True)]), [vex("e1", "n1", [gce("d1", True)])])
vr("gce-ro-rw", vpod([gce("d1", True)]), [vex("e1", "n1", [gce("d1")])])
vr("gce-rw-ro", vpod([gce("d1")]), [vex("e1", "n1", [gce("d1", True)])])
vr("gce-different", vpod([gce("d1")]), [vex("e1", "n1", [gce("d2")])])
vr("gce-two-nodes", vpod([gce("d1")]), [vex("e1", "n1", [gce("d1")]), vex("e2", "n3", [gce("d1", True)])])
vr("ebs-same", vpod([ebs("vol-1")]), [vex("e1", "n2", [ebs("vol-1")])])
vr("ebs-different", vpod([ebs("vol-1")]), [vex("e1", "n2", [ebs("vol-2")])])
vr("iscsi-rw-rw", vpod([iscsi("iqn.a")]), [vex("e1", "n1", [iscsi("iqn.a")])])
vr("iscsi-ro-ro", vpod([iscsi("iqn.a", True)]), [vex("e1", "n1", [iscsi("iqn.a", True)])])
vr("iscsi-ro-rw", vpod([iscsi("iqn.a", True)]), [vex("e1", "n1", [iscsi("iqn.a")])])
vr("iscsi-different", vpod([iscsi("iqn.a")]), [vex("e1", "n1", [iscsi("iqn.b")])])
vr("rbd-same", vpod([rbd(["m1", "m2"], "p", "i")]), [vex("e1", "n1", [rbd(["m2", "m3"], "p", "i")])])
vr("rbd-no-overlap", vpod([rbd(["m1"], "p", "i")]), [vex("e1", "n1", [rbd(["m2"], "p", "i")])])
vr("rbd-other-pool", vpod([rbd(["m1"], "p", "i")]), [vex("e1", "n1", [rbd(["m1"], "q", "i")])])
vr("rbd-other-image", vpod([rbd(["m1"], "p", "i")]), [vex("e1", "n1", [rbd(["m1"], "p", "j")])])
vr("rbd-ro-ro", vpod([rbd(["m1"], "p", "i", True)]), [vex("e1", "n1", [rbd(["m1"], "p", "i", True)])])
vr("rbd-ro-rw", vpod([rbd(["m1"], "p", "i", True)]), [vex("e1", "n1", [rbd(["m1"], "p", "i")])])
vr("kinds-do-not-cross", vpod([gce("d1")]), [vex("e1", "n1", [ebs("d1")])])
vr("mixed-volumes", vpod([gce("d1"), ebs("vol-1"), {"name": "x", "emptyDir": {}}]), [vex("e1", "n1", [gce("d9")]), vex("e2", "n2", [ebs("vol-1")]), vex("e3", "n3", [gce("d1", True)])])
vr("two-existing-pods-one-node", vpod([gce("d1")]), [vex("e1", "n1", [gce("d9")]), vex("e2", "n1", [gce("d1")])])
vr("unscheduled-existing", vpod([gce("d1")]), [lpod("e1", None, volumes=[gce("d1")])])
# ReadWriteOncePod
RWOP = ["ReadWriteOncePod"]
vr("rwop-unused", vpod([pvcv("c1")]), [vex("e1", "n1", [pvcv("c2")])], [pvc("c1", RWOP), pvc("c2", RWOP)])
vr("rwop-used", vpod([pvcv("c1")]), [vex("e1", "n1", [pvcv("c1")])], [pvc("c1", RWOP)])
vr("rwop-used-unscheduled", vpod([pvcv("c1")]), [lpod("e1", None, volumes=[pvcv("c1")])], [pvc("c1", RWOP)])
vr("rwop-used-other-ns", vpod([pvcv("c1")]), [vex("e1", "n1", [pvcv("c1")], ns="ns-a")], [pvc("c1", RWOP)])
vr("rwop-used-by-two", vpod([pvcv("c1")]), [vex("e1", "n1", [pvcv("c1")]), vex("e2", "n2", [pvcv("c1")])], [pvc("c1", RWOP)])
vr("rwo-used", vpod([pvcv("c1")]), [vex("e1", "n1", [pvcv("c1")])], [pvc("c1", ["ReadWriteOnce"])])
vr("rwo-and-rwop-modes", vpod([pvcv("c1")]), [vex("e1", "n1", [pvcv("c1")])], [pvc("c1", ["ReadWriteOnce", "ReadWriteOncePod"])])
vr("pvc-no-modes", vpod([pvcv("c1")]), [vex("e1", "n1", [pvcv("c1")])], [pvc("c1", [])])
vr("pvc-missing", vpod([pvcv("c1")]), [], [])
vr("pvc-missing-second", vpod([pvcv("c1"), pvcv("c2")]), [], [pvc("c1", RWOP)])
vr("pvc-other-ns-only", vpod([pvcv("c1")]), [], [pvc("c1", RWOP, ns="ns-a")])
vr("rwop-pod-in-ns-a", vpod([pvcv("c1")], ns="ns-a"), [vex("e1", "n1", [pvcv("c1")], ns="ns-a")], [pvc("c1", RWOP, ns="ns-a")])
vr("rwop-two-claims-one-used", vpod([pvcv("c1"), pvcv("c2")]), [vex("e1", "n1", [pvcv("c2")])], [pvc("c1", RWOP), pvc("c2", RWOP)])
vr("rwop-same-claim-twice", vpod([pvcv("c1"), {"name": "again", "persistentVolumeClaim": {"claimName": "c1"}}]), [vex("e1", "n1", [pvcv("c1")])], [pvc("c1", RWOP)])
vr("rwop-and-gce-conflict", vpod([pvcv("c1"), gce("d1")]), [vex("e1", "n1", [pvcv("c1")]), vex("e2", "n2", [gce("d1")])], [pvc("c1", RWOP)])
vr("gce-and-unused-rwop", vpod([pvcv("c1"), gce("d1")]), [vex("e2", "n2", [gce("d1")])], [pvc("c1", RWOP)])
vr("rwop-and-gce-no-conflict", vpod([pvcv("c1"), gce("d1")]), [vex("e1", "n1", [gce("d9")])], [pvc("c1", RWOP)])
vr("no-pods", vpod([pvcv("c1"), gce("d1")]), [], [pvc("c1", RWOP)])

# ---- VolumeZone: PV topology labels against node labels.
P = "VolumeZone"
BZ, BR = "failure-domain.beta.kubernetes.io/zone", "failure-domain.beta.kubernetes.io/region"
GZ, GR = "topology.kubernetes.io/zone", "topology.kubernetes.io/region"
VZ_NODES = [
    node("a1", {GZ: "a", GR: "r1"}),
    node("b1", {GZ: "b", GR: "r1"}),
    node("c2", {GZ: "c", GR: "r2"}),
    node("beta-a", {BZ: "a", BR: "r1"}),
    node("beta-b", {BZ: "b", BR: "r1"}),
    node("zone-only", {GZ: "a"}),
    node("unlabeled"),
    node("other-label", {"foo": "bar"}),
]
def pv(name, labels=None):
    return {"metadata": {"name": name, "labels": labels or {}}, "spec": {}}
def sc(name, mode="WaitForFirstConsumer"):
    o = {"metadata": {"name": name}, "provisioner": "x"}
    if mode: o["volumeBindingMode"] = mode
    return o
def bpvc(name, volume=None, cls=None, ns="default", beta=None):
    m = {"name": name, "namespace": ns}
    if beta: m["annotations"] = {"volume.beta.kubernetes.io/storage-class": beta}
    sp = {}
    if volume is not None: sp["volumeName"] = volume
    if cls is not None: sp["storageClassName"] = cls
    return {"metadata": m, "spec": sp}
def vz(id, p, pvcs=None, pvs=None, classes=None, nodes=None):
    cases.append({"id": f"{P}/{id}", "plugin": P, "pod": p, "args": {}, "nodes": nodes or VZ_NODES,
                  "pods": [], "namespaces": [], "pvcs": pvcs or [], "pvs": pvs or [], "storageClasses": classes or []})
vz("no-volumes", lpod("p"))
vz("emptydir-only", vpod([{"name": "x", "emptyDir": {}}]))
vz("pv-no-labels", vpod([pvcv("c")]), [bpvc("c", "pv")], [pv("pv")])
vz("pv-ga-zone", vpod([pvcv("c")]), [bpvc("c", "pv")], [pv("pv", {GZ: "a"})])
vz("pv-ga-zone-region", vpod([pvcv("c")]), [bpvc("c", "pv")], [pv("pv", {GZ: "a", GR: "r1"})])
vz("pv-ga-region-only", vpod([pvcv("c")]), [bpvc("c", "pv")], [pv("pv", {GR: "r2"})])
vz("pv-beta-zone", vpod([pvcv("c")]), [bpvc("c", "pv")], [pv("pv", {BZ: "b"})])
vz("pv-beta-zone-region", vpod([pvcv("c")]), [bpvc("c", "pv")], [pv("pv", {BZ: "a", BR: "r1"})])
vz("pv-multi-zone", vpod([pvcv("c")]), [bpvc("c", "pv")], [pv("pv", {GZ: "a__b"})])
vz("pv-multi-zone-spaces", vpod([pvcv("c")]), [bpvc("c", "pv")], [pv("pv", {GZ: " a __ c "})])
vz("pv-empty-element", vpod([pvcv("c")]), [bpvc("c", "pv")], [pv("pv", {GZ: "a____b"})])
vz("pv-empty-value", vpod([pvcv("c")]), [bpvc("c", "pv")], [pv("pv", {GZ: ""})])
vz("pv-unparsable-and-valid", vpod([pvcv("c")]), [bpvc("c", "pv")], [pv("pv", {GZ: "a__", GR: "r1"})])
vz("pv-both-beta-and-ga", vpod([pvcv("c")]), [bpvc("c", "pv")], [pv("pv", {BZ: "a", GZ: "b"})])
vz("pv-other-labels", vpod([pvcv("c")]), [bpvc("c", "pv")], [pv("pv", {"foo": "a"})])
vz("two-pvcs-two-zones", vpod([pvcv("c1"), pvcv("c2")]), [bpvc("c1", "p1"), bpvc("c2", "p2")], [pv("p1", {GZ: "a"}), pv("p2", {GZ: "b"})])
vz("two-pvcs-compatible", vpod([pvcv("c1"), pvcv("c2")]), [bpvc("c1", "p1"), bpvc("c2", "p2")], [pv("p1", {GZ: "a__b"}), pv("p2", {GZ: "b"})])
vz("two-pvcs-zone-region", vpod([pvcv("c1"), pvcv("c2")]), [bpvc("c1", "p1"), bpvc("c2", "p2")], [pv("p1", {GZ: "a"}), pv("p2", {GR: "r2"})])
vz("same-pvc-twice", vpod([pvcv("c"), {"name": "again", "persistentVolumeClaim": {"claimName": "c"}}]), [bpvc("c", "pv")], [pv("pv", {GZ: "b"})])
vz("pvc-missing", vpod([pvcv("c")]))
vz("pvc-other-ns", vpod([pvcv("c")]), [bpvc("c", "pv", ns="ns-a")], [pv("pv", {GZ: "a"})])
vz("pvc-empty-name", vpod([pvcv("")]))
vz("pv-missing", vpod([pvcv("c")]), [bpvc("c", "pv")])
vz("pvc-unbound-no-class", vpod([pvcv("c")]), [bpvc("c")])
vz("pvc-unbound-empty-class", vpod([pvcv("c")]), [bpvc("c", cls="")])
vz("pvc-unbound-class-missing", vpod([pvcv("c")]), [bpvc("c", cls="fast")])
vz("pvc-unbound-wffc", vpod([pvcv("c")]), [bpvc("c", cls="fast")], None, [sc("fast")])
vz("pvc-unbound-immediate", vpod([pvcv("c")]), [bpvc("c", cls="fast")], None, [sc("fast", "Immediate")])
vz("pvc-unbound-mode-unset", vpod([pvcv("c")]), [bpvc("c", cls="fast")], None, [sc("fast", None)])
vz("pvc-unbound-beta-class", vpod([pvcv("c")]), [bpvc("c", beta="fast")], None, [sc("fast")])
vz("pvc-beta-class-wins", vpod([pvcv("c")]), [bpvc("c", cls="slow", beta="fast")], None, [sc("fast"), sc("slow", "Immediate")])
vz("wffc-then-bound", vpod([pvcv("c1"), pvcv("c2")]), [bpvc("c1", cls="fast"), bpvc("c2", "pv")], [pv("pv", {GZ: "c"})], [sc("fast")])
vz("bound-then-immediate", vpod([pvcv("c2"), pvcv("c1")]), [bpvc("c1", cls="fast"), bpvc("c2", "pv")], [pv("pv", {GZ: "c"})], [sc("fast", "Immediate")])
vz("bound-pvc-ignores-class", vpod([pvcv("c")]), [bpvc("c", "pv", cls="missing")], [pv("pv", {GZ: "a"})])
vz("first-pvc-bad-second-fine", vpod([pvcv("bad"), pvcv("c")]), [bpvc("c", "pv")], [pv("pv", {GZ: "a"})])
vz("pod-in-ns-a", vpod([pvcv("c")], ns="ns-a"), [bpvc("c", "pv", ns="ns-a")], [pv("pv", {GZ: "b"})])
vz("single-node-unlabeled", vpod([pvcv("c")]), [bpvc("c", "pv")], [pv("pv", {GZ: "a"})], None, [node("only")])
vz("single-node-region-only", vpod([pvcv("c")]), [bpvc("c", "pv")], [pv("pv", {GZ: "a"})], None, [node("only", {GR: "r1"})])
vz("node-beta-region-pv-ga-region", vpod([pvcv("c")]), [bpvc("c", "pv")], [pv("pv", {GR: "r1"})], None, [node("n", {BR: "r1"}), node("m", {BR: "r2"})])
vz("node-ga-pv-beta-region", vpod([pvcv("c")]), [bpvc("c", "pv")], [pv("pv", {BR: "r1"})], None, [node("n", {GR: "r1"}), node("m", {GR: "r2"})])
vz("pvc-and-gce", vpod([pvcv("c"), gce("d1")]), [bpvc("c", "pv")], [pv("pv", {GZ: "a"})])

# ---- NodeVolumeLimits (CSILimits, nodevolumelimits/csi.go): attached CSI
# volumes against the CSINode driver limits.
EBS_CSI, PD_CSI, AZ_CSI, CINDER_CSI = "ebs.csi.aws.com", "pd.csi.storage.gke.io", "disk.csi.azure.com", "cinder.csi.openstack.org"
MIG = "storage.alpha.kubernetes.io/migrated-plugins"
NVL_NODES = [node("n1"), node("n2"), node("n3"), node("n4")]
def drv(name, count=None):
    d = {"name": name, "nodeID": "id"}
    if count is not None: d["allocatable"] = {"count": count}
    return d
def csinode(name, drivers, migrated=None):
    m = {"name": name}
    if migrated: m["annotations"] = {MIG: migrated}
    return {"metadata": m, "spec": {"drivers": drivers}}
def csidriver(name, capacity=None):
    s = {} if capacity is None else {"storageCapacity": capacity}
    return {"metadata": {"name": name}, "spec": s}
# n1 allows one volume, n2 two, n3 has no limit, n4 has no CSINode.
def limits(driver="d.csi"):
    return [csinode("n1", [drv(driver, 1)]), csinode("n2", [drv(driver, 2)]), csinode("n3", [drv(driver)])]
def cpv(name, driver="d.csi", handle=None, **spec):
    h = name + "-h" if handle is None else handle
    s = {"csi": {"driver": driver, "volumeHandle": h}}
    s.update(spec)
    return {"metadata": {"name": name}, "spec": s}
def ipv(name, source):
    return {"metadata": {"name": name}, "spec": dict(source)}
def va(name, node_name, pv_name, attacher="d.csi"):
    source = {} if pv_name is None else {"persistentVolumeName": pv_name}
    return {"metadata": {"name": name}, "spec": {"attacher": attacher, "nodeName": node_name, "source": source}}
def klass(name, provisioner, mode="WaitForFirstConsumer", topologies=None):
    o = {"metadata": {"name": name}, "provisioner": provisioner}
    if mode: o["volumeBindingMode"] = mode
    if topologies is not None: o["allowedTopologies"] = topologies
    return o
def ephv(name): return {"name": name, "ephemeral": {"volumeClaimTemplate": {"spec": {
    "accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": "1Gi"}}}}}}
def owned(claim, pod_name="p", uid=None, controller=True, ns="default", **kw):
    c = bpvc(claim, ns=ns, **kw)
    c["metadata"]["ownerReferences"] = [{"apiVersion": "v1", "kind": "Pod", "name": pod_name,
        "uid": uid or pod_name + "-uid", "controller": controller}]
    return c
def nvl(id, p, existing=(), pvcs=None, pvs=None, classes=None, nodes=None, csinodes=None, drivers=None, vas=None):
    cases.append({"id": f"NodeVolumeLimits/{id}", "plugin": "NodeVolumeLimits", "pod": p, "args": {},
                  "nodes": nodes or NVL_NODES, "pods": list(existing), "namespaces": [], "pvcs": pvcs or [],
                  "pvs": pvs or [], "storageClasses": classes or [],
                  "csiNodes": limits() if csinodes is None else csinodes,
                  "csiDrivers": drivers or [], "volumeAttachments": vas or []})
def used(node_name, claims, name=None, ns="default"):
    return vex(name or "e-" + node_name, node_name, [pvcv(c) for c in claims], ns=ns)
def claims(*names): return [bpvc(c, c + "-pv") for c in names]
def cpvs(*names): return [cpv(c + "-pv") for c in names]
ALL = claims("a", "b", "c", "d")
ALLPV = cpvs("a", "b", "c", "d")
nvl("no-volumes", lpod("p"))
nvl("emptydir-only", vpod([{"name": "x", "emptyDir": {}}]))
nvl("one-new", vpod([pvcv("a")]), pvcs=ALL, pvs=ALLPV)
nvl("two-new", vpod([pvcv("a"), pvcv("b")]), pvcs=ALL, pvs=ALLPV)
nvl("three-new", vpod([pvcv("a"), pvcv("b"), pvcv("c")]), pvcs=ALL, pvs=ALLPV)
nvl("one-new-one-used", vpod([pvcv("a")]), [used("n1", ["b"]), used("n2", ["c"])], pvcs=ALL, pvs=ALLPV)
nvl("one-new-two-used", vpod([pvcv("a")]), [used("n1", ["b", "c"]), used("n2", ["b", "c"])], pvcs=ALL, pvs=ALLPV)
nvl("shared-volume-counted-once", vpod([pvcv("a")]), [used("n1", ["a"]), used("n2", ["b"]), used("n2", ["b"], "e2")], pvcs=ALL, pvs=ALLPV)
nvl("over-limit-but-nothing-new", vpod([pvcv("a")]), [used("n1", ["a", "b"]), used("n2", ["a", "b", "c"])], pvcs=ALL, pvs=ALLPV)
nvl("same-claim-twice", vpod([pvcv("a"), {"name": "again", "persistentVolumeClaim": {"claimName": "a"}}]), pvcs=ALL, pvs=ALLPV)
nvl("same-handle-two-pvs", vpod([pvcv("a"), pvcv("b")]), pvcs=ALL, pvs=[cpv("a-pv", handle="h"), cpv("b-pv", handle="h")])
nvl("empty-handle", vpod([pvcv("a"), pvcv("b")]), pvcs=ALL, pvs=[cpv("a-pv", handle=""), cpv("b-pv", handle="")])
nvl("other-driver-unlimited", vpod([pvcv("a"), pvcv("b")]), pvcs=ALL, pvs=[cpv("a-pv", "other.csi"), cpv("b-pv", "other.csi")])
nvl("two-drivers", vpod([pvcv("a"), pvcv("b")]), pvcs=ALL, pvs=[cpv("a-pv"), cpv("b-pv", "other.csi")])
nvl("zero-limit", vpod([pvcv("a")]), pvcs=ALL, pvs=ALLPV, csinodes=[csinode("n1", [drv("d.csi", 0)])])
nvl("pvc-missing", vpod([pvcv("zz")]))
nvl("pvc-missing-no-csinode", vpod([pvcv("zz")]), csinodes=[])
nvl("pvc-empty-name", vpod([pvcv("")]))
nvl("pvc-other-ns", vpod([pvcv("a")]), pvcs=[bpvc("a", "a-pv", ns="ns-a")], pvs=ALLPV)
nvl("pod-in-ns-a", vpod([pvcv("a")], ns="ns-a"), [used("n1", ["b"], ns="ns-a"), used("n2", ["b"])],
    pvcs=[bpvc("a", "a-pv", ns="ns-a"), bpvc("b", "b-pv", ns="ns-a"), bpvc("b", "c-pv")], pvs=ALLPV)
nvl("existing-pvc-missing", vpod([pvcv("a")]), [used("n1", ["gone"]), used("n2", ["gone", "b"])], pvcs=ALL, pvs=ALLPV)
nvl("existing-empty-claim-name", vpod([pvcv("a")]), [used("n1", [""])], pvcs=ALL, pvs=ALLPV)
nvl("ephemeral-owned", vpod([ephv("data")]), pvcs=[owned("p-data", volume="a-pv")], pvs=ALLPV)
nvl("ephemeral-over", vpod([ephv("data")]), [used("n1", ["b"])], pvcs=[owned("p-data", volume="a-pv")] + ALL, pvs=ALLPV)
nvl("ephemeral-missing", vpod([ephv("data")]))
nvl("ephemeral-not-owner", vpod([ephv("data")]), pvcs=[bpvc("p-data", "a-pv")], pvs=ALLPV)
nvl("ephemeral-not-controller", vpod([ephv("data")]), pvcs=[owned("p-data", volume="a-pv", controller=False)], pvs=ALLPV)
nvl("ephemeral-wrong-uid", vpod([ephv("data")]), pvcs=[owned("p-data", uid="x", volume="a-pv")], pvs=ALLPV)
nvl("existing-ephemeral-not-owner", vpod([pvcv("a")]), [vex("e1", "n1", [ephv("data")])], pvcs=ALL + [bpvc("e1-data", "b-pv")], pvs=ALLPV)
# unbound claims and missing PVs count through the StorageClass.
SC = [klass("fast", "d.csi"), klass("other", "other.csi"), klass("static", "kubernetes.io/no-provisioner")]
nvl("unbound-wffc", vpod([pvcv("a"), pvcv("b")]), pvcs=[bpvc("a", cls="fast"), bpvc("b", cls="fast")], classes=SC)
nvl("unbound-no-class", vpod([pvcv("a"), pvcv("b")]), pvcs=[bpvc("a"), bpvc("b", cls="")], classes=SC)
nvl("unbound-class-missing", vpod([pvcv("a"), pvcv("b")]), pvcs=[bpvc("a", cls="nope"), bpvc("b", cls="nope")], classes=SC)
nvl("unbound-beta-class", vpod([pvcv("a"), pvcv("b")]), pvcs=[bpvc("a", beta="fast"), bpvc("b", cls="other", beta="fast")], classes=SC)
nvl("pv-missing-falls-back-to-class", vpod([pvcv("a"), pvcv("b")]), pvcs=[bpvc("a", "gone", cls="fast"), bpvc("b", "gone2", cls="fast")], classes=SC)
nvl("unbound-existing", vpod([pvcv("a")]), [used("n1", ["u"]), used("n2", ["u"]), used("n2", ["u"], "e2")],
    pvcs=ALL + [bpvc("u", cls="fast")], pvs=ALLPV, classes=SC)
nvl("non-csi-pv", vpod([pvcv("a"), pvcv("b")]), pvcs=ALL, pvs=[ipv("a-pv", {"hostPath": {"path": "/a"}}), ipv("b-pv", {"nfs": {"server": "s", "path": "/b"}})])
# VolumeAttachments.
nvl("va-counts", vpod([pvcv("a")]), pvcs=ALL, pvs=ALLPV, vas=[va("v1", "n1", "b-pv"), va("v2", "n2", "b-pv")])
nvl("va-same-as-used", vpod([pvcv("a")]), [used("n2", ["b"])], pvcs=ALL, pvs=ALLPV, vas=[va("v2", "n2", "b-pv")])
nvl("va-same-as-new", vpod([pvcv("a")]), pvcs=ALL, pvs=ALLPV, vas=[va("v1", "n1", "a-pv")])
nvl("va-ignored", vpod([pvcv("a")]), pvcs=ALL, pvs=ALLPV + [ipv("hp", {"hostPath": {"path": "/a"}})],
    vas=[va("v1", "n1", "b-pv", attacher=""), va("v2", "n1", None), va("v3", "n1", "gone"), va("v4", "n1", "hp"), va("v5", "n9", "b-pv")])
nvl("va-twice-same-volume", vpod([pvcv("a")]), pvcs=ALL, pvs=ALLPV, vas=[va("v1", "n2", "b-pv"), va("v2", "n2", "b-pv")])
# CSIDriver / VolumeLimitScaling (alpha, off): a missing driver is not checked.
nvl("driver-not-installed", vpod([pvcv("a")]), pvcs=ALL, pvs=ALLPV, csinodes=[csinode("n1", [drv("x.csi", 1)])], drivers=[csidriver("d.csi")])
# In-tree PVs and inline volumes translated by CSI migration.
ebsd = {"awsElasticBlockStore": {"volumeID": "vol-1"}}
INTREE = [
    ("ebs", EBS_CSI, "kubernetes.io/aws-ebs", [{"awsElasticBlockStore": {"volumeID": "vol-%d" % i}} for i in (1, 2)]),
    ("ebs-url", EBS_CSI, "kubernetes.io/aws-ebs", [{"awsElasticBlockStore": {"volumeID": "aws://us-east-1a/vol-%d" % i}} for i in (1, 2)]),
    ("ebs-partition", EBS_CSI, "kubernetes.io/aws-ebs", [{"awsElasticBlockStore": {"volumeID": "vol-1", "partition": i}} for i in (1, 2)]),
    ("gce", PD_CSI, "kubernetes.io/gce-pd", [{"gcePersistentDisk": {"pdName": "d%d" % i}} for i in (1, 2)]),
    ("azure-disk", AZ_CSI, "kubernetes.io/azure-disk", [{"azureDisk": {"diskName": "d%d" % i,
        "diskURI": "/subscriptions/s/resourceGroups/g/providers/Microsoft.Compute/disks/d%d" % i}} for i in (1, 2)]),
    ("cinder", CINDER_CSI, "kubernetes.io/cinder", [{"cinder": {"volumeID": "c%d" % i}} for i in (1, 2)]),
    ("azure-file", "file.csi.azure.com", "kubernetes.io/azure-file", [{"azureFile": {"secretName": "s", "shareName": "f%d" % i}} for i in (1, 2)]),
    ("vsphere", "csi.vsphere.vmware.com", "kubernetes.io/vsphere-volume", [{"vsphereVolume": {"volumePath": "[ds] v%d.vmdk" % i}} for i in (1, 2)]),
    ("portworx", "pxd.portworx.com", "kubernetes.io/portworx-volume", [{"portworxVolume": {"volumeID": "px%d" % i}} for i in (1, 2)]),
]
for kind, driver, plugin, sources in INTREE:
    inline = [dict({"name": "v%d" % i}, **s) for i, s in enumerate(sources)]
    cn = limits(driver)
    cnm = [dict(n, metadata={"name": n["metadata"]["name"], "annotations": {MIG: plugin}}) for n in cn]
    for suffix, nodes_ in (("", cn), ("-annotated", cnm)):
        nvl(f"inline-{kind}{suffix}", vpod(inline), csinodes=nodes_)
        nvl(f"inline-{kind}-used{suffix}", vpod(inline[:1]), [vex("e1", "n1", inline[1:]), vex("e2", "n2", inline)], csinodes=nodes_)
        nvl(f"intree-pv-{kind}{suffix}", vpod([pvcv("a"), pvcv("b")]), pvcs=ALL,
            pvs=[ipv("a-pv", sources[0]), ipv("b-pv", sources[1])], csinodes=nodes_)
        nvl(f"sc-intree-{kind}{suffix}", vpod([pvcv("a"), pvcv("b")]), pvcs=[bpvc("a", cls="t"), bpvc("b", cls="t")],
            classes=[klass("t", plugin)], csinodes=nodes_)
    nvl(f"inline-{kind}-no-csinode", vpod(inline), csinodes=[])
nvl("inline-and-pv-same-disk", vpod([dict({"name": "v"}, **ebsd)]), [used("n1", ["a"])],
    pvcs=ALL, pvs=[ipv("a-pv", ebsd)], csinodes=limits(EBS_CSI))

# ---- VolumeBinding PreFilter / Filter / PreScore (volume_binding.go,
# binder.go FindPodVolumes).
BOUND = "pv.kubernetes.io/bind-completed"
SEL = "volume.kubernetes.io/selected-node"
VB_NODES = [node("a1", {GZ: "a"}), node("b1", {GZ: "b"}), node("c1", {GZ: "c", "rank": "7"}), node("none")]
def affinity(*values, key=GZ, op="In"):
    e = {"key": key, "operator": op}
    if values: e["values"] = list(values)
    return {"required": {"nodeSelectorTerms": [{"matchExpressions": [e]}]}}
def vbc(name, volume=None, cls=None, bound=False, size="1Gi", modes=("ReadWriteOnce",), ns="default",
        phase=None, ann=None, selector=None, volume_mode=None, vac=None, deleting=False):
    c = bpvc(name, volume, cls, ns=ns)
    a = dict(ann or {})
    if bound: a[BOUND] = "yes"
    if a: c["metadata"]["annotations"] = a
    c["metadata"]["uid"] = name + "-uid"
    if deleting: c["metadata"]["deletionTimestamp"] = "2026-01-01T00:00:00Z"
    c["spec"]["accessModes"] = list(modes)
    if size: c["spec"]["resources"] = {"requests": {"storage": size}}
    if selector is not None: c["spec"]["selector"] = selector
    if volume_mode: c["spec"]["volumeMode"] = volume_mode
    if vac: c["spec"]["volumeAttributesClassName"] = vac
    if phase: c["status"] = {"phase": phase}
    return c
def vbv(name, cls="wffc", size="10Gi", aff=None, modes=("ReadWriteOnce",), phase="Available", claim=None,
        labels=None, source=None, **spec):
    s = dict(source or {"hostPath": {"path": "/" + name}})
    s.update({"accessModes": list(modes), "storageClassName": cls})
    if size: s["capacity"] = {"storage": size}
    if aff: s["nodeAffinity"] = aff
    if claim: s["claimRef"] = claim
    s.update(spec)
    o = {"metadata": {"name": name}, "spec": s}
    if labels: o["metadata"]["labels"] = labels
    if phase: o["status"] = {"phase": phase}
    return o
def cref(name, ns="default", uid=None):
    r = {"kind": "PersistentVolumeClaim", "namespace": ns, "name": name}
    if uid: r["uid"] = uid
    return r
def capacity(name, cls, size=None, maximum=None, topology="all"):
    o = {"metadata": {"name": name, "namespace": "default"}, "storageClassName": cls}
    if size: o["capacity"] = size
    if maximum: o["maximumVolumeSize"] = maximum
    if topology == "all": o["nodeTopology"] = {}
    elif topology is not None: o["nodeTopology"] = topology
    return o
VB_SC = [klass("wffc", "d.csi"), klass("now", "d.csi", "Immediate"), klass("static", "kubernetes.io/no-provisioner"),
         klass("zoned", "d.csi", topologies=[{"matchLabelExpressions": [{"key": GZ, "values": ["a", "c"]}]}])]
def vb(id, p, pvcs=None, pvs=None, classes=None, nodes=None, csinodes=None, drivers=None, capacities=None):
    cases.append({"id": f"VolumeBinding/{id}", "plugin": "VolumeBinding", "pod": p, "args": {},
                  "nodes": nodes or VB_NODES, "pods": [], "namespaces": [], "pvcs": pvcs or [], "pvs": pvs or [],
                  "storageClasses": VB_SC if classes is None else classes, "csiNodes": csinodes or [],
                  "csiDrivers": drivers or [], "csiStorageCapacities": capacities or []})
one = vpod([pvcv("a")])
two = vpod([pvcv("a"), pvcv("b")])
vb("no-volumes", lpod("p"))
vb("emptydir-only", vpod([{"name": "x", "emptyDir": {}}]))
vb("pvc-missing", one)
vb("pvc-other-ns", one, [vbc("a", "v", bound=True, ns="ns-a")], [vbv("v")])
vb("pvc-second-missing", two, [vbc("a", "v", bound=True)], [vbv("v")])
vb("pvc-lost", one, [vbc("a", "v", bound=True, phase="Lost")])
vb("pvc-deleting", one, [vbc("a", "v", bound=True, deleting=True)], [vbv("v")])
vb("ephemeral-missing", vpod([ephv("data")]))
vb("ephemeral-not-owner", vpod([ephv("data")]), [vbc("p-data", cls="wffc")])
vb("ephemeral-owned", vpod([ephv("data")]), [owned("p-data", cls="wffc")])
# bound claims.
vb("bound-no-affinity", one, [vbc("a", "v", bound=True)], [vbv("v")])
vb("bound-affinity", one, [vbc("a", "v", bound=True)], [vbv("v", aff=affinity("a", "b"))])
vb("bound-affinity-not-in", one, [vbc("a", "v", bound=True)], [vbv("v", aff=affinity("a", op="NotIn"))])
vb("bound-affinity-exists", one, [vbc("a", "v", bound=True)], [vbv("v", aff=affinity(key="rank", op="Exists"))])
vb("bound-affinity-gt", one, [vbc("a", "v", bound=True)], [vbv("v", aff=affinity("5", key="rank", op="Gt"))])
vb("bound-affinity-empty-terms", one, [vbc("a", "v", bound=True)], [vbv("v", aff={"required": {"nodeSelectorTerms": []}})])
vb("bound-affinity-empty-term", one, [vbc("a", "v", bound=True)], [vbv("v", aff={"required": {"nodeSelectorTerms": [{}]}})])
vb("bound-affinity-match-fields", one, [vbc("a", "v", bound=True)],
   [vbv("v", aff={"required": {"nodeSelectorTerms": [{"matchFields": [{"key": "metadata.name", "operator": "In", "values": ["a1"]}]}]}})])
vb("bound-pv-missing", one, [vbc("a", "v", bound=True)])
vb("bound-two-conflicting", two, [vbc("a", "v", bound=True), vbc("b", "w", bound=True)],
   [vbv("v", aff=affinity("a")), vbv("w", aff=affinity("b"))])
vb("bound-conflict-and-missing", two, [vbc("a", "v", bound=True), vbc("b", "w", bound=True)], [vbv("v", aff=affinity("a"))])
vb("volume-name-not-bind-completed", one, [vbc("a", "v", cls="wffc")], [vbv("v")])
# immediate claims.
vb("unbound-no-class", one, [vbc("a")])
vb("unbound-immediate", one, [vbc("a", cls="now")])
vb("unbound-class-missing", one, [vbc("a", cls="nope")])
vb("unbound-mode-unset", one, [vbc("a", cls="x")], classes=[klass("x", "d.csi", None)])
vb("unbound-mode-unset-no-provisioner", two, [vbc("a", cls="wffc"), vbc("b", cls="x")], classes=VB_SC + [klass("x", "d.csi", None)])
# static binding of WaitForFirstConsumer claims.
sc_ = vbc("a", cls="static")
def static(id, claim=None, pvs=()):
    vb("static-" + id, one, [claim or sc_], list(pvs))
static("none")
static("match", pvs=[vbv("v", "static")])
static("affinity", pvs=[vbv("v", "static", aff=affinity("b"))])
static("too-small", pvs=[vbv("v", "static", size="500Mi")])
static("exact-size-units", vbc("a", cls="static", size="1024Mi"), [vbv("v", "static", size="1Gi")])
static("no-capacity", pvs=[vbv("v", "static", size=None)])
static("no-request", vbc("a", cls="static", size=None), [vbv("v", "static")])
static("no-request-no-capacity", vbc("a", cls="static", size=None), [vbv("v", "static", size=None)])
static("zero-request-no-capacity", vbc("a", cls="static", size="0"), [vbv("v", "static", size=None)])
static("other-class", pvs=[vbv("v", "wffc")])
static("access-modes", vbc("a", cls="static", modes=("ReadWriteMany",)), [vbv("v", "static")])
static("access-modes-superset", pvs=[vbv("v", "static", modes=("ReadWriteOnce", "ReadOnlyMany"))])
static("block-claim", vbc("a", cls="static", volume_mode="Block"), [vbv("v", "static")])
static("block-both", vbc("a", cls="static", volume_mode="Block"), [vbv("v", "static", volumeMode="Block")])
static("filesystem-explicit", pvs=[vbv("v", "static", volumeMode="Filesystem")])
static("vac-claim-only", vbc("a", cls="static", vac="gold"), [vbv("v", "static")])
static("vac-match", vbc("a", cls="static", vac="gold"), [vbv("v", "static", volumeAttributesClassName="gold")])
static("vac-pv-only", pvs=[vbv("v", "static", volumeAttributesClassName="gold")])
for phase in ("Pending", "Bound", "Released", "Failed", None):
    static(f"phase-{phase}", pvs=[vbv("v", "static", phase=phase)])
deleted = vbv("v", "static")
deleted["metadata"]["deletionTimestamp"] = "2026-01-01T00:00:00Z"
static("pv-deleting", pvs=[deleted])
static("selector-match", vbc("a", cls="static", selector={"matchLabels": {"t": "x"}}), [vbv("v", "static", labels={"t": "x"})])
static("selector-mismatch", vbc("a", cls="static", selector={"matchLabels": {"t": "x"}}), [vbv("v", "static", labels={"t": "y"})])
static("selector-expression", vbc("a", cls="static", selector={"matchExpressions": [{"key": "t", "operator": "DoesNotExist"}]}), [vbv("v", "static")])
static("selector-empty", vbc("a", cls="static", selector={}), [vbv("v", "static")])
static("selector-invalid", vbc("a", cls="static", selector={"matchExpressions": [{"key": "t", "operator": "Near"}]}), [vbv("v", "static")])
static("prebound", pvs=[vbv("v", "static", claim=cref("a"))])
static("prebound-uid", pvs=[vbv("v", "static", claim=cref("a", uid="a-uid"), phase="Bound")])
static("prebound-wrong-uid", pvs=[vbv("v", "static", claim=cref("a", uid="zz"))])
static("prebound-other-claim", pvs=[vbv("v", "static", claim=cref("b"))])
static("prebound-other-ns", pvs=[vbv("v", "static", claim=cref("a", ns="ns-a"))])
static("prebound-affinity-rejects", pvs=[vbv("v", "static", claim=cref("a"), aff=affinity("b")), vbv("w", "static")])
static("prebound-other-class", pvs=[vbv("v", "wffc", claim=cref("a"))])
static("prebound-too-small", pvs=[vbv("v", "static", claim=cref("a"), size="1Mi")])
vb("static-two-claims-one-pv", two, [vbc("a", cls="static"), vbc("b", cls="static")], [vbv("v", "static")])
vb("static-two-claims-two-pvs", two, [vbc("a", cls="static"), vbc("b", cls="static")], [vbv("v", "static"), vbv("w", "static")])
vb("static-smallest-first", two, [vbc("a", cls="static", size="5Gi"), vbc("b", cls="static", size="1Gi")],
   [vbv("v", "static", size="2Gi"), vbv("w", "static", size="8Gi")])
vb("static-and-bound-conflict", two, [vbc("a", "v", bound=True), vbc("b", cls="static")], [vbv("v", aff=affinity("a"))])
vb("claim-prebound-to-volume", one, [vbc("a", "v", cls="wffc")], [vbv("v")])
# dynamic provisioning.
dyn = vbc("a", cls="wffc")
vb("provision", one, [dyn])
vb("provision-no-provisioner", one, [vbc("a", cls="x")], classes=[klass("x", "")])
vb("provision-allowed-topologies", one, [vbc("a", cls="zoned")])
vb("provision-empty-topology-term", one, [vbc("a", cls="x")], classes=[klass("x", "d.csi", topologies=[{}])])
vb("provision-topology-terms-or", one, [vbc("a", cls="x")], classes=[klass("x", "d.csi", topologies=[
    {"matchLabelExpressions": [{"key": GZ, "values": ["a"]}]}, {"matchLabelExpressions": [{"key": GZ, "values": ["b"]}]}])])
vb("selected-node", one, [vbc("a", cls="wffc", ann={SEL: "b1"})])
vb("selected-node-unknown", one, [vbc("a", cls="wffc", ann={SEL: "zz"})])
vb("selected-node-then-bound-conflict", two, [vbc("a", "v", bound=True), vbc("b", cls="wffc", ann={SEL: "b1"})], [vbv("v", aff=affinity("a"))])
vb("selected-node-no-provisioner", one, [vbc("a", cls="static", ann={SEL: "a1"})])
# storage capacity.
CSI_ON = [csidriver("d.csi", True)]
big = vbc("a", cls="wffc", size="5Gi")
def cap(id, caps, drivers=CSI_ON, claim=big):
    vb("capacity-" + id, one, [claim], drivers=drivers, capacities=caps)
cap("none", [])
cap("no-driver", [], drivers=[])
cap("driver-unset", [], drivers=[csidriver("d.csi")])
cap("driver-off", [], drivers=[csidriver("d.csi", False)])
cap("no-request", [], claim=vbc("a", cls="wffc", size=None))
cap("enough", [capacity("c", "wffc", "10Gi")])
cap("exact", [capacity("c", "wffc", "5Gi")])
cap("small", [capacity("c", "wffc", "4Gi")])
cap("maximum-wins-small", [capacity("c", "wffc", "10Gi", "1Gi")])
cap("maximum-wins-big", [capacity("c", "wffc", "1Gi", "10Gi")])
cap("no-values", [capacity("c", "wffc")])
cap("other-class", [capacity("c", "now", "10Gi")])
cap("no-topology", [capacity("c", "wffc", "10Gi", topology=None)])
cap("topology", [capacity("c", "wffc", "10Gi", topology={"matchLabels": {GZ: "b"}})])
cap("two-segments", [capacity("c", "wffc", "1Gi"), capacity("d", "wffc", "9Gi", topology={"matchLabels": {GZ: "c"}})])
vb("capacity-and-bound-conflict", two, [vbc("a", "v", bound=True), vbc("b", cls="wffc")], [vbv("v", aff=affinity("a"))], drivers=CSI_ON)
# CSI migration of bound in-tree PVs (tryTranslatePVToCSI).
ebs_aff = affinity("a", key="failure-domain.beta.kubernetes.io/zone")
for migrated in (True, False):
    ns_ = [csinode(n["metadata"]["name"], [drv(EBS_CSI)], "kubernetes.io/aws-ebs" if migrated else None) for n in VB_NODES]
    vb(f"migration-bound-{migrated}", one, [vbc("a", "v", bound=True)], [vbv("v", source=ebsd, aff=ebs_aff)], csinodes=ns_)

# Seeded random: claims, volumes and nodes mixed for both plugins.
rv = random.Random(20261224)
for i in range(150):
    names = ["a", "b", "c"][:rv.randint(1, 3)]
    pvcs_, pvs_ = [], []
    for j, c in enumerate(names):
        kind = rv.choice(["bound", "bound", "static", "static", "wffc", "wffc", "now"])
        size = "%dGi" % (j * 2 + 1)
        if kind == "bound":
            pvcs_.append(vbc(c, c + "-pv", bound=True, size=size))
            if rv.random() < 0.9:
                pvs_.append(vbv(c + "-pv", aff=affinity(*rv.sample("abc", rv.randint(1, 3))) if rv.random() < 0.7 else None))
        else:
            pvcs_.append(vbc(c, cls={"static": "static", "wffc": rv.choice(["wffc", "zoned"]), "now": "now"}[kind], size=size))
    # Distinct PV sizes keep the pick independent of the PV lister's order.
    for j in range(rv.randint(0, 4)):
        pvs_.append(vbv("s%d" % j, "static", size="%dGi" % (j + 1),
                        aff=affinity(*rv.sample("abc", rv.randint(1, 2))) if rv.random() < 0.6 else None))
    caps_ = [capacity("c%d" % j, rv.choice(["wffc", "zoned"]), "%dGi" % rv.randint(1, 8),
                      topology={"matchLabels": {GZ: rv.choice("abc")}}) for j in range(rv.randint(0, 3))]
    vb(f"rand-{i}", vpod([pvcv(c) for c in names]), pvcs_, pvs_,
       drivers=CSI_ON if rv.random() < 0.5 else [], capacities=caps_)
for i in range(120):
    universe = ["a", "b", "c", "d", "e"]
    pvcs_ = [bpvc(c, c + "-pv") if rv.random() < 0.7 else bpvc(c, cls=rv.choice(["fast", "other"])) for c in universe]
    pvs_ = [cpv(c + "-pv", rv.choice(["d.csi", "d.csi", "other.csi"])) for c in universe]
    existing = [used(rv.choice(["n1", "n2", "n3"]), rv.sample(universe, rv.randint(1, 2)), "e%d" % j) for j in range(rv.randint(0, 3))]
    cn = [csinode(n, [drv("d.csi", rv.randint(0, 4)), drv("other.csi", rv.randint(0, 3) if rv.random() < 0.7 else None)])
          for n in ("n1", "n2", "n3")]
    vas = [va("v%d" % j, rv.choice(["n1", "n2", "n3"]), rv.choice(universe) + "-pv", rv.choice(["d.csi", "other.csi"]))
           for j in range(rv.randint(0, 2))]
    nvl(f"rand-{i}", vpod([pvcv(c) for c in rv.sample(universe, rv.randint(1, 3))]), existing,
        pvcs=pvcs_, pvs=pvs_, classes=SC, csinodes=cn, vas=vas)

# ---- AddPod / RemovePod (PreFilterExtensions): replay each hand-written
# case of the plugins that keep PreFilter state with a pod removed from its
# node, removed and added back, and a clone added to another node.
import copy
# NodeInfo.RemovePod keys pods by UID.
for c in cases:
    for p in c["pods"] + [c["pod"]]:
        m = p["metadata"]
        m.setdefault("uid", f'{m.get("namespace", "default")}/{m["name"]}')
EXT_PLUGINS = {"InterPodAffinity", "PodTopologySpread", "VolumeRestrictions", "NodePorts", "NodeResourcesFit"}
base = [c for c in cases if c["plugin"] in EXT_PLUGINS and "/rand" not in c["id"]]
for c in base:
    bound = [p for p in c["pods"] if p["spec"].get("nodeName")]
    if not bound:
        continue
    first = bound[0]
    last = bound[-1]
    other = [n["metadata"]["name"] for n in c["nodes"] if n["metadata"]["name"] != first["spec"]["nodeName"]]
    def variant(suffix, mutate, pods=None):
        v = copy.deepcopy(c)
        v["id"] = c["id"] + "@" + suffix
        v["mutate"] = mutate
        cases.append(v)
    variant("rm-first", [{"op": "remove", "pod": copy.deepcopy(first)}])
    variant("rm-readd", [{"op": "remove", "pod": copy.deepcopy(first)}, {"op": "add", "pod": copy.deepcopy(first)}])
    if last is not first:
        variant("rm-last", [{"op": "remove", "pod": copy.deepcopy(last)}])
    if other:
        moved = copy.deepcopy(first)
        moved["metadata"]["name"] = moved["metadata"]["name"] + "-clone"
        moved["metadata"]["uid"] = moved["metadata"].get("uid", "") + "-clone"
        moved["spec"]["nodeName"] = other[0]
        variant("add-clone", [{"op": "add", "pod": moved}])
        variant("rm-first-add-clone", [{"op": "remove", "pod": copy.deepcopy(first)}, {"op": "add", "pod": moved}])

json.dump(cases, open(sys.argv[1], "w"), indent=1, sort_keys=True)
print(len(cases), "cases")

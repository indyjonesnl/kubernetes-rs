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

json.dump(cases, open(sys.argv[1], "w"), indent=1, sort_keys=True)
print(len(cases), "cases")

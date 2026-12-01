#!/usr/bin/env python3
"""Deterministic input corpus for the allocation oracle (seeded).

Families: update_from_allocation (scenarios with no retry), queue ordering,
resize outcomes (canResizePod/handlePodResourcesResize), status-manager
resize conditions, event messages, plus hand-written divergence probes.
"""
import copy, json, random, sys

R = random.Random(1135)
CPU = ["100m", "250m", "500m", "1", "1500m", "2", "3"]
MEM = ["128Mi", "256Mi", "512Mi", "1Gi", "1500Mi", "2Gi"]
NODE = {"cpu": "8", "memory": "32Gi"}


def res(cpu=None, mem=None, lcpu=None, lmem=None):
    r = {}
    req = {k: v for k, v in (("cpu", cpu), ("memory", mem)) if v}
    lim = {k: v for k, v in (("cpu", lcpu), ("memory", lmem)) if v}
    if req:
        r["requests"] = req
    if lim:
        r["limits"] = lim
    return r


def pod(uid, containers, init=None, priority=None, qos=None, gen=1, podres=None,
        static=False, resize_policy=None):
    spec = {"nodeName": "n1", "containers": [], "initContainers": []}
    for name, r in containers:
        c = {"name": name, "image": "i", "resources": r}
        if resize_policy and name in resize_policy:
            c["resizePolicy"] = resize_policy[name]
        spec["containers"].append(c)
    for name, r, sidecar in init or []:
        c = {"name": name, "image": "i", "resources": r}
        if sidecar:
            c["restartPolicy"] = "Always"
        spec["initContainers"].append(c)
    if not spec["initContainers"]:
        del spec["initContainers"]
    if priority is not None:
        spec["priority"] = priority
    if podres is not None:
        spec["resources"] = podres
    meta = {"uid": uid, "name": "pod-" + uid, "namespace": "ns", "generation": gen}
    if static:
        meta["annotations"] = {"kubernetes.io/config.source": "file"}
    out = {"apiVersion": "v1", "kind": "Pod", "metadata": meta, "spec": spec,
           "status": {"phase": "Running"}}
    if qos:
        out["status"]["qosClass"] = qos
    return out


def rand_res(guaranteed=False):
    cpu, mem = R.choice(CPU), R.choice(MEM)
    if guaranteed:
        return res(cpu, mem, cpu, mem)
    kind = R.randrange(4)
    if kind == 0:
        return res(cpu, mem)
    if kind == 1:
        return res(cpu, mem, R.choice(CPU[3:]), R.choice(MEM[3:]))
    if kind == 2:
        return res(cpu=cpu)
    return res(None, mem, None, R.choice(MEM[3:]))


def mutate(r):
    r = copy.deepcopy(r)
    k = R.randrange(5)
    if k == 0:
        r.setdefault("requests", {})["cpu"] = R.choice(CPU)
    elif k == 1:
        r.setdefault("requests", {})["memory"] = R.choice(MEM)
    elif k == 2 and "limits" in r:
        r["limits"]["cpu"] = R.choice(CPU)
    elif k == 3:
        r.pop("limits", None)
    return r


cases = []


def add(**c):
    cases.append(c)


# --- 1. updatePodFromAllocation / allocationFromPod ----------------------------
for i in range(90):
    n = R.randint(1, 3)
    ctrs = [("c%d" % j, rand_res()) for j in range(n)]
    init = []
    if R.random() < 0.5:
        init.append(("sc", rand_res(), True))
    if R.random() < 0.3:
        init.append(("ic", rand_res(), False))
    podres = None
    if R.random() < 0.35:
        podres = res(R.choice(CPU), R.choice(MEM), R.choice(CPU[3:]), R.choice(MEM[3:]))
    desired = pod("u%d" % i, ctrs, init, podres=podres)
    alloc = copy.deepcopy(desired)
    mode = R.randrange(5)
    for c in alloc["spec"]["containers"] + alloc["spec"].get("initContainers", []):
        if R.random() < 0.5:
            c["resources"] = mutate(c["resources"])
    if mode == 1 and podres is not None:
        alloc["spec"]["resources"] = mutate(podres)
    if mode == 2 and podres is not None:
        del alloc["spec"]["resources"]
    if mode == 3 and len(alloc["spec"]["containers"]) > 1:
        alloc["spec"]["containers"].pop()
    add(id="update-%03d" % i, kind="scenario",
        gates={"ippvs": True, "plr": R.random() < 0.6},
        allocatable=NODE, cpu_policy="none", memory_policy="None",
        pods=[{"pod": desired, "allocated": alloc if mode != 4 else None,
               "no_allocation": mode == 4 and R.random() < 0.5}],
        retry=False)

# --- 2. queue ordering (distinct total-order keys) ------------------------------
for i in range(70):
    n = R.randint(2, 7)
    pods, pend_candidates = [], []
    groups = {}
    nonincr_used = False
    uids = ["o%d-%d" % (i, k) for k in range(n)]
    for k, uid in enumerate(uids):
        guaranteed = R.random() < 0.3
        alloc_r = rand_res(guaranteed)
        prio = R.choice([None, 0, 10, 100])
        qos = "Guaranteed" if guaranteed else None
        ckey = (prio or 0, guaranteed)
        # one non-increasing pod at most (ties among them are unspecified upstream, so not probed)
        nonincr = (not nonincr_used) and R.random() < 0.25
        if nonincr:
            nonincr_used = True
            desired_r = copy.deepcopy(alloc_r)
            for rk in ("requests", "limits"):
                for kk, vv in list(desired_r.get(rk, {}).items()):
                    desired_r[rk][kk] = {"cpu": "50m", "memory": "64Mi"}[kk]
        else:
            desired_r = copy.deepcopy(alloc_r)
            desired_r.setdefault("requests", {})
            desired_r["requests"]["cpu"] = "4" if R.random() < 0.5 else desired_r["requests"].get("cpu", "1")
            desired_r["requests"]["memory"] = "4Gi"
            if guaranteed:
                desired_r["limits"] = dict(desired_r["requests"])
            # make sure it really grows
            alloc_r.setdefault("requests", {})["cpu"] = "100m"
            alloc_r["requests"]["memory"] = "64Mi"
            if guaranteed:
                alloc_r["limits"] = dict(alloc_r["requests"])
        d = pod(uid, [("c", desired_r)], priority=prio, qos=qos, gen=R.randint(1, 4))
        a = pod(uid, [("c", alloc_r)], priority=prio, qos=qos)
        pods.append({"pod": d, "allocated": a})
        if not nonincr:
            groups.setdefault(ckey, []).append(uid)
    pend = []
    for ckey, members in groups.items():
        R.shuffle(members)
        untimed = R.randrange(2) if len(members) > 1 else R.randrange(2)
        timed = members[1:] if untimed else members
        pend += timed
    R.shuffle(pend)
    push = list(uids)
    R.shuffle(push)
    limit = R.choice([0, 0, 9000, 12000, 16000])
    case = dict(id="order-%03d" % i, kind="scenario",
                gates={"ippvs": True, "plr": False}, allocatable=NODE,
                cpu_policy="none", memory_policy="None", pods=pods,
                pending_order=pend, push=push, retry=R.random() < 0.7)
    if limit:
        case["cpu_admit_limit_milli"] = limit
    add(**case)

# --- 3. resize outcomes -----------------------------------------------------------
for i in range(120):
    n = R.randint(1, 3)
    pods, uids = [], []
    for k in range(n):
        uid = "r%d-%d" % (i, k)
        uids.append(uid)
        guaranteed = R.random() < 0.35 and k == 0
        sidecar = R.random() < 0.3
        ar = rand_res(guaranteed)
        if k > 0 and not guaranteed:
            # Pods after the first always grow (cpu request above the
            # allocation), so at most one pod is a non-increasing resize:
            # ties between those are an explicit divergence probe below.
            ar = copy.deepcopy(ar)
            ar.setdefault("requests", {})["cpu"] = "50m"
        dr = copy.deepcopy(ar)
        if R.random() < 0.85:
            dr["requests"] = dict(dr.get("requests", {}))
            dr["requests"]["cpu"] = R.choice((CPU[1:] if k > 0 else CPU) + ["9", "16"])
            if R.random() < 0.5:
                dr["requests"]["memory"] = R.choice(MEM + ["40Gi"])
            if guaranteed:
                dr["limits"] = dict(dr["requests"])
        policy = None
        if R.random() < 0.3:
            policy = {"c": [{"resourceName": "memory",
                             "restartPolicy": R.choice(["NotRequired", "RestartContainer"])}]}
        podres = None
        if n == 1 and R.random() < 0.3:
            podres = res(R.choice(CPU), R.choice(MEM), R.choice(CPU[3:]), R.choice(MEM[3:]))
        prio = 30 - 10 * k  # distinct per pod: a strict total order
        extra = [("sc", rand_res(), True)] if sidecar else None
        d = pod(uid, [("c", dr)], extra, priority=prio, gen=R.randint(1, 5),
                static=R.random() < 0.12, resize_policy=policy,
                qos="Guaranteed" if guaranteed else None, podres=podres)
        a = copy.deepcopy(d)
        a["spec"]["containers"][0]["resources"] = ar
        if podres is not None and R.random() < 0.5:
            a["spec"]["resources"] = mutate(podres)
        pods.append({"pod": d, "allocated": a})
    case = dict(
        id="resize-%03d" % i, kind="scenario",
        gates={"ippvs": True, "plr": R.random() < 0.5,
               "exclusive_cpus": R.random() < 0.3, "exclusive_memory": R.random() < 0.3},
        allocatable=R.choice([NODE, {"cpu": "4", "memory": "4Gi"}, {"cpu": "2", "memory": "8Gi"}]),
        cpu_policy=R.choice(["none", "static"]), memory_policy=R.choice(["None", "Static"]),
        swap=R.choice([{}, {"c": "LimitedSwap"}, {"c": "NoSwap"}]),
        pods=pods, push=uids, retry=True)
    if R.random() < 0.4:
        case["cpu_admit_limit_milli"] = R.choice([2000, 4000, 6000])
    add(**case)

# --- 4. status manager resize conditions ------------------------------------------
REASONS = ["Deferred", "Infeasible", "Error", ""]
for i in range(45):
    ops = []
    for _ in range(R.randint(2, 9)):
        op = R.choice(["set_pending", "set_pending", "set_in_progress", "set_in_progress",
                       "clear_pending", "clear_in_progress"])
        ops.append({"op": op, "uid": "u", "reason": R.choice(REASONS),
                    "message": R.choice(["", "msg a", "msg b"]), "gen": R.randint(1, 4)})
    add(id="conditions-%03d" % i, kind="conditions", ops=ops)

for i in range(12):
    pods = []
    for k in range(R.randint(1, 3)):
        conds = []
        for t in ("PodResizePending", "PodResizeInProgress", "Ready"):
            if R.random() < 0.6:
                conds.append({"type": t, "status": "True", "reason": R.choice(REASONS),
                              "message": R.choice(["", "m"]),
                              "observedGeneration": R.randint(0, 3),
                              "lastTransitionTime": "2026-01-01T00:00:00Z"})
        p = pod("b%d-%d" % (i, k), [("c", rand_res())])
        p["status"]["conditions"] = conds
        pods.append(p)
    pre = []
    if R.random() < 0.5:
        pre = [{"op": "set_in_progress", "uid": pods[0]["metadata"]["uid"], "reason": "", "message": "", "gen": 7}]
    add(id="backfill-%03d" % i, kind="conditions",
        ops=pre + [{"op": "backfill", "uid": pods[0]["metadata"]["uid"], "pods": pods},
                   {"op": "set_in_progress", "uid": pods[0]["metadata"]["uid"], "reason": "", "message": "", "gen": 9}])

# --- 5. event messages -----------------------------------------------------------------
for i in range(20):
    ctrs = [("c%d" % k, rand_res()) for k in range(R.randint(1, 3))]
    init = [("s%d" % k, rand_res(), R.random() < 0.7) for k in range(R.randint(0, 2))]
    add(id="events-%03d" % i, kind="event_msgs", pod=pod("e%d" % i, ctrs, init),
        generation=R.randint(0, 9), reason=R.choice(["Deferred", "Infeasible"]),
        message=R.choice(["", "Node didn't have enough capacity: cpu, requested: 9000, capacity: 8000",
                          'quote " and <html> & unicode é']))

# --- 6. divergence probes (hand-written, see known-divergences.json) ---------------------
def probe(id_, uids, push):
    pods = []
    for u in uids:
        a = pod(u, [("c", res("100m", "64Mi"))])
        d = pod(u, [("c", res("100m", "64Mi"))])
        pods.append({"pod": d, "allocated": a})
    return dict(id=id_, kind="scenario", gates={"ippvs": True, "plr": False},
                allocatable=NODE, cpu_policy="none", memory_policy="None",
                pods=pods, push=push, retry=True)

def grow(p, cpu):
    p["pod"]["spec"]["containers"][0]["resources"]["requests"]["cpu"] = cpu
    return p

# Equal-key ordering is deliberately NOT probed. Upstream sortPendingResizes uses
# slices.SortFunc, which is not stable, so the order of pods whose comparator
# returns 0 is unspecified; and its comparator returns -1 whenever the first pod
# is non-increasing without checking the second, which is not a strict weak
# order. Pinning the Go output for either would pin an incidental result.

# --- 7. lifecycle: multi-step manager scenarios -------------------------------------------
# Steps: set_ready, push, retry, set_pod (new desired spec), set_allocated, drop_pod,
# remove_pod, remove_orphaned, add_pod. Priorities are distinct per pod so queue
# order never depends on equal-key sorting (unspecified upstream).
def lc_pod(uid, k, cpu, acpu, gen=1, mem="256Mi"):
    d = pod(uid, [("c", res(cpu, mem))], priority=30 - 10 * k, gen=gen)
    a = copy.deepcopy(d)
    a["spec"]["containers"][0]["resources"] = res(acpu, mem)
    return {"pod": d, "allocated": a}

def lc_case(id_, pods, steps, alloc=None, admit_limit=None):
    c = dict(id=id_, kind="lifecycle", gates={"ippvs": True, "plr": False},
             allocatable=alloc or {"cpu": "4", "memory": "8Gi"},
             cpu_policy="none", memory_policy="None", pods=pods, steps=steps)
    if admit_limit:
        c["cpu_admit_limit_milli"] = admit_limit
    cases.append(c)

def grown(p, cpu, gen):
    q = copy.deepcopy(p["pod"])
    q["spec"]["containers"][0]["resources"]["requests"]["cpu"] = cpu
    q["metadata"]["generation"] = gen
    return q

# sources not ready: retry is a no-op, queue untouched; ready: processed
pa, pb = lc_pod("a", 0, "1", "500m"), lc_pod("b", 1, "1", "500m")
lc_case("life-sources-gate", [pa, pb], [
    {"op": "push", "uid": "a"}, {"op": "push", "uid": "b"},
    {"op": "set_ready", "ready": False}, {"op": "retry"},
    {"op": "set_ready", "ready": True}, {"op": "retry"}, {"op": "retry"}])

# deferred is retained and retried; capacity freed by a shrink lets it through
pa = lc_pod("a", 0, "3", "1")            # wants 3, node has 4, b holds 3
pb = lc_pod("b", 1, "3", "3")
lc_case("life-deferred-then-freed", [pa, pb], [
    {"op": "push", "uid": "a"}, {"op": "retry"}, {"op": "retry"},
    {"op": "set_pod", "pod": grown(pb, "500m", 2)}, {"op": "push", "uid": "b"},
    {"op": "retry"}, {"op": "retry"}], admit_limit=4000)

# infeasible leaves the queue for good
pa = lc_pod("a", 0, "16", "1")
lc_case("life-infeasible-leaves-queue", [pa], [
    {"op": "push", "uid": "a"}, {"op": "retry"}, {"op": "retry"}])

# pod vanishes from the kubelet's view while queued
pa, pb = lc_pod("a", 0, "2", "1"), lc_pod("b", 1, "2", "1")
lc_case("life-pod-vanishes", [pa, pb], [
    {"op": "push", "uid": "a"}, {"op": "push", "uid": "b"},
    {"op": "drop_pod", "uid": "a"}, {"op": "retry"}, {"op": "retry"}])

# RemovePod / RemoveOrphanedPods drop the allocation
pa, pb = lc_pod("a", 0, "1", "1"), lc_pod("b", 1, "1", "1")
lc_case("life-remove-and-orphans", [pa, pb], [
    {"op": "remove_pod", "uid": "a"},
    {"op": "remove_orphaned", "remaining": ["a"]},
    {"op": "remove_orphaned", "remaining": ["a", "b"]}])

# AddPod admission: fits, rejected by the handler, fits again
pa = lc_pod("a", 0, "2", "2")
lc_case("life-add-pod", [pa], [
    {"op": "add_pod", "pod": lc_pod("n1", 1, "1", "1")["pod"], "active": ["a"]},
    {"op": "add_pod", "pod": lc_pod("n2", 2, "2", "2")["pod"], "active": ["a", "n1"]},
    {"op": "add_pod", "pod": lc_pod("n3", 3, "100m", "100m")["pod"], "active": ["a", "n1"]}],
    admit_limit=3500)
lc_case("life-add-pod-handler", [pa], [
    {"op": "add_pod", "pod": lc_pod("n1", 1, "1", "1")["pod"], "active": ["a"]},
    {"op": "add_pod", "pod": lc_pod("n2", 2, "1", "1")["pod"], "active": ["a"]}],
    admit_limit=3000)

for i in range(100):
    n = R.randint(2, 3)
    pods = []
    for k in range(n):
        acpu = R.choice(["250m", "500m", "1"])
        cpu = R.choice(["250m", "500m", "1", "2", "3", "3", "3", "16"])
        pods.append(lc_pod("p%d" % k, k, cpu, acpu, gen=R.randint(1, 3)))
    uids = [p["pod"]["metadata"]["uid"] for p in pods]
    steps, extra = [], 0
    for _ in range(R.randint(4, 9)):
        op = R.choice(["push", "push", "push", "retry", "retry", "retry", "set_ready", "set_pod",
                       "set_allocated", "drop_pod", "remove_pod", "remove_orphaned", "add_pod"])
        u = R.choice(uids)
        if op == "push":
            steps.append({"op": op, "uid": u})
        elif op == "retry":
            steps.append({"op": op})
        elif op == "set_ready":
            steps.append({"op": op, "ready": R.random() < 0.6})
        elif op in ("set_pod", "set_allocated"):
            base = next(p for p in pods if p["pod"]["metadata"]["uid"] == u)
            steps.append({"op": op, "pod": grown(base, R.choice(["250m", "500m", "1", "2", "5"]),
                                                 R.randint(2, 6))})
        elif op in ("drop_pod", "remove_pod"):
            steps.append({"op": op, "uid": u})
        elif op == "remove_orphaned":
            steps.append({"op": op, "remaining": R.sample(uids, R.randint(0, len(uids)))})
        else:
            extra += 1
            nu = "x%d" % extra
            steps.append({"op": op, "uid": nu, "active": R.sample(uids, R.randint(0, len(uids))),
                          "pod": lc_pod(nu, 5 + extra, R.choice(["250m", "1", "2", "3"]), "1")["pod"]})
    lc_case("life-%03d" % i, pods, steps,
            alloc=R.choice([{"cpu": "4", "memory": "8Gi"}, {"cpu": "2", "memory": "8Gi"}]),
            admit_limit=R.choice([None, 3000, 4000, 4000, 5000]))

json.dump(cases, open(sys.argv[1], "w"), separators=(",", ":"), sort_keys=True)
open(sys.argv[1], "a").write("\n")
print(len(cases), "cases", file=sys.stderr)
